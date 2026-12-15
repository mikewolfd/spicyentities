"""Private SAM registrations and USAspending reports, without inferring ownership.

A registration date is a value reported by SAM, never the start of a name or
an identifier tenure. A reported parent and a listed parent remain separate
participants in a report, never legal relationships.
"""
from collections import Counter
from datetime import datetime
from itertools import batched
import json
from pathlib import Path
import re
from zipfile import ZipFile

import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as pq

from spicyentities.sam_reconcile import original_records, _original_count_status


_UEI = re.compile("[A-Z0-9]{12}")
_ADDR = "address_line1 address_line2 city region postal_code country".split()
_REG = "registrationStatus registrationDate registrationExpirationDate".split()
_EXTRA = "activationDate lastUpdateDate ueiStatus ueiCreationDate ueiExpirationDate".split()
_UNIT = "entityDivisionName entityDivisionNumber entityStartDate submissionDate".split()
_TX = "recipient_uei recipient_name recipient_parent_uei recipient_parent_name action_date".split()


def select_inputs(files):
    return [f for f in files if f.get("role", "input") == "input" and f.get("status", "ready") == "ready" and (
        (f["group"] in ("sam-raw", "sam-originals") and f["source"] == "sam-entities"
         and not f["path"].endswith(".parquet"))
        or (f["group"] in ("bridge", "upstream") and f["source"] in ("sam-entities", "usaspending-recipients"))
        or (f["group"] == "P4" and f["source"] == "sam_entities.parquet")
        or (f["group"] == "local" and f["source"] in ("usaspending_recipients.parquet", "sam_entities.parquet"))
        or (f["group"] == "ACQ-RL5" and f["source"].startswith(
            ("child_profiles", "All_PrimeTransactions_", "usaspending_recipients.parquet")))
    )]


def _lit(value):
    return "'" + str(value).replace("'", "''") + "'"


def _capture(f):
    stamp = f.get("capture")
    if stamp and re.fullmatch(r"\d{4}-\d\d-\d\dT[\d:.]+(?:Z|[-+]\d\d:\d\d)", stamp):
        return f"{_lit(stamp)}::TIMESTAMPTZ"
    return "NULL::TIMESTAMPTZ"


def _meta(f, source):
    return f"""{_lit(source)} AS source, {_lit(f['version'])} AS source_version,
        {_lit(f['sha256'])} AS source_sha256, {_lit(Path(f['path']).name)} AS source_path,
        'sam-history@2' AS method_version, 'sam' AS source_system"""


def _stage(con, columns, rows):
    schema = pa.schema([(key, pa.string()) for key in columns])
    batches = (pa.RecordBatch.from_pylist(group, schema=schema) for group in batched(rows, 8192))
    con.register("_incoming_sam", pa.RecordBatchReader.from_batches(schema, batches))
    try:
        con.execute("CREATE OR REPLACE TEMP TABLE _sam AS SELECT * FROM _incoming_sam")
    finally:
        con.unregister("_incoming_sam")


def _postal(code, plus):
    return "-".join(str(x) for x in (code, plus) if x is not None and x != "") or None


def _originals(f, report, denied):
    declared = truncated_line = None
    for idx, line, record in original_records(Path(f["path"])):
        if idx == -1:
            declared = record["totalRecords"]
            continue
        if idx == -2:
            truncated_line = line
            continue
        report["input_rows"] += 1
        reg = record.get("entityRegistration") or {}
        if reg.get("publicDisplayFlag") != "Y":
            report["held_display_permission"] += 1
            continue
        if not _UEI.fullmatch(reg.get("ueiSAM") or ""):
            report["held_invalid_uei"] += 1
            continue
        if reg["ueiSAM"] in denied:
            report["excluded_individual"] += 1
            continue
        core = record.get("coreData") or {}
        unit = core.get("entityInformation") or {}
        row = {k: reg.get(k) for k in ["ueiSAM", "entityEFTIndicator", "legalBusinessName", "dbaName", *_REG, *_EXTRA]}
        row.update({k: unit.get(k) for k in _UNIT})
        if isinstance(row["entityDivisionNumber"], int):
            row["entityDivisionNumber"] = str(row["entityDivisionNumber"])
        for prefix in ("physical", "mailing"):
            a = core.get(prefix + "Address") or {}
            parts = (a.get("addressLine1"), a.get("addressLine2"), a.get("city"), a.get("stateOrProvinceCode"),
                     _postal(a.get("zipCode"), a.get("zipCodePlus4")), a.get("countryCode"))
            row.update(zip((prefix + "_" + col for col in _ADDR), parts))
        report["admitted_rows"] += 1
        yield dict(row, ref=f"entityData[{idx}]#line={line}")
    report["declared_total"] = declared
    report["truncated_line"] = truncated_line
    report["count_status"] = _original_count_status(declared, report["input_rows"], truncated_line is not None)


def _registration(con, f, denied):
    report = Counter(input_rows=0, admitted_rows=0)
    original = f["group"] in ("sam-raw", "sam-originals")
    attrs = list(_REG)
    if original:
        attrs.extend([*_EXTRA, *_UNIT])
        columns = ["ref", "ueiSAM", "entityEFTIndicator", "legalBusinessName", "dbaName", *attrs,
                   *(prefix + "_" + col for prefix in ("physical", "mailing") for col in _ADDR)]
        _stage(con, columns, _originals(f, report, denied))
        if f.get("records") is not None and report["input_rows"] != f["records"]:
            raise ValueError("SAM original row count disagrees with retained record inventory")
        source = "sam:entityData"
    else:
        path = _lit(f["path"])
        eft = "entity_eft_indicator" if "entity_eft_indicator" in pq.read_schema(f["path"]).names else "NULL"
        con.execute(f"""CREATE OR REPLACE TEMP TABLE _sam AS SELECT 'row=' || file_row_number AS ref,
            uei AS ueiSAM, {eft}::VARCHAR AS entityEFTIndicator, legal_business_name AS legalBusinessName,
            dba_name::VARCHAR AS dbaName, registration_status::VARCHAR AS registrationStatus,
            registration_date::VARCHAR AS registrationDate, registration_expiration_date::VARCHAR AS registrationExpirationDate,
            city AS physical_city, state AS physical_region, zip_code AS physical_postal_code
            FROM read_parquet({path}, file_row_number=true)""")
        report["input_rows"], report["held_invalid_uei"], report["excluded_individual"] = con.execute("""
            SELECT count(*), countif(NOT coalesce(regexp_full_match(ueiSAM, '[A-Z0-9]{12}'),false)),
                   countif(ueiSAM IN (SELECT uei FROM _profile_types WHERE denied)) FROM _sam""").fetchone()
        report["admitted_rows"] = report["input_rows"] - report["held_invalid_uei"] - report["excluded_individual"]
        con.execute("DELETE FROM _sam WHERE ueiSAM IN (SELECT uei FROM _profile_types WHERE denied)")
        source = "sam:registration-snapshot"
    # Malformed dates remain verbatim field values only, with a review count.
    invalid = " + ".join(
        f"countif(nullif(trim({k}),'') IS NOT NULL AND "
        f"(NOT regexp_full_match({k}, '[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}') OR starts_with({k},'0000-') "
        f"OR try_cast({k} AS DATE) IS NULL))" for k in attrs if k.endswith("Date"))
    report["invalid_date_fields"] = con.execute(f"SELECT {invalid} FROM _sam").fetchone()[0]
    capture = _capture(f)
    parts = _ADDR if original else ["city", "region", "postal_code"]
    physical = ", ".join(f"physical_{k} AS {k}" for k in parts)
    fields = ", ".join(attrs)
    mailing = ""
    if original:
        mailing = f"""UNION ALL BY NAME
            SELECT ref, ueiSAM, entityEFTIndicator, 'address' AS kind, 'mailing' AS role,
                   'coreData.mailingAddress' AS field_path, 'mailing' AS address_type,
                   {', '.join(f'mailing_{k} AS {k}' for k in _ADDR)}
            FROM _sam WHERE coalesce({', '.join('mailing_' + k for k in _ADDR)}) IS NOT NULL"""
    # Keep names and addresses together. Unpivot only the narrow scalar fields.
    return f"""WITH facts AS (
        SELECT ref, ueiSAM, entityEFTIndicator,
            IF(nullif(trim(legalBusinessName),'') IS NULL,'address','name') AS kind, 'legal' AS role,
            '{'entityRegistration.legalBusinessName' if original else 'legal_business_name'}' AS field_path,
            legalBusinessName AS value, 'physical' AS address_type, {physical} FROM _sam
        {mailing}
        UNION ALL BY NAME
        SELECT ref, ueiSAM, entityEFTIndicator, 'trade_name' AS kind, 'trade' AS role,
            '{'entityRegistration.dbaName' if original else 'dba_name'}' AS field_path, dbaName AS value
            FROM _sam WHERE nullif(trim(dbaName),'') IS NOT NULL
        UNION ALL BY NAME
        SELECT ref, ueiSAM, entityEFTIndicator,
            CASE WHEN attribute='entityDivisionName' THEN 'name'
                 WHEN attribute='entityDivisionNumber' THEN 'unit_identifier' ELSE 'registration' END AS kind,
            CASE WHEN attribute='entityDivisionName' THEN 'division' ELSE attribute END AS role,
            {"""IF(attribute IN ('entityDivisionName','entityDivisionNumber','entityStartDate','submissionDate'),
                  'coreData.entityInformation.', 'entityRegistration.') || attribute""" if original else
              """CASE attribute WHEN 'registrationStatus' THEN 'registration_status'
                 WHEN 'registrationDate' THEN 'registration_date' ELSE 'registration_expiration_date' END"""} AS field_path,
            item AS value, IF(ends_with(attribute, 'Date'), item, NULL) AS raw_time
        FROM (UNPIVOT (SELECT ref, ueiSAM, entityEFTIndicator, {fields} FROM _sam)
              ON {fields} INTO NAME attribute VALUE item) WHERE trim(item)<>''
    )
    SELECT {_meta(f, source)}, ueiSAM AS source_id, ref AS locator,
        ueiSAM || coalesce('/eft=' || entityEFTIndicator,'') AS record_id, ref AS element_id,
        IF(entityEFTIndicator IS NULL,'registration','registration/eft=' || entityEFTIndicator) AS scope,
        kind, role, field_path, value, address_type, {', '.join(parts)}, raw_time,
        {capture} AS captured_at, timezone('UTC', {capture})::DATE AS observed_on,
        IF({capture} IS NULL,'undated_snapshot','capture') AS date_basis,
        IF({capture} IS NULL,'unknown','day') AS "precision"
    FROM facts WHERE regexp_full_match(ueiSAM, '[A-Z0-9]{{12}}')""", dict(report)


def _profiles(f, stats):
    with Path(f["path"]).open() as lines:
        for line, text in enumerate(lines, 1):
            stats["input_rows"] += 1
            rec = json.loads(text)
            if rec["status"] != 200:
                stats["held_status_" + str(rec["status"])] += 1
                continue
            body = json.loads(rec["body"])
            if (body.get("recipient_id") != rec["recipient_id"] or body.get("recipient_level") != "C"
                    or not _UEI.fullmatch(body.get("uei") or "")):
                stats["held_unverified_profile"] += 1
                continue
            yield line, rec["fetched_at"], body


def _profile_rows(f, denied, stats):
    for line, stamp, body in _profiles(f, stats):
        uei = body["uei"]
        if uei in denied:
            stats["excluded_individual"] += 1
            continue
        stats["admitted_rows"] += 1
        if datetime.fromisoformat(stamp).tzinfo is None:
            raise ValueError("Missing recipient capture timezone")
        rec = dict(ref=f"line={line}", rid=body["recipient_id"], stamp=stamp, subject=uei)
        a = body.get("location") or {}
        yield dict(rec, label=body.get("name"), field="name", participant="recipient", address_type="recipient",
                   address_line1=a.get("address_line1"), address_line2=a.get("address_line2"),
                   city=a.get("city_name"), region=a.get("state_code") or a.get("foreign_province"),
                   postal_code=_postal(a.get("zip"), a.get("zip4")) or a.get("foreign_postal_code"),
                   country=a.get("country_code"))
        for i, name in enumerate(body.get("alternate_names") or []):
            if name:
                yield dict(rec, label=name, field=f"alternate_names[{i}]", participant="alternate")
        for i, parent in enumerate([body, *(body.get("parents") or [])]):
            pu = parent.get("parent_uei")
            if not _UEI.fullmatch(pu or "") or pu in denied:
                stats["held_parent_fields"] += 1
                continue
            yield dict(rec, subject=pu, label=parent.get("parent_name"),
                       field="parent_name" if not i else f"parents[{i-1}].parent_name",
                       participant="reported_parent" if not i else "listed_parent")


def _profile(con, f, denied):
    stats = Counter(input_rows=0, admitted_rows=0)
    cols = ["ref", "rid", "stamp", "subject", "label", "field", "participant", "address_type", *_ADDR]
    _stage(con, cols, _profile_rows(f, denied, stats))
    return f"""SELECT {_meta(f, 'usaspending:recipient-profile')}, subject AS source_id,
        rid AS record_id, ref AS element_id, ref AS locator, 'recipient_profile' AS scope,
        IF(label IS NULL,'event','name') AS kind, participant AS role, label AS value,
        'body.' || field AS field_path, stamp::TIMESTAMPTZ AS captured_at,
        timezone('UTC', captured_at)::DATE AS observed_on, 'capture' AS date_basis, 'day' AS "precision",
        'profile:' || {_lit(f['sha256'])} || ':' || ref AS event_id, 'recipient_report' AS event_type,
        participant AS participant_role, address_type, {', '.join(_ADDR)} FROM _sam""", dict(stats)


def _recipients(con, f):
    stamp = "NULL::TIMESTAMPTZ"
    if "observed_at" in pq.read_schema(f["path"]).names:
        stamp = """CASE WHEN regexp_matches(observed_at, '(Z|[+-][0-9]{2}:[0-9]{2})$')
                   THEN observed_at::TIMESTAMPTZ END"""
    con.execute(f"""CREATE OR REPLACE TEMP TABLE _sam AS SELECT recipient_id, uei, name, recipient_level,
        {stamp} AS captured_at,
        file_row_number, CASE WHEN uei IN (SELECT uei FROM _profile_types WHERE denied) THEN 'excluded_individual'
        WHEN NOT coalesce(regexp_full_match(uei,'[A-Z0-9]{{12}}'),false)
             OR nullif(trim(recipient_id),'') IS NULL OR coalesce(recipient_level,'') NOT IN ('P','C','R')
             THEN 'held_unverified_recipient' ELSE 'admitted_rows' END AS outcome
        FROM read_parquet({_lit(f['path'])}, file_row_number=true)""")
    stats = dict(con.execute("SELECT outcome, count(*) FROM _sam GROUP BY 1").fetchall())
    stats["input_rows"] = sum(stats.values())
    return f"""SELECT {_meta(f, 'usaspending:recipients')}, uei AS source_id, recipient_id AS record_id,
         'row=' || file_row_number AS locator, locator AS element_id, name AS value, 'name' AS kind,
         'recipient_' || recipient_level AS role, 'name' AS field_path, 'recipient_snapshot' AS scope,
         captured_at, timezone('UTC', captured_at)::DATE AS observed_on,
         IF(captured_at IS NULL, 'undated_snapshot', 'observed_at') AS date_basis,
         IF(captured_at IS NULL, 'unknown', 'day') AS "precision" FROM _sam WHERE outcome='admitted_rows'""", stats


def _numbered_csv(member):
    # The archive has no transaction key. Number logical CSV records before
    # DuckDB parallelizes anything. The first occurrence reopens the exact
    # five-field tuple, whose other occurrences can be found by equality.
    reader = csv.open_csv(member, read_options=csv.ReadOptions(use_threads=False),
                          parse_options=csv.ParseOptions(newlines_in_values=True),
                          convert_options=csv.ConvertOptions(column_types={k: pa.string() for k in _TX},
                                                           strings_can_be_null=True, null_values=[""]))
    if reader.schema.names != _TX:
        raise ValueError("Unexpected USAspending transaction fields")

    def numbered():
        offset = 1
        for batch in reader:
            yield batch.append_column("ordinal", pa.array(range(offset, offset + len(batch)), type=pa.int64()))
            offset += len(batch)
    return pa.RecordBatchReader.from_batches(reader.schema.append(pa.field("ordinal", pa.int64())), numbered())


def _transactions(con, f):
    with ZipFile(f["path"]) as z:
        members = [m for m in z.infolist() if m.filename.endswith(".csv")]
        if not members or len(members) != len({m.filename for m in members}):
            raise ValueError("Missing or ambiguous USAspending members")
        for idx, member in enumerate(members):
            with z.open(member) as source:
                con.register("_csv_sam", _numbered_csv(source))
                try:
                    con.execute("""CREATE OR REPLACE TEMP TABLE _sam AS
                        SELECT *, CASE
                        WHEN NOT coalesce(regexp_full_match(recipient_uei,'[A-Z0-9]{12}'),false)
                            THEN 'held_missing_or_invalid_recipient'
                        WHEN recipient_uei IN (SELECT uei FROM _profile_types WHERE denied)
                            OR recipient_parent_uei IN (SELECT uei FROM _profile_types WHERE denied)
                            THEN 'excluded_individual'
                        WHEN recipient_uei NOT IN (SELECT uei FROM _profile_types)
                            THEN 'held_unprofiled_recipient'
                        WHEN NOT coalesce(regexp_full_match(action_date,'[0-9]{4}-[0-9]{2}-[0-9]{2}'),false)
                            OR try_cast(action_date AS DATE) IS NULL OR starts_with(action_date,'0000-')
                            THEN 'held_invalid_day'
                        ELSE 'admitted_rows' END AS outcome
                        FROM (SELECT recipient_uei, recipient_name, recipient_parent_uei, recipient_parent_name,
                               action_date, min(ordinal) AS first_record, count(*) AS copies
                               FROM _csv_sam GROUP BY ALL)""")
                finally:
                    con.unregister("_csv_sam")
            stats = dict(con.execute("SELECT outcome, sum(copies) FROM _sam GROUP BY 1").fetchall())
            stats["input_rows"] = sum(stats.values())
            stats["member"] = member.filename
            stats["input_sha256"] = f["sha256"]
            stats["reports"], stats["held_parent_names"] = con.execute("""
                SELECT count(*), countif(recipient_parent_name IS NOT NULL AND
                         NOT coalesce(regexp_full_match(recipient_parent_uei,'[A-Z0-9]{12}'),false))
                FROM _sam WHERE outcome='admitted_rows'""").fetchone()
            sql = f"""WITH reports AS (
                SELECT recipient_uei AS subject, recipient_name AS label, 'recipient' AS participant,
                        'recipient_name' AS field, * FROM _sam WHERE outcome='admitted_rows'
                UNION ALL
                SELECT recipient_parent_uei, recipient_parent_name, 'reported_parent','recipient_parent_name', *
                FROM _sam WHERE outcome='admitted_rows' AND regexp_full_match(recipient_parent_uei,'[A-Z0-9]{{12}}')
            )
            SELECT {_meta(f, 'usaspending:prime-transaction')}, subject AS source_id,
                {_lit(member.filename)} || '#record=' || first_record || '&copies=' || copies AS locator,
                '{idx}/' || recipient_uei || '/' ||
                coalesce(regexp_extract(recipient_parent_uei,'^[A-Z0-9]{{12}}$'),'') || '/' ||
                action_date || '/' || first_record AS record_id, field AS field_path,
                'prime_transaction_report' AS scope, participant AS role,
                IF(label IS NULL, 'event', 'name') AS kind, label AS value,
                'report:' || {_lit(f['sha256'])} || ':' || record_id AS event_id,
                'recipient_report' AS event_type, participant AS participant_role,
                action_date::DATE AS observed_on, 'action_date' AS date_basis,
                'day' AS "precision", {_capture(f)} AS captured_at FROM reports"""
            yield f"transactions-{f['sha256'][:16]}-{idx}", sql, stats


_PERSONAL = {"2j", "sole proprietorship", "sole proprietor", "individual", "individuals"}


def _personal(value):
    return value is not None and value.strip().lower().replace("_", " ") in _PERSONAL


def _private_registrants(f):
    # Read only the identity and classification fields for suppression. The
    # retained derived SAM tables omit the code and cannot establish clearance.
    if f["group"] in ("sam-raw", "sam-originals"):
        count = 0
        for idx, _, record in original_records(Path(f["path"])):
            if idx < 0:
                continue
            count += 1
            general = (record.get("coreData") or {}).get("generalInformation") or {}
            if any(_personal(general.get(k)) for k in ("entityStructureCode", "entityStructureDesc", "entityTypeDesc")):
                yield (record.get("entityRegistration") or {}).get("ueiSAM")
        if f.get("records") is not None and count != f["records"]:
            raise ValueError("SAM original row count disagrees with retained record inventory")
    else:
        table = pq.ParquetFile(f["path"])
        if "entity_structure_desc" not in table.schema_arrow.names:
            raise ValueError("Missing SAM organization classification column")
        columns = ["uei", "entity_structure_desc"]
        columns += [k for k in ("entity_structure_code", "entity_type_desc") if k in table.schema_arrow.names]
        for batch in table.iter_batches(columns=columns):
            for uei, *classes in zip(*(c.to_pylist() for c in batch.columns)):
                if any(map(_personal, classes)):
                    yield uei


def _classifications(selected):
    # Only an answered USAspending profile can establish a verified child.
    # An explicit personal classification in any generation always prevails.
    typed = {}
    for f in selected:
        if f["path"].endswith(".jsonl"):
            for _, _, body in _profiles(f, Counter()):
                uei = body["uei"]
                personal = any(map(_personal, body.get("business_types") or ()))
                typed[uei] = typed.get(uei, False) or personal
        elif f["source"] in ("sam-entities", "sam_entities.parquet"):
            for uei in _private_registrants(f):
                if _UEI.fullmatch(uei or ""):
                    typed[uei] = True
    return typed


def denied_ueis(files):
    """Return excluded identifiers for private downstream masking, using verified inputs."""
    selected = select_inputs(files)
    if not selected:
        raise ValueError("No SAM or USAspending history inputs")
    return {uei for uei, personal in _classifications(selected).items() if personal}


def partitions(con, files):
    selected = select_inputs(files)
    if not selected:
        raise ValueError("No SAM or USAspending history inputs")
    typed = _classifications(selected)
    denied = {uei for uei, personal in typed.items() if personal}
    con.register("_profile_types", pa.table({"uei": pa.array(list(typed), type=pa.string()),
                                             "denied": pa.array(list(typed.values()), type=pa.bool_())}))
    try:
        for f in selected:
            if f["path"].endswith(".zip"):
                yield from _transactions(con, f)
                continue
            if f["path"].endswith(".jsonl"):
                sql, stats = _profile(con, f, denied)
            elif f["source"].startswith("usaspending"):
                sql, stats = _recipients(con, f)
            else:
                sql, stats = _registration(con, f, denied)
            stats["input_sha256"] = f["sha256"]
            yield "sam-" + f["sha256"][:24], sql, stats
    finally:
        con.unregister("_profile_types")
        con.execute("DROP TABLE IF EXISTS temp._sam")
