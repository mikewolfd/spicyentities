"""Private IRS observations. A reported EIN is never proof of identity or continuity."""

from pathlib import Path
import re
import xml.etree.ElementTree as ET
from zipfile import ZipFile

import pyarrow as pa


def select_inputs(files):
    selected = []
    seen = set()
    for f in files:
        group, source = f["group"], f["source"]
        if f.get("role", "input") != "input" or f.get("status", "ready") != "ready":
            continue
        if not (
            group == "bridge" and re.fullmatch(r"irs990-(?:filings|grants)-\d{4}|irs527-form8871", source)
            or (group, source) in {("irs-eo-bmf", "irs_eo_bmf.parquet"), ("raw", "irs-form990")}
        ):
            continue
        key = (source, f["version"], f["sha256"])
        if key not in seen:
            selected.append(f)
            seen.add(key)
    if not selected:
        raise ValueError("No IRS history inputs")
    return selected


def _lit(value):
    return "'" + value.replace("'", "''") + "'"


# Keep the period of the return on its reported name. The index separately
# records submission, sometimes only to a year and sometimes not at all.
_FILINGS = """
SELECT json_extract_string(source_locator_json, '$.archive.observed_at') AS captured_at,
       ein AS source_id, filing_id AS record_id, 'name' AS kind, organization_name AS value,
       'organization_name' AS field_path, 'tax_period' AS date_basis, 'period' AS precision,
       tax_period_begin AS observed_on, tax_period_end AS observed_through,
       NULL AS raw_time, 'own_return' AS scope
FROM {table}
UNION ALL BY NAME
SELECT json_extract_string(source_locator_json, '$.archive.observed_at') AS captured_at,
       ein AS source_id, filing_id AS record_id, 'filing' AS kind,
       amended_status AS value, 'amended_status' AS field_path,
       'index_submission' AS date_basis,
       CASE WHEN submitted IS NULL THEN 'unknown'
            WHEN regexp_full_match(submitted, '[0-9]{{4}}') THEN 'year' ELSE 'day' END AS precision,
       CASE WHEN NOT regexp_full_match(submitted, '[0-9]{{4}}')
            THEN strptime(submitted, ['%m/%d/%Y %I:%M:%S %p', '%m/%d/%Y'])::DATE END AS observed_on,
       submitted AS raw_time, 'own_return' AS scope
FROM (SELECT ein, filing_id, source_locator_json, amended_status, json_extract_string(index_native_json, '$.SUB_DATE') AS submitted
      FROM {table})
"""

# Project only the allowed XML subtree, independent of key order and XML
# namespaces. Entries without business evidence keep a content-free hold.
_GRANTS = """
WITH entries AS (
    SELECT json_extract_string(source_locator_json, '$.archive.observed_at') AS captured_at, filing_id || ':' || source_xpath || ':' || entry_ordinal AS record_id,
           nullif(trim(recipient_ein), '') AS reported_ein, recipient_name, submission_year,
           from_json(native_entry_json,
             '{{"tag":"VARCHAR","children":[{{"tag":"VARCHAR","children":[{{"tag":"VARCHAR","text":"VARCHAR"}}]}}]}}'
           ) AS entry
    FROM {table}
), blocks AS (
    SELECT *, list_transform(entry.children, x -> regexp_replace(x.tag, '^.*[}}]', '')) AS tags,
           list_filter(entry.children, x -> regexp_replace(x.tag, '^.*[}}]', '')
                        IN ('USAddress', 'ForeignAddress'))[1] AS address
    FROM entries
), recipients AS (
    SELECT *, ends_with(entry.tag, 'RecipientTable')
              AND list_contains(tags, 'RecipientBusinessName')
              AND NOT list_has_any(tags, ['RecipientPersonNm', 'RecipientPersonName', 'PersonNm']) AS business,
           map_from_entries(list_transform(address.children, x ->
               (regexp_replace(x.tag, '^.*[}}]', ''), x.text))) AS fields
    FROM blocks
)
SELECT captured_at, record_id, CASE WHEN business AND reported_ein IS NOT NULL THEN 'ein'
                        ELSE 'irs990_unlinked_recipient' END AS source_system,
       CASE WHEN business THEN coalesce(reported_ein, record_id) ELSE record_id END AS source_id,
       CASE WHEN business THEN 'name' ELSE 'hold' END AS kind,
       CASE WHEN business THEN recipient_name END AS value,
       CASE WHEN business THEN 'RecipientBusinessName' ELSE 'RecipientTable' END AS field_path,
       'third_party' AS scope, 'submission_year' AS date_basis,
       'year' AS precision, submission_year AS raw_time,
       CASE WHEN business AND address IS NOT NULL THEN 'reported_recipient' END AS address_type,
       CASE WHEN business THEN coalesce(fields['AddressLine1Txt'], fields['AddressLine1']) END AS address_line1,
       CASE WHEN business THEN coalesce(fields['AddressLine2Txt'], fields['AddressLine2']) END AS address_line2,
       CASE WHEN business THEN coalesce(fields['CityNm'], fields['City']) END AS city,
       CASE WHEN business THEN coalesce(fields['StateAbbreviationCd'], fields['State'], fields['ProvinceOrStateNm']) END AS region,
       CASE WHEN business THEN coalesce(fields['ZIPCd'], fields['ZIPCode'], fields['ForeignPostalCd']) END AS postal_code,
       CASE WHEN business THEN coalesce(fields['CountryCd'], fields['Country'],
            CASE WHEN ends_with(address.tag, 'USAddress') THEN 'US' END) END AS country
FROM recipients
"""

_BMF = """
SELECT ein AS source_id, source_region || ':' || source_row_number AS record_id,
       'name' AS kind, name AS value, 'name' AS field_path, 'roster' AS scope,
       'snapshot' AS date_basis, 'day' AS precision, snapshot_date AS observed_on,
       'mailing' AS address_type, street AS address_line1, city, state AS region, zip_code AS postal_code
FROM {table}
UNION ALL BY NAME
SELECT ein AS source_id, source_region || ':' || source_row_number AS record_id,
       'registration' AS kind, 'affiliation_code/group_exemption_number' AS field_path,
       to_json(struct_pack(affiliation_code := affiliation_code,
                           group_exemption_number := group_exemption_number))::VARCHAR AS value,
       'roster' AS scope, 'snapshot' AS date_basis, 'day' AS precision, snapshot_date AS observed_on
FROM {table}
"""


def _political():
    # Independent flags preserve simultaneous amended and final reports.
    parts = []
    for prefix in ("mailing", "business"):
        a = prefix + "_address_"
        name = "'name' AS kind, organization_name AS value, 'organization_name'" if prefix == "mailing" else (
            "'address' AS kind, NULL AS value, 'business_address'")
        where = "" if prefix == "mailing" else (
            f"WHERE length(trim(concat({a}1, {a}2, {a}city, {a}state, {a}zip_code, {a}zip_ext))) > 0")
        parts.append(f"""
            SELECT *, {name} AS field_path, '{prefix}' AS address_type,
                   {a}1 AS address_line1, {a}2 AS address_line2, {a}city AS city, {a}state AS region,
                   concat_ws('-', nullif({a}zip_code,''), nullif({a}zip_ext,'')) AS postal_code
            FROM reports {where}""")
    for flag in ("initial", "amended", "final"):
        parts.append(f"""
            SELECT *, 'event' AS kind, '{flag}_report_indicator' AS field_path,
                   'irs8871:' || record_id || ':{flag}' AS event_id,
                   '{flag}_report' AS event_type, 'reported' AS event_status, 'filer' AS participant_role
            FROM reports WHERE {flag}_report_indicator = '1'""")
    for field in ("established_date", "material_change_date"):
        parts.append(f"""
            SELECT * REPLACE ({field} AS observed_on, {field}_raw AS raw_time, 'reported_{field}' AS date_basis),
                   'event' AS kind, '{field}' AS field_path, 'irs8871:' || record_id || ':{field}' AS event_id,
                   '{field}' AS event_type, 'reported' AS event_status, 'filer' AS participant_role
            FROM reports WHERE {field} IS NOT NULL""")
    return """
    WITH reports AS (
        SELECT ein AS source_id, form_id_number::VARCHAR AS record_id,
               'political_organization' AS scope, 'irs_insert' AS date_basis,
               'day' AS precision, insert_datetime_raw AS raw_time,
               strptime(insert_datetime_raw, '%Y-%m-%d %H:%M:%S')::DATE AS observed_on,
               observed_at AS captured_at, organization_name, columns('^(mailing_address_|business_address_)'),
               initial_report_indicator, amended_report_indicator, final_report_indicator,
               established_date, established_date_raw, material_change_date, material_change_date_raw
        FROM {table})
    SELECT source_id, record_id, scope, date_basis, precision, raw_time, observed_on, captured_at,
           kind, value, field_path, address_type, address_line1, address_line2, city, region,
           postal_code, event_id, event_type, event_status, participant_role
    FROM (""" + " UNION ALL BY NAME ".join(parts) + ")"


_INDICATORS = {
    "FinalReturnInd": "final_return", "NameChangeInd": "name_change",
    "AddressChangeInd": "address_change", "InitialReturnInd": "initial_return",
    "AmendedReturnInd": "amended_return", "TerminateOperationsInd": "terminate_operations",
}


def _return_rows(member, stream):
    # No descendant searches. In particular, avoid preparers, contacts, and
    # addresses on attached schedules. Read a single verified member at a time.
    root = ET.parse(stream).getroot()
    for element in root.iter():
        element.tag = element.tag.rsplit("}", 1)[-1]
    header = root.find("ReturnHeader")
    filer = header.find("Filer")
    form = header.findtext("ReturnTypeCd")
    if form not in {"990", "990EZ", "990T", "990PF"}:
        raise ValueError(f"Unexpected return type for {member}")
    if not re.fullmatch(r"(?:[A-Za-z0-9_-]+/)*[0-9]+_public\.xml", member):
        raise ValueError("Unexpected IRS XML member name")
    common = dict(source_id=filer.findtext("EIN"), record_id=Path(member).name.split("_")[0],
                  locator=member, scope="own_return_" + form, observed_on=header.findtext("TaxPeriodBeginDt"),
                  observed_through=header.findtext("TaxPeriodEndDt"), date_basis="tax_period", precision="period")
    address = filer.find("USAddress")
    country = "US"
    if address is None:
        address = filer.find("ForeignAddress")
        country = address.findtext("CountryCd") if address is not None else None
    fields = {}
    if address is not None:
        fields = dict(address_type="filer", country=country, address_line1=address.findtext("AddressLine1Txt"),
                      address_line2=address.findtext("AddressLine2Txt"), city=address.findtext("CityNm"),
                      region=address.findtext("StateAbbreviationCd") or address.findtext("ProvinceOrStateNm"),
                      postal_code=address.findtext("ZIPCd") or address.findtext("ForeignPostalCd"))
    name = " ".join(x.text for x in filer.findall("BusinessName/*")
                    if x.tag in {"BusinessNameLine1Txt", "BusinessNameLine2Txt"} and x.text)
    yield dict(common, **fields, kind="name", field_path="ReturnHeader/Filer/BusinessName", value=name)
    for indicator, event in _INDICATORS.items():
        path = f"ReturnData/IRS{form}/{indicator}"
        if root.findtext(path) in {"X", "true", "1"}:
            yield dict(common, kind="event", field_path=path, event_type=event, event_status="reported",
                       event_id=f"irs990:{common['record_id']}:{indicator}", participant_role="filer")


_XML_SCHEMA = pa.schema([(k, pa.string()) for k in (
    "source_id", "record_id", "locator", "scope", "observed_on", "observed_through", "date_basis",
    "precision", "address_type", "country", "address_line1", "address_line2", "city", "region",
    "postal_code", "kind", "field_path", "value", "event_type", "event_id", "event_status", "participant_role"
)])


def _xml(con, path):
    count = 0
    batch = []
    con.register("_irs_batch", pa.Table.from_pylist([], schema=_XML_SCHEMA))
    con.execute("CREATE OR REPLACE TEMP TABLE _irs_xml AS FROM _irs_batch")
    with ZipFile(path) as archive:
        for member in archive.infolist():
            if member.is_dir():
                continue
            with archive.open(member) as stream:
                batch.extend(_return_rows(member.filename, stream))
            count += 1
            if len(batch) >= 1024:
                con.register("_irs_batch", pa.Table.from_pylist(batch, schema=_XML_SCHEMA))
                con.execute("INSERT INTO _irs_xml FROM _irs_batch")
                batch.clear()
    con.register("_irs_batch", pa.Table.from_pylist(batch, schema=_XML_SCHEMA))
    con.execute("INSERT INTO _irs_xml FROM _irs_batch")
    con.unregister("_irs_batch")
    return count


def partitions(con, files):
    for f in select_inputs(files):
        source = f["source"]
        path = f["path"]
        count = f.get("rows")
        role = "filer"
        extra = "'ein' AS source_system, record_id AS locator,"
        if source == "irs-form990":
            count = _xml(con, path)
            template = "SELECT * FROM _irs_xml"
            extra = "'ein' AS source_system,"
            if f.get("capture"):
                extra += _lit(f["capture"]) + " AS captured_at,"
        elif source == "irs_eo_bmf.parquet":
            template, role = _BMF, "roster_organization"
        elif source == "irs527-form8871":
            template = _political()
        elif source.startswith("irs990-grants-"):
            template, role = _GRANTS, "reported_recipient"
            extra = "record_id AS locator,"
        else:
            template = _FILINGS
        query = template.format(table=f"read_parquet({_lit(path)})")
        sql = f"""SELECT {_lit(source)} AS source, {_lit(f['version'])} AS source_version,
                        {_lit(Path(path).name)} AS source_path, {_lit(f['sha256'])} AS source_sha256,
                        'irs@1' AS method_version, '{role}' AS role, {extra} *
                 FROM ({query})"""
        slug = source.replace(".parquet", "") + "-" + f["sha256"][:12]
        yield slug, sql, {"input_rows": count}
