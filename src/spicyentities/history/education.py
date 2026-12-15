"""Observations from retained directories, program records and government rosters.

Annual statements never bridge gaps. Reported changes pair their participants
without redirecting an identifier, changing its owner or issuing an ID.
"""
from collections import Counter
import csv
from datetime import date
from io import StringIO, TextIOWrapper
import json
from pathlib import Path
import re
from zipfile import ZipFile

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq

from ..agencies import BRIDGE_SYSTEMS
from .runner import lit


# Current successors are derived by walking the reviewed registry. LCNAF
# mappings have no additional dated names. data.yaml documents field syntax.
_GOV = {"committee_labels.parquet", "era_corroboration.parquet",
        "agency-registry-bridges.parquet", "agency-registry-organizations.parquet",
        "agency-registry-fiscal-codes.parquet", "agency-registry-events.parquet",
        "agency-history-2026-12-05.json"}
_P5 = {"ipeds_hd", "ror", "scorecard", "institutions.parquet", "lifecycle.parquet",
       "ipeds_unitid_reuse_candidates.parquet"}


def select_inputs(files):
    return [r for r in files if r["status"] == "ready" and r["role"] == "input" and (
        (r["group"] == "P5" and r["source"] in _P5 and not r["path"].endswith(".yaml"))
        or (r["group"] in ("GOV-B", "refspec") and r["source"] in _GOV))]


def _cell(value):
    if value is None or str(value).strip() in ("", "-1", "-2", "-3", "-9", "NULL", "PrivacySuppressed"):
        return None
    return str(value)


def _year(year, basis):
    return dict(raw_time=year, date_basis=basis, precision="year")


def _day(raw):
    # Some HD fields were truncated by the publisher, e.g. '7/01/200'.
    if raw and re.fullmatch(r"\d{1,2}/\d{1,2}/\d{4}", raw.strip()):
        m, d, y = map(int, raw.split("/"))
        try:
            return date(y, m, d).isoformat()
        except ValueError:
            pass
    return None


def _pair(row, event, target_system, target, roles, status):
    """One assertion, searchable from both source IDs, including open leads."""
    data = dict(row, event_type=event, event_status=status)
    yield dict(data, participant_role=roles[0])
    if target:
        yield dict(data, participant_role=roles[1], source_system=target_system, source_id=target,
                   value=None)


_ACTIVITY = {"C": "combined", "G": "combined_child", "M": "closed_this_year",
             "D": "deleted_out_of_business", "O": "out_of_scope"}


def _hd(row, year, locator):
    unit = row["UNITID"].strip()
    base = dict(source_system="ipeds_unitid", source_id=unit, record_id=unit, locator=locator,
                scope="campus", **_year(year, "ipeds_directory_year"))
    yield dict(base, kind="name", role="institution", field_path="INSTNM", value=row["INSTNM"],
               address_type="directory", address_line1=row["ADDR"], city=row["CITY"],
               region=row["STABBR"], postal_code=row["ZIP"])
    if row.get("IALIAS"):
        yield dict(base, kind="alias", role="institution", field_path="IALIAS", value=row["IALIAS"])
    for field in ("OPEID", "EIN"):
        if row.get(field):
            yield dict(base, kind="identifier", role="reported_" + field.lower(), field_path=field, value=row[field])
    code, name = row.get("F1SYSCOD"), row.get("F1SYSNAM")
    if code or name:
        data = dict(base, kind="affiliation", role="system_membership", field_path="F1SYSNAM/F1SYSCOD",
                    value=name, event_id=f"ipeds:{year}:{unit}:system")
        yield dict(data, event_type="system_membership", event_status="observed", participant_role="campus")
        if code:
            yield dict(data, event_type="system_membership", event_status="observed", participant_role="system",
                       source_system="ipeds_system", source_id=code, scope="system",
                       kind="name" if name else "affiliation", role="reported_system")

    act, target = row["ACT"], row["NEWID"]
    raw, death = row["CLOSEDAT"], row["DEATHYR"]
    if act in _ACTIVITY or target or raw or death:
        day = _day(raw)
        stamp = dict(base, kind="event", role="directory_status", value=act, field_path="ACT/NEWID",
                     event_id=f"ipeds:{year}:{unit}:activity")
        if day:
            stamp.update(precision="day", date_basis="CLOSEDAT", raw_time=raw, valid_from=day, valid_through=day)
        elif death and re.fullmatch("[0-9]{4}", death):
            stamp.update(_year(death, "DEATHYR"))
        if day and death:
            yield dict(base, kind="attribute", role="reported_death_year", field_path="DEATHYR", value=death)
        if raw and not day:
            yield dict(base, kind="attribute", role="unparsed_closure_date", field_path="CLOSEDAT", value=raw)
        yield from _pair(stamp, _ACTIVITY.get(act, f"status_{act}"), "ipeds_unitid", target,
                         ("subject", "reported_newid"), "reported")
    elif act:
        yield dict(base, kind="registration", role="directory_status", field_path="ACT", value=act)


def _csv(path, stats):
    with ZipFile(path) as archive:
        member, = [n for n in archive.namelist() if n.lower().endswith(".csv") and not n.startswith("__MACOSX/")]
        if path.stem.startswith("HD"):
            # A single survey is small. Older surveys mix ASCII and Windows text.
            raw = archive.read(member)
            try:
                text = raw.decode("utf-8-sig")
            except UnicodeDecodeError:
                text = raw.decode("cp1252")
            stream = StringIO(text, newline="")
            year = path.stem[2:]
        else:
            stream = TextIOWrapper(archive.open(member), encoding="utf-8-sig", newline="")
            year = None
        with stream:
            reader = csv.DictReader(stream)
            reader.fieldnames = [n.strip().upper() for n in reader.fieldnames]
            for number, row in enumerate(reader, 2):
                stats["input_rows"] += 1
                locator = f"{member}:record {number}"
                if year:
                    yield from _hd({k: _cell(row[k]) for k in _HD_COLUMNS if k in row}, year, locator)
                else:
                    base = dict(record_id=row["UNITID"] + "/" + row["OPEID"], locator=locator,
                                source_system="ipeds_unitid", source_id=row["UNITID"], scope="campus",
                                date_basis="scorecard_snapshot", precision="unknown")
                    yield dict(base, kind="name", role="institution", value=_cell(row["INSTNM"]),
                               field_path="INSTNM", city=_cell(row["CITY"]), region=_cell(row["STABBR"]),
                               postal_code=_cell(row["ZIP"]), address_type="directory")
                    if alias := _cell(row.get("ALIAS")):
                        yield dict(base, kind="alias", role="institution", field_path="ALIAS", value=alias)


_HD_COLUMNS = "UNITID INSTNM IALIAS ADDR CITY STABBR ZIP ACT NEWID CLOSEDAT DEATHYR OPEID EIN F1SYSNAM F1SYSCOD".split()


def _crosswalk(path, stats):
    year = path.stem[2:6]
    book = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        sheet = book["Crosswalk"]
        rows = sheet.values
        fields = next(rows)
        for i, cells in enumerate(rows, 2):
            stats["input_rows"] += 1
            row = dict(zip(fields, cells))
            opeid = _cell(row["OPEID"])
            if not opeid:
                stats["empty_opeid"] += 1
                continue
            base = dict(record_id=f"CW{year}:{opeid}:{i}", locator=f"Crosswalk row {i}",
                        source_system="opeid", source_id=opeid.zfill(8), scope="program",
                        **_year(year, "scorecard_crosswalk_year"))
            # Preserve PEPS names separately from names copied from IPEDS.
            for field, role in (("PEPSSchname", "school"), ("PEPSLocname", "location")):
                if name := _cell(row[field]):
                    yield dict(base, kind="name", role=role, value=name, field_path=field)
            for field, role in (("IPEDSMatch", "reported_unitid"), ("OPEIDMain", "main_opeid"),
                                ("PY_OPEID", "prior_opeid"), ("PY_UNITID", "prior_unitid"),
                                ("AddMatch", "additional_unitid")):
                if value := _cell(row[field]):
                    yield dict(base, kind="identifier", role=role, value=value, field_path=field)
        unmatched = book["UNITIDs Not matched"].values
        next(unmatched)
        fields = next(unmatched)
        for i, cells in enumerate(unmatched, 3):
            stats["unmatched_rows"] += 1
            row = dict(zip(fields, cells))
            if unit := _cell(row["UNITID"]):
                yield dict(record_id=f"CW{year}:unit:{unit}:{i}", locator=f"UNITIDs Not matched row {i}",
                           source_system="ipeds_unitid", source_id=unit, scope="campus", kind="name",
                           role="unmatched_unit", value=_cell(row["INSTNM"]), field_path="INSTNM",
                           address_type="directory", address_line1=_cell(row["ADDR"]),
                           city=_cell(row["CITY"]), region=_cell(row["STABBR"]),
                           **_year(year, "scorecard_crosswalk_year"))
            else:
                stats["empty_unitid"] += 1
    finally:
        book.close()


def _objects(stream):
    """Decode the pinned ROR JSON array in bounded buffers, including nested arrays."""
    decoder = json.JSONDecoder()
    separator_pattern = re.compile(r"\s*([,\]])")
    buffer = stream.read(1 << 20).lstrip()
    if not buffer.startswith("["):
        raise ValueError("Expected ROR array")
    pos = 1
    while True:
        while pos < len(buffer) and buffer[pos].isspace():
            pos += 1
        if buffer[pos:pos+1] == "]":
            if buffer[pos+1:].strip() or stream.read().strip():
                raise ValueError("Trailing ROR content")
            return
        try:
            item, end = decoder.raw_decode(buffer, pos)
            separator = separator_pattern.match(buffer, end)
            if separator:
                yield item
                pos = separator.end() - (separator[1] == "]")
                continue
        except json.JSONDecodeError:
            pass
        chunk = stream.read(1 << 20)
        if not chunk:
            raise ValueError("Incomplete ROR record")
        buffer, pos = buffer[pos:] + chunk, 0


def _ror(path, stats):
    with ZipFile(path) as archive:
        member, = [n for n in archive.namelist() if n.endswith(".json")]
        with TextIOWrapper(archive.open(member), encoding="utf-8-sig") as stream:
            for record in _objects(stream):
                stats["input_rows"] += 1
                key = record["id"]
                base = dict(record_id=key, locator=f"{member} id={key}", source_system="ror", source_id=key,
                            scope="research_registry", precision="day", date_basis="registry_record_modified",
                            observed_on=record["admin"]["last_modified"]["date"])
                yield dict(base, kind="registration", role="registry_status", field_path="status",
                           value=record["status"])
                for i, name in enumerate(record["names"]):
                    types = name["types"]
                    yield dict(base, kind="name" if "ror_display" in types else "alias",
                               role="+".join(types), value=name["value"], field_path="names",
                               element_id=f"{i}:{name.get('lang') or 'und'}")
                for i, loc in enumerate(record["locations"]):
                    geo = loc["geonames_details"]
                    yield dict(base, kind="address", role="registry_location", field_path="locations",
                               element_id=f"{i}:{loc['geonames_id']}", address_type="locality",
                               city=geo["name"], region=geo["country_subdivision_code"], country=geo["country_code"])
                if established := record.get("established"):
                    yield dict(base, kind="attribute", role="established", field_path="established",
                               value=str(established), **_year(str(established), "reported_establishment"))
                for i, edge in enumerate(record["relationships"]):
                    relation = edge["type"].lower()
                    if relation not in ("predecessor", "successor", "parent", "child"):
                        continue
                    item = dict(base, kind="event", role="registry_lead", field_path="relationships",
                                element_id=str(i), event_id=f"ror:{key}:{relation}:{edge['id']}",
                                precision="unknown", date_basis="registry_record_modified_only")
                    yield from _pair(item, "has_" + relation, "ror", edge["id"],
                                     ("subject", relation), "lead")


def _lifecycle(row):
    program = row["source_system"] == "scorecard_opeid"
    system = "opeid" if program else "wikidata_org"
    key = row["source_identifier"]
    if program:
        raw = row["date"]
        if not re.fullmatch("[0-9]{8}", raw):
            raise ValueError("Expected Scorecard YYYYMMDD")
        day = date.fromisoformat(raw).isoformat()
        when = dict(valid_from=day, valid_through=day, precision="day", date_basis="program_change", raw_time=raw)
        event = f"{row['detail']}:{row['locator']}"
    else:
        # The derived table lacks the underlying Wikidata date precision.
        when = dict(precision="unknown", date_basis="unverified_precision", raw_time=row["date"] or None)
        event = f"{key}:{row['event']}:{row['target_id']}"
    base = dict(source_system=system, source_id=key, record_id=event, kind="event",
                event_id=f"{system}:{event}", role="program_change" if program else "registry_lead",
                scope="program" if program else "institution", field_path=row["detail"],
                locator=f"{row['source_file']}@{row['source_sha256']}#{row['locator']}",
                captured_at=row["fetched_at"], **when)
    yield from _pair(base, row["event"], system, row["target_id"],
                     ("before", "after") if program else ("subject", "counterpart"),
                     "reported" if program else "lead")


def _table(path, stats):
    seen = {}
    for batch in pq.ParquetFile(path).iter_batches(batch_size=4096):
        for row in batch.to_pylist():
            stats["input_rows"] += 1
            if path.stem == "ipeds_unitid_reuse_candidates":
                key = row["unitid"]
                yield dict(source_system="ipeds_unitid", source_id=key, record_id=key,
                           kind="hold", role="unitid_reuse_candidate", scope="campus",
                           locator=f"unitid={key}", precision="unknown", date_basis="reuse_review")
            elif path.stem in ("lifecycle", "institutions"):
                if row["source_system"] in ("ipeds", "ipeds_system", "ror"):
                    stats["covered_by_original"] += 1
                elif path.stem == "lifecycle":
                    yield from _lifecycle(row)
                else:
                    key = row["source_identifier"]
                    yield dict(source_system="wikidata_org", source_id=key, record_id=key,
                               kind="name" if row["display_name"] else "registration",
                               role="directory_entry", scope=row["record_kind"], value=row["display_name"] or None,
                               locator=row["locator"], precision="unknown", date_basis="source_snapshot",
                               captured_at=row["fetched_at"])
            elif path.stem == "committee_labels":
                key = row["system_code"]
                for field in ("official_name", "loc_name"):
                    if value := row[field]:
                        yield dict(source_system="house_committee", source_id=key,
                                   record_id=f"{key}:{row['era_index']}", scope="committee",
                                   locator=row["source_locator"], kind="name", role=field, value=value,
                                   observed_on=(row["history_update_date"] or "")[:10] or None,
                                   raw_time="/".join((row["start_date"], row["end_date"] or "")),
                                   date_basis="reported_committee_era", precision="day",
                                   valid_from=row["start_date"][:10], valid_through=(row["end_date"] or "")[:10] or None)
            elif path.stem == "era_corroboration":
                key = row["system_code"]
                record = f"{row['file']}:{key}:{row['thomas_full']}:{row['congress']}"
                if row["yaml_name"]:
                    yield dict(source_system="house_committee", source_id=key, record_id=record,
                               scope="committee", kind="name", role="yaml_name", value=row["yaml_name"],
                               locator=record, precision="cycle", raw_time=str(row["congress"]),
                               date_basis="congress")
                else:
                    stats["no_additional_name"] += 1
            elif path.stem == "agency-registry-organizations":
                key = str(row["fr_id"])
                for field in ("name", "short_name"):
                    if value := row[field]:
                        yield dict(source_system="federal_register_agency", source_id=key, record_id=key,
                                   locator=row["resource_iri"], kind="name" if field == "name" else "alias",
                                   role=field, value=value, scope="agency", precision="unknown", date_basis="registry")
            elif path.stem == "agency-registry-events":
                key = row["result"].rsplit(":", 1)[1]
                record = f"{row['event_id']}:{key}"
                # One reported result name can support several transferred functions.
                if record in seen:
                    if seen[record] != row["result_publisher_name"]:
                        raise ValueError("Conflicting agency result names")
                    stats["repeated_result_name"] += 1
                    continue
                seen[record] = row["result_publisher_name"]
                yield dict(source_system="federal_register_agency", source_id=key, record_id=record,
                           locator=record, kind="name", role="event_result_name", scope="agency",
                           value=row["result_publisher_name"], raw_time=row["effective_date"],
                           precision="day", date_basis="event_date_only")
            else:
                bridge = path.stem == "agency-registry-bridges"
                resource = row["object" if bridge else "holder"]
                release = row["object_release_key" if bridge else "source_release"]
                value = row["object_publisher_name" if bridge else "holder_publisher_name"]
                locator = row["candidate_id" if bridge else "row_locator"]
                record = f"{resource}:{locator}"
                if record in seen:
                    if seen[record] != value:
                        raise ValueError("Conflicting agency holder names")
                    stats["repeated_code_holder"] += 1
                    continue
                seen[record] = value
                prefix, key = resource.rsplit(":", 1)
                yield dict(source_system=BRIDGE_SYSTEMS[prefix + ":"], source_id=key,
                           record_id=record, kind="name", role="publisher_name", value=value,
                           locator=locator, scope="agency", observed_on=release[-10:],
                           date_basis="roster_release", precision="day")


def _terminations(path, stats):
    for fact in json.loads(path.read_text())["facts"]:
        stats["input_rows"] += 1
        key = str(fact["agency"])
        yield dict(source_system="federal_register_agency", source_id=key, record_id=fact["reviewedClaim"],
                   kind="event", role="reviewed_history", scope="agency", participant_role="subject",
                   event_id=fact["reviewedClaim"], event_status="reviewed", event_type=fact["kind"],
                   locator=fact["reviewedClaim"], valid_from=fact["effective"], valid_through=fact["effective"],
                   precision="day", date_basis="reviewed_effective_date")


def _emit(con, item, slug, rows, stats):
    # Specify every supplied column. Arrow's default inference only checks
    # the first row and would drop optional fields present on later facts.
    schema = pa.schema([(key, pa.string()) for key in sorted({k for row in rows for k in row})])
    con.register("_education", pa.Table.from_pylist(rows, schema=schema))
    try:
        capture = "" if "captured_at" in schema.names or not item.get("capture") else (
            f", {lit(item['capture'])} AS captured_at")
        yield slug, f"""SELECT *, {lit(item['source'])} AS source, {lit(item['version'])} AS source_version,
            {lit(item['sha256'])} AS source_sha256, {lit(Path(item['path']).name)} AS source_path
            {capture} FROM _education""", dict(stats)
    finally:
        con.unregister("_education")


def partitions(con, files):
    if not files:
        raise ValueError("Missing education history inputs")
    for item in files:
        path = Path(item["path"])
        slug = re.sub("[^a-z0-9_-]", "-", path.stem.lower())
        stats = Counter()
        if item["source"] == "ror":
            reader = _ror
        elif path.suffix == ".zip":
            reader = _csv
        elif path.suffix == ".xlsx":
            reader = _crosswalk
        elif path.suffix == ".json":
            reader = _terminations
        else:
            reader = _table
        page = []
        part = 0
        for row in reader(path, stats):
            page.append(row)
            if reader is _ror and len(page) >= 60000 and row["kind"] == "registration":
                # Keep a record and all its participants in the same part.
                stats["input_rows"] -= 1
                yield from _emit(con, item, f"{slug}-{part}", page[:-1], stats)
                stats.clear()
                stats["input_rows"] = 1
                page = [row]
                part += 1
        if page:
            yield from _emit(con, item, f"{slug}-{part}" if part else slug, page, stats)
        elif not stats["input_rows"]:
            raise ValueError(f"No records in {path.name}")
