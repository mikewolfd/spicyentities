"""Private observations of committees and organizations on lobbying filings.

Source IDs are never owners. One filing has several participants. Ending that
engagement does not end an organization. Use the existing reviewed registry
for standing relationships, including sponsors. No candidate records here.
"""
from collections import defaultdict
from pathlib import Path

import pyarrow as pa

from spicyentities import guards
from spicyentities.guards import system_pattern
from spicyentities.names import normalized_sql
from spicyentities.relationships import NO_VALUE_NAMES, individual_free, require_allowed

from .runner import lit

# Exact identifier systems this reader validates via `guards.system_pattern`.
GUARD_SYSTEMS: tuple[str, ...] = ("fec_committee", "lda_client", "lda_registrant")

# The two profile readers extend the existing P4 *identifier* observation
# path. Neither table is a source of standing relationships.
_TABLES = {"fec_committee_history", "fec_committees", "lobbying_filings",
           "lobbying_clients", "lobbying_registrants", "lobbying_affiliated_organizations",
           "lobbying_foreign_entities"}
_API = {"fec-committees": "https://api.open.fec.gov/v1/committees/",
        "lobbying-filings": "https://lda.gov/api/v1/filings/"}
_ADDRESS = "address_1,address_2,address_3,address_4,city,state,zip,country"
_FILING_ADDRESS = "registrant_address_1,registrant_address_2,registrant_city,registrant_state,registrant_zip,registrant_country"
_CORE = "filing_uuid,filing_type,filing_year,filing_period,dt_posted,registrant_id,registrant_name,client_id,client_name"


def select_inputs(files):
    selected = []
    for f in files:
        if f.get("family") != "civic" or f["status"] != "ready" or f["role"] != "input":
            continue
        if f["group"] == "raw":
            if f["source"] not in _API or f["original_url"].split("?")[0] != _API[f["source"]]:
                raise ValueError("Unapproved civic page")
        else:
            table = Path(f["path"]).stem.replace("-", "_")
            if table not in _TABLES or Path(f["source"]).stem.replace("-", "_") != table:
                raise ValueError("Unapproved civic table")
            if table not in ("fec_committees", "lobbying_registrants"):
                require_allowed(table)
        selected.append(f)
    # Prefer the complete, pinned tables. This only selects the locator for
    # identical copies. It never chooses between conflicting values.
    return sorted(selected, key=lambda f: (f["group"] == "raw", f["group"] != "RL0", f["sha256"]))


def _fields(names):
    return ", ".join(f"{name} VARCHAR" for name in names.split(","))


def _pages(con, files, family, fields, receipt):
    """Read only specified fields. The retained acquisition log is not a page."""
    # Read each object once. Joining its path to the manifest below restores
    # every capture reference without multiplying the page by itself.
    paths = sorted({f["path"] for f in files if f["group"] == "raw" and f["source"] == family})
    if not paths:
        return None
    source = "fec_pages" if family == "fec-committees" else "lda_pages"
    columns = lit("STRUCT(" + fields + ")[]")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE civic_page AS
        SELECT fid,results,event FROM read_json(?, filename=true,
             columns={{results: {columns},event:'VARCHAR'}}) j
        JOIN civic_files f ON j.filename=f.path""", [paths])
    for fid, n, event, freq in con.execute("""
            SELECT fid,len(results),event,count(*) FROM civic_page GROUP BY ALL""").fetchall():
        entry = receipt.setdefault(fid, dict(sha256=files[fid]["sha256"], rows=0))
        if event and n is None:
            entry.setdefault("acquisition_events", {})[event] = freq
            entry["rows"] += freq
        elif not event and n is not None and freq == 1:
            entry["rows"] += n
        else:
            raise ValueError("Unaccounted civic page")
    con.execute(f"""CREATE TEMP TABLE {source} AS
        SELECT fid, unnest(results) AS item, generate_subscripts(results,1)-1 AS pos
        FROM civic_page""")
    con.execute("DROP TABLE civic_page")
    return source


def _organization(field):
    # Neither an organizational word inside a person's description nor a
    # generic surname (Bank, Group) establishes an organization. Require a
    # legal or institutional form and hold mixed and person-like labels.
    legal = r"inc|incorporated|corp|corporation|company|llc|ltd|limited|llp|pllc"
    institution = (r"foundation|association|assn|coalition|committee|pac|council|university|"
                   r"college|schools?|institute|society|union|federation|hospital|municipality|district")
    positive = (rf"(?i)(\S.+\s({legal}|{institution})[., ]*$|"
                r"^(city|county|state|village|town|university|department|association) of \S)")
    mixed = (r"(?i)[@/;:()]|,\s*\p{L}+\s+\S|\s[-–—]\s|^\S+\s+\S+\s+(for|at|of|with)\s+|\b(individual|sole prop(rietor(ship)?)?|self.employed|"
             r"d[. ]*b[. ]*a|doing business as|attn|attention|care of|on behalf of|"
             r"employed by|working for|affiliated with|employee of|on behalf|member of|agent for|"
             r"obo|representing|representative|attorney|lobbyist|consultant|president|"
             r"mr|mrs|ms|dr|prof|esq(uire)?|jr|sr|m[. ]?d|ph[. ]?d|j[. ]?d|cpa)\b")
    person = rf"(?i)^\s*[\p{{L}}.'-]+\s+(\p{{L}}\.?\s+)?[\p{{L}}.'-]+,?\s+({legal})[., ]*$"
    return (f"coalesce(regexp_matches({field},{lit(positive)}) "
            f"AND NOT regexp_matches({field},{lit(mixed + '|' + person)}),false)")


def _office(fields, allowed):
    names = ("address_line1", "address_line2", "city", "region", "postal_code", "country")
    # A bare street may be a home even on a corporate filing. Keep a street
    # only with explicit office or postal-box evidence and no personal cue.
    office = r"(?i)\b(office|suite|ste|floor|fl|building|bldg|p[. ]*o[. ]*box)\b"
    restricted = r"(?i)\b(attn|attention|c/o|care of|home|residence|residential|apt|apartment)\b|@"
    street = f"concat_ws(' ',{fields[0]},{fields[1]})"
    approved = (f"({allowed}) AND (trim({street})='' OR regexp_matches({street},{lit(office)})) "
                f"AND NOT regexp_matches(concat_ws(' ',{','.join(fields)}),{lit(restricted)})")
    return ", ".join(f"CASE WHEN {approved} THEN {col} END AS {name}"
                     for col, name in zip(fields, names, strict=True))


def _merge(con, table, *, report=False):
    # fid and pos reference the pinned receipt's file map and zero-based row
    # or JSON result. Keep every occurrence, even when names are suppressed.
    canonical = "first(fid ORDER BY partial,fid)" if report else "min(fid)"
    exclude = "fid,pos,partial" if report else "fid,pos"
    detail = """EXCLUDE(detail), detail IS NULL AS partial,
        CASE WHEN detail IS NULL AND count(DISTINCT detail) OVER w=1
             THEN first_value(detail IGNORE NULLS) OVER w ELSE detail END AS detail
        FROM batch WINDOW w AS (PARTITION BY core ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
    """ if report else "FROM batch"
    con.execute(f"""CREATE OR REPLACE TEMP TABLE unique_rows AS
        WITH batch AS (SELECT * FROM {table}), expanded AS (SELECT * {detail})
        SELECT * EXCLUDE({exclude}), {canonical} AS fid,
            string_agg(fid::VARCHAR||':'||pos,',' ORDER BY fid,pos) AS copies,
            count(*) AS occurrences FROM expanded GROUP BY ALL""")
    return con.execute("SELECT coalesce(sum(occurrences),0),count(*) FROM unique_rows").fetchone()


def _meta(source, record):
    return f"""{lit(source)} AS source, f.version AS source_version, f.sha AS source_sha256,
        f.short_path AS source_path, {record} AS record_id,
        {lit(source + '#')} || copies AS locator, 'civic@1' AS method_version"""


def _stats(con, rows, distinct, hold="false"):
    held = con.execute(f"SELECT count(*) FILTER(WHERE {hold}) FROM unique_rows").fetchone()[0]
    return dict(input_rows=rows, distinct_records=distinct, copies=rows-distinct, held_records=held)


def _committee(con, table, query, cycle=False):
    con.execute(f"CREATE OR REPLACE TEMP VIEW fec_source AS {query}")
    clean = individual_free(con, "fec_source", (), ("committee_id",))
    bad_id = f"NOT regexp_full_match(committee_id,{lit(guards.system_pattern('fec_committee'))})"
    if cycle:
        bad_id += " OR cycle IS NULL OR NOT regexp_full_match(cycle::VARCHAR,'[0-9]{4}')"
    con.execute(f"CREATE OR REPLACE TEMP VIEW fec_safe AS SELECT * FROM {clean} WHERE NOT ({bad_id})")
    rows, distinct = _merge(con, "fec_safe")
    total = con.execute("SELECT count(*) FROM fec_source").fetchone()[0]
    stats = _stats(con, rows, distinct, "nullif(trim(name),'') IS NULL")
    stats.update(input_rows=total, invalid_key_holds=total-rows)
    record = "committee_id||'/'||cycle" if cycle else "committee_id"
    raw = "cycle::VARCHAR" if cycle else "NULL::VARCHAR"
    basis = "'cycle' AS precision, 'reported_cycle'" if cycle else "'unknown' AS precision, 'committee_snapshot'"
    common = f"""{_meta(table, record)}, f.captured AS captured_at, {raw} AS raw_time,
        {basis} AS date_basis, 'committee' AS scope"""
    fields = (["street_1", "street_2", "city", "state", "zip", "NULL::VARCHAR"] if cycle
              else ["NULL::VARCHAR"]*3 + ["state", "NULL::VARCHAR", "NULL::VARCHAR"])
    sql = f"""SELECT {common}, 'fec_committee' AS source_system, committee_id AS source_id,
        IF(nullif(trim(name),'') IS NULL,'held_blank_name','name') AS kind, 'committee' AS role,
        name AS value, 'committee_office' AS address_type, {_office(fields, 'true')}
        FROM unique_rows JOIN civic_files f USING(fid)"""
    if cycle:
        stats["connected_name_holds"] = con.execute(f"""SELECT count(*) FROM unique_rows
            WHERE {normalized_sql('connected_organization_name')} NOT IN {NO_VALUE_NAMES!r}
            AND NOT ({_organization('connected_organization_name')})""").fetchone()[0]
        # A name-only mention belongs to its own occurrence, never to the
        # committee's alias history, and cannot become an identity link.
        sql += f""" UNION ALL BY NAME SELECT {common}, 'fec_connected_mention' AS source_system,
            {record} AS source_id, 'connected_organization' AS role,
            IF({_organization('connected_organization_name')},'name','held_ambiguous_party') AS kind,
            IF({_organization('connected_organization_name')},connected_organization_name,NULL) AS value,
            'connected_organization_name' AS field_path
            FROM unique_rows JOIN civic_files f USING(fid)
            WHERE {normalized_sql('connected_organization_name')} NOT IN {NO_VALUE_NAMES!r}"""
    if table == "fec_affiliated_mentions":
        stats["reported_none"], stats["held_records"] = con.execute(f"""
            SELECT count(*) FILTER ({normalized_sql('name')} IN {NO_VALUE_NAMES!r}),
                 count(*) FILTER ({normalized_sql('name')} NOT IN {NO_VALUE_NAMES!r}
                                  AND NOT ({_organization('name')})) FROM unique_rows""").fetchone()
        sql = f"""SELECT {common}, 'fec_affiliated_mention' AS source_system, committee_id AS source_id,
            'affiliated_committee' AS role, 'affiliated_committee_name' AS field_path,
            IF({_organization('name')},'name','held_ambiguous_party') AS kind,
            IF({_organization('name')},name,NULL) AS value
            FROM unique_rows JOIN civic_files f USING(fid)
            WHERE {normalized_sql('name')} NOT IN {NO_VALUE_NAMES!r}"""
    yield table, sql, stats


def _profiles(con, table, query, role, filings):
    con.execute(f"CREATE OR REPLACE TEMP VIEW profile_rows AS {query}")
    rows, distinct = _merge(con, "profile_rows")
    affiliate = role == "affiliate"
    system = "lda_affiliate_mention" if affiliate else "lda_" + role
    key = "filing_uuid||'/'||affiliated_organization_index" if affiliate else role + "_id"
    valid = ("try_cast(filing_uuid AS UUID) IS NOT NULL AND affiliated_organization_index >= 0"
             if affiliate else f"regexp_full_match({key},{lit(guards.system_pattern(system))})")
    allowed = _organization("name")
    stats = _stats(con, rows, distinct, f"({valid} AND {allowed}) IS NOT TRUE")
    stats["invalid_key_holds"] = con.execute(
        f"SELECT count(*) FROM unique_rows WHERE ({valid}) IS NOT TRUE").fetchone()[0]
    if role == "client":
        fields = ["NULL::VARCHAR"]*3 + ["state", "NULL::VARCHAR", "country"]
    else:
        fields = ["address_1", "nullif(concat_ws(chr(10),address_2,address_3,address_4),'')",
                  "city", "state", "zip", "country"]
    date = "f.captured" if affiliate else "snapshot"
    join = ""
    precision = "'unknown'"
    if affiliate and filings:
        # No chronological guess when alternative exports disagree on the
        # posted day. The filing UUID remains available for manual review.
        reports = " UNION ALL ".join(filings)
        con.execute(f"""CREATE OR REPLACE TEMP TABLE affiliate_dates AS
            SELECT core.filing_uuid AS uuid,
                 IF(count(DISTINCT core.dt_posted::DATE)=1,min(core.dt_posted::DATE),NULL) AS observed_on
            FROM ({reports}) WHERE core.filing_uuid IN (SELECT filing_uuid FROM unique_rows)
            GROUP BY core.filing_uuid""")
        join = "LEFT JOIN affiliate_dates ON uuid=filing_uuid"
        precision = "IF(observed_on IS NULL,'unknown','day')"
        stats["missing_or_ambiguous_posted_day"] = con.execute(
            f"SELECT count(*) FROM unique_rows {join} WHERE observed_on IS NULL").fetchone()[0]
    extra = ("""'lda:'||filing_uuid AS event_id, 'filing' AS event_type,
                'affiliate' AS participant_role, affiliated_organization_index AS element_id,"""
             if affiliate else "captured_filing_uuid AS element_id, profile_time AS raw_time,")
    yield table, f"""SELECT {_meta(table, key)}, {lit(system)} AS source_system, {key} AS source_id,
        {lit(role)} AS role, IF({allowed},'name','held_ambiguous_party') AS kind,
        CASE WHEN {allowed} THEN name END AS value, {lit(role + '_profile')} AS scope,
        {extra} {date} AS captured_at, {precision} AS precision,
        {'observed_on,' if join else ''}
        {lit('filing' if affiliate else 'profile_snapshot')} AS date_basis,
        {lit(role + '_reported')} AS address_type, {_office(fields, allowed)}
        FROM unique_rows JOIN civic_files f USING(fid) {join} WHERE {valid}""", stats


def _filings(con, queries):
    con.execute("CREATE TEMP TABLE all_reports AS " + " UNION ALL ".join(queries))
    # Group complete reports first. A short export is a copy only when its
    # entire projected content agrees and the omitted detail has one version.
    count = con.execute("SELECT count(*) FROM all_reports").fetchone()[0]
    chunks = max(1, (count + 399999) // 400000)
    for index in range(chunks):
        rows, distinct = _merge(con, f"all_reports WHERE hash(core.filing_uuid)%{chunks}={index}", report=True)
        valid = "try_cast(core.filing_uuid AS UUID) IS NOT NULL"
        stats = _stats(con, rows, distinct, "NOT " + valid)
        # Extreme date discrepancies (including a year 3014) remain as
        # reported text. Never turn them into dated catalog events.
        plausible = "abs(year(detail.termination_date) - try_cast(core.filing_year AS INTEGER)) <= 1"
        stats["termination_date_holds"] = con.execute(f"""SELECT count(*) FROM unique_rows
            WHERE detail.termination_date IS NOT NULL AND ({plausible}) IS NOT TRUE""").fetchone()[0]
        parts = []
        for role in ("client", "registrant"):
            system = "lda_" + role
            name, key = f"core.{role}_name", f"core.{role}_id"
            id_ok = f"regexp_full_match({key},{lit(guards.system_pattern(system))})"
            allowed = _organization(name)
            missing, masked = con.execute(f"""SELECT count(*) FILTER(({id_ok}) IS NOT TRUE),
                count(*) FILTER({id_ok} AND NOT ({allowed})) FROM unique_rows WHERE {valid}""").fetchone()
            stats[role + "_id_holds"] = missing
            stats[role + "_party_holds"] = masked
            office = ""
            if role == "registrant":
                fields = ["detail." + c for c in _FILING_ADDRESS.split(",")]
                office = f", 'registrant_filing' AS address_type, {_office(fields, allowed)}"
            identity = f"""{_meta('lobbying_filings', 'core.filing_uuid')},
                {lit(system)} AS source_system, {key} AS source_id, {lit(role)} AS role,
                f.captured AS captured_at, {lit(role)} AS participant_role, core.filing_type AS event_status"""
            parts.append(f"""SELECT {identity}, 'lda:'||core.filing_uuid AS event_id, 'filing' AS event_type,
                IF({allowed},'name','held_ambiguous_party') AS kind,
                CASE WHEN {allowed} THEN {name} END AS value, {lit(role + '_name')} AS field_path,
                'representation_filing' AS scope, concat_ws('/',core.filing_year,core.filing_period) AS raw_time,
                'filing_posted_utc' AS date_basis, core.dt_posted::DATE AS observed_on,
                IF(core.dt_posted IS NULL,'unknown','day') AS precision {office}
                FROM unique_rows JOIN civic_files f USING(fid) WHERE {valid} AND {id_ok}""")

            parts.append(f"""SELECT {identity}, 'lda:end:'||core.filing_uuid AS event_id,
                'representation_termination' AS event_type, 'representation' AS scope,
                IF({plausible},'event','held_termination_date') AS kind, 'termination_date' AS field_path,
                detail.termination_date::VARCHAR AS raw_time, 'reported_termination' AS date_basis,
                CASE WHEN {plausible} THEN detail.termination_date END AS observed_on, 'day' AS precision
                FROM unique_rows JOIN civic_files f USING(fid)
                WHERE {valid} AND {id_ok} AND detail.termination_date IS NOT NULL""")
        yield f"lda_filings_{index:02}", " UNION ALL BY NAME ".join(parts), stats
    con.execute("DROP TABLE all_reports")


def _report(source, complete):
    core = _CORE.replace("filing_year", "filing_year::VARCHAR AS filing_year").replace(
        "dt_posted", "dt_posted::TIMESTAMPTZ AS dt_posted")
    detail = ("struct_pack(" + _FILING_ADDRESS + ",termination_date)" if complete else
              "NULL::STRUCT(" + _fields(_FILING_ADDRESS) + ",termination_date DATE)")
    return f"""SELECT fid,pos,struct_pack({_CORE}) AS core, {detail} AS detail
        FROM (SELECT fid,pos,{core}{',' + _FILING_ADDRESS + ',termination_date::DATE AS termination_date' if complete else ''}
              FROM {source})"""


def partitions(con, files):
    files = select_inputs(files)
    if not files:
        raise ValueError("No civic inputs")
    con.execute("SET TimeZone='UTC'")
    metadata = [dict(fid=i, path=f["path"], short_path=Path(f["path"]).name,
                     version=f["version"], sha=f["sha256"], captured=f.get("capture"))
                for i, f in enumerate(files)]
    con.register("civic_map", pa.Table.from_pylist(metadata))
    con.execute("CREATE TEMP TABLE civic_files AS SELECT * FROM civic_map")
    groups = defaultdict(list)
    receipt = {}
    for fid, f in enumerate(files):
        if f["group"] == "raw":
            continue
        table = Path(f["path"]).stem.replace("-", "_")
        path = lit(f["path"])
        source = f"(SELECT {fid} AS fid,file_row_number AS pos,* FROM read_parquet({path},file_row_number=true))"
        rows = con.execute(f"SELECT count(*) FROM {source}").fetchone()[0]
        if f["rows"] is not None and rows != f["rows"]:
            raise ValueError("Civic row count mismatch")
        receipt[fid] = dict(sha256=f["sha256"], rows=rows)
        if table == "lobbying_foreign_entities":
            receipt[fid]["held_unclassified_foreign_parties"] = rows
            continue
        if table == "lobbying_filings":
            columns = {c[0] for c in con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()}
            groups[table].append(_report(source, "termination_date" in columns))
        else:
            fields = {
                "fec_committees": "committee_id,name,state",
                "fec_committee_history": "committee_id,name,cycle,street_1,street_2,city,state,zip,connected_organization_name",
                "lobbying_clients": "client_id,name,state,country,captured_filing_uuid,captured_at AS snapshot,effective_date::VARCHAR AS profile_time",
                "lobbying_registrants": f"registrant_id,name,{_ADDRESS},captured_filing_uuid,captured_at AS snapshot,dt_updated::VARCHAR AS profile_time",
                "lobbying_affiliated_organizations": "filing_uuid,affiliated_organization_index,name," + _ADDRESS,
            }[table]
            groups[table].append(f"SELECT fid,pos,{fields} FROM {source}")

    fec = _pages(con, files, "fec-committees", _fields("committee_id,name,state,affiliated_committee_name"), receipt)
    if fec:
        groups["fec_committees"].append("SELECT fid,pos,item.committee_id,item.name,item.state FROM fec_pages")
        groups["fec_affiliated_mentions"].append("""SELECT fid,pos,item.committee_id AS committee_id,
            item.affiliated_committee_name AS name FROM fec_pages""")
    lda = _pages(con, files, "lobbying-filings",
                 _fields("filing_uuid,filing_type,filing_year,filing_period,dt_posted,termination_date," + _FILING_ADDRESS)
                 + f",registrant STRUCT({_fields('id,name,dt_updated,' + _ADDRESS)}),"
                 + f"client STRUCT({_fields('id,name,state,country,effective_date')}),"
                 + f"affiliated_organizations STRUCT({_fields('name,' + _ADDRESS)})[]", receipt)
    if lda:
        groups["lobbying_filings"].append(_report("""(SELECT fid,pos,item.*,
            item.client.id AS client_id,item.client.name AS client_name,
            item.registrant.id AS registrant_id,item.registrant.name AS registrant_name FROM lda_pages)""", True))
        for role, fields, date in (("client", "state,country", "effective_date"),
                                   ("registrant", _ADDRESS, "dt_updated")):
            cols = ",".join(f"item.{role}.{k} AS {k}" for k in fields.split(","))
            groups[f"lobbying_{role}s"].append(f"""SELECT fid,pos,item.{role}.id AS {role}_id,
                item.{role}.name AS name,{cols},item.filing_uuid AS captured_filing_uuid,
                captured AS snapshot,item.{role}.{date} AS profile_time
                FROM lda_pages JOIN civic_files USING(fid)""")
        groups["lobbying_affiliated_organizations"].append("""SELECT fid,pos,filing_uuid,
            affiliated_organization_index,a.* FROM (SELECT fid,pos,item.filing_uuid AS filing_uuid,
            generate_subscripts(item.affiliated_organizations,1)-1 AS affiliated_organization_index,
            unnest(item.affiliated_organizations) AS a FROM lda_pages)""")
    if len(receipt) != len(files):
        raise ValueError("Unaccounted civic file")

    def parts():
        for table, queries in sorted(groups.items()):
            sql = " UNION ALL ".join(queries)
            if table.startswith("fec_"):
                yield from _committee(con, table, sql, table == "fec_committee_history")
            elif table == "lobbying_filings":
                yield from _filings(con, queries)
            else:
                role = "affiliate" if table == "lobbying_affiliated_organizations" else table[9:-1]
                yield from _profiles(con, table, sql, role, groups.get("lobbying_filings"))

    for i, (slug, sql, report) in enumerate(parts()):
        if i == 0:
            report.update(files=receipt, locator_format="table#file:zero_based_row[,file:zero_based_row...]")
        yield slug, sql, report
