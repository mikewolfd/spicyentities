"""Private, annual lobbying references. A profile key never identifies a commenter.

Keep a dated example of each literal filing spelling for every role, key
and year. Profiles can corroborate what the filing called a party but
cannot backdate the current name. A hearing spelling is further evidence
of institutional use, never proof that the directory owns the LDA key.
"""

from spicyentities.history.civic import _organization

INPUTS = (
    "spicygov_lobbying_filings", "spicyregs_lobbying_filings",
    "d_lobbying_clients", "d_lobbying_registrants",
    "d_lobbying_affiliated_organizations", "d_lobbying_foreign_entities",
    "g_organizations", "g_witness_organizations",
)


# An export can show an updated name on an old filing. Neither copy
# wins that dispute. Keep the two roles separate even in a self-filing.
_REPORTS = """
CREATE TEMP VIEW lobby_gov AS
SELECT filing_uuid, client_name, client_id, registrant_name, registrant_id,
       (dt_posted AT TIME ZONE 'UTC')::DATE posted, filing_year, file_row_number AS pos
FROM spicygov_lobbying_filings;

CREATE TEMP VIEW lobby_regs AS
SELECT filing_uuid, client_name, client_id, registrant_name, registrant_id,
       (try_cast(dt_posted AS TIMESTAMPTZ) AT TIME ZONE 'UTC')::DATE posted,
       try_cast(filing_year AS INTEGER) AS filing_year, file_row_number AS pos
FROM spicyregs_lobbying_filings;

CREATE TEMP TABLE lobby_compare AS
SELECT filing_uuid,
       g.posted IS DISTINCT FROM r.posted OR g.filing_year IS DISTINCT FROM r.filing_year AS day_diff,
       g.client_id IS DISTINCT FROM r.client_id
           OR bridge_key(g.client_name) IS DISTINCT FROM bridge_key(r.client_name) AS client_diff,
       g.registrant_id IS DISTINCT FROM r.registrant_id
           OR bridge_key(g.registrant_name) IS DISTINCT FROM bridge_key(r.registrant_name) AS registrant_diff
FROM lobby_gov g JOIN lobby_regs r USING (filing_uuid);

CREATE TEMP TABLE lobby_reports AS
SELECT g.*, false AS peer,
       coalesce(c.day_diff OR c.client_diff, false) AS client_dispute,
       coalesce(c.day_diff OR c.registrant_diff, false) AS registrant_dispute
FROM lobby_gov g LEFT JOIN lobby_compare c USING (filing_uuid)
UNION ALL
SELECT r.* REPLACE (
           CASE WHEN c.filing_uuid IS NULL OR c.day_diff OR c.client_diff
                THEN r.client_name END AS client_name,
           CASE WHEN c.filing_uuid IS NULL OR c.day_diff OR c.registrant_diff
                THEN r.registrant_name END AS registrant_name
       ), true, c.filing_uuid IS NOT NULL, c.filing_uuid IS NOT NULL
FROM lobby_regs r LEFT JOIN lobby_compare c USING (filing_uuid)
WHERE c.filing_uuid IS NULL OR c.day_diff OR c.client_diff OR c.registrant_diff;
"""


# Corroboration is spelling-specific. A current profile must reopen the
# very same role and value on its capturing filing. Do not project its
# name onto every filing with that number.
def _profiles(role):
    return f"""
        SELECT 'lda_{role}' AS system, p.{role}_id AS source_id,
               bridge_key(p.name) AS k, p.captured_filing_uuid AS profile_record
        FROM d_lobbying_{role}s p JOIN spicygov_lobbying_filings g
          ON p.captured_filing_uuid=g.filing_uuid AND p.{role}_id=g.{role}_id
          AND p.name=g.{role}_name AND p.source_sha256=g.source_sha256
        WHERE regexp_full_match(p.source_sha256,'(sha256:)?[0-9a-f]{{64}}')
        QUALIFY count(*) OVER (PARTITION BY p.{role}_id)=1
    """


_HEARINGS = """
CREATE TEMP TABLE lobby_hearings AS
WITH observed AS (
    SELECT bridge_key(o.display_name) AS k,o.org_id,o.has_conflict
    FROM g_organizations o
    UNION ALL
    SELECT bridge_key(w.raw_text),w.org_id,o.has_conflict
    FROM g_witness_organizations w LEFT JOIN g_organizations o USING(org_id)
    WHERE w.field='organization'
)
SELECT k,min(org_id) AS hearing_key
FROM observed GROUP BY k
HAVING count(DISTINCT org_id)=1 AND bool_and(has_conflict IS FALSE AND nullif(trim(org_id),'') IS NOT NULL);
"""


def _annual(role):
    # The tuple chooses a deterministic reopening point. Exports that
    # disagree about the other role do not duplicate this role's record.
    return f"""
        INSERT INTO lobby_points
        WITH grouped AS (
            SELECT {role}_id AS source_id, {role}_name AS name,
                   min(struct_pack(undisputed := NOT {role}_dispute,posted,filing_uuid,peer,pos)) AS sample,
                   bool_or({role}_dispute) AS disputed
            FROM lobby_reports
            WHERE regexp_full_match({role}_id,'[1-9][0-9]*')
              AND try_cast(filing_uuid AS UUID) IS NOT NULL
              AND posted IS NOT NULL AND year(posted)>=filing_year
              AND nullif(trim({role}_name),'') IS NOT NULL
            GROUP BY {role}_id, {role}_name, year(posted)
        )
        SELECT 'lda_{role}',source_id,name,bridge_key(name),'{role}',sample.posted,
               IF(sample.peer,'spicyregs_lobbying_filings','spicygov_lobbying_filings'),
               sample.filing_uuid,sample.pos,disputed
        FROM grouped
    """


def _mentions(dataset, index, role):
    # A mention key addresses a single row, never the parent filing's
    # registrant or client, nor another mention with a similar label.
    system = "lda_affiliate_mention" if role == "affiliate" else "lda_foreign_mention"
    return f"""
        INSERT INTO lobby_points
        SELECT '{system}',a.filing_uuid||'/'||a.{index},a.name,bridge_key(a.name),
               '{role}',f.posted,'{dataset}',a.filing_uuid||'/'||a.{index},a.file_row_number,
               f.client_dispute OR f.registrant_dispute
        FROM {dataset} a
        JOIN spicygov_lobbying_filings g ON a.filing_uuid=g.filing_uuid AND a.source_sha256=g.source_sha256
        JOIN lobby_reports f ON f.filing_uuid=g.filing_uuid AND NOT f.peer
        WHERE a.{index}>=0 AND try_cast(a.filing_uuid AS UUID) IS NOT NULL
          AND regexp_full_match(a.source_sha256,'(sha256:)?[0-9a-f]{{64}}')
          AND year(f.posted)>=f.filing_year AND nullif(trim(a.name),'') IS NOT NULL
    """


# Never broaden the general civic parser. For a held spelling require
# external institutional usage, or an explicit institutional phrase in
# the same profile and filing. No splitting, legal-suffix removal, or
# copying of individuals, address fields, lobbying amounts or contacts.
_CLASSIFY = r"""
CREATE TEMP TABLE lobby_terms AS
WITH forms AS (
    SELECT DISTINCT name,k FROM lobby_points WHERE length(k)>=12 AND length(string_split(k,' '))>=3
), checked AS (
    SELECT name,k,({organization}) AS strict,
       regexp_matches(k,'\b(association|alliance|coalition|council|society|foundation|hospital|chamber|university|institute|federation|academy|union|college|commission|conference|fellowship|consortium|partnership|league|leagues|bureau|manufacturers|industries)\b') AS institutional,
       regexp_matches(k,'\b(group|network|center|centre|trust|industry|project|fund|corporation|committee)\b') AS collective
    FROM forms
    WHERE NOT regexp_matches(name,'[@/;:()<>|]|\s[–—-]\s|,\s*\p{L}+\s+\S|[\r\n]')
      AND NOT regexp_matches(k,
        '\b(f k a|fka|formerly|previously|formally known|aka|a k a|dba|d b a|doing business as|subsidiary|' ||
        'care of|attention|attn|individual|self employed|employed by|employee of|member of|on behalf|' ||
        'in behalf|agent for|obo|o b o|representing|representative|trustee for|president|director|consultant|' ||
        'lobbyist|attorney|professor|prof|dr|mr|ms|mrs|jr|sr|esq|esquire|sole proprietor|cpa|ph d|m d|j d|' ||
        'http|https|www|suite|apt|p o box)\b|\b[0-9]+ .*(avenue|ave|street|st|road|rd|boulevard|blvd|floor)\b')
      AND NOT regexp_matches(k,'\b(inc|llc|llp|corp|ltd|incorporated|pllc|l l c|l l p|corporation) ')
      AND NOT regexp_matches(k,'\b(association|coalition|society|alliance|council|foundation|group|university|hospital|institute) and .+ (association|coalition|society|alliance|council|foundation|group|university|hospital|institute|corporation|inc|llc)$')
)
SELECT * FROM checked WHERE strict OR institutional OR collective;

CREATE TEMP TABLE lobby_competition AS
SELECT system,k,year(posted) AS yr
FROM lobby_points WHERE system IN ('lda_client','lda_registrant')
GROUP BY ALL HAVING min(source_id)<>max(source_id);

CREATE TEMP TABLE lobby_evidence AS
WITH checked AS (
    SELECT r.*,p.profile_record,h.hearing_key,
        CASE WHEN r.disputed THEN 'conflicting_filing'
             WHEN c.k IS NOT NULL THEN 'competing_profile'
             WHEN regexp_matches(r.k,'^(city|village|town|county) of | (bank|bank and trust|school|school district|fire district|fire protection district|reservation)$')
                  THEN 'local_name'
             WHEN r.role='foreign_party' AND h.hearing_key IS NULL THEN 'unclassified_foreign_party'
        END AS warning
    FROM lobby_points r JOIN lobby_terms t USING(name,k)
    LEFT JOIN lobby_profiles p USING(system,source_id,k)
    LEFT JOIN lobby_hearings h USING(k)
    LEFT JOIN lobby_competition c ON c.system=r.system AND c.k=r.k AND c.yr=year(r.posted)
    WHERE t.strict OR (t.institutional AND (p.profile_record IS NOT NULL OR h.hearing_key IS NOT NULL))
          OR (t.collective AND h.hearing_key IS NOT NULL AND p.profile_record IS NOT NULL)
)
SELECT system,source_id,name,role,posted AS start_on,posted AS end_on,NULL::VARCHAR AS org_id,
       CASE WHEN warning IS NOT NULL THEN 'review'
            WHEN hearing_key IS NOT NULL AND profile_record IS NOT NULL THEN 'corroborated'
            ELSE 'source' END AS tier,
       to_json({'source_sha256':sha,'record':record,'dataset':dataset,'row':pos,
                'profile_capture':profile_record,'hearing_spelling':hearing_key,'warning':warning})::VARCHAR AS locator
FROM checked JOIN lobby_hashes USING(dataset);
"""


def build(con) -> dict:
    """Index all available filings by role and posting year, preserving gaps."""
    stats = {}
    con.execute("CREATE TEMP TABLE lobby_hashes(dataset VARCHAR,sha VARCHAR)")
    for dataset in INPUTS:
        count, sha, valid = con.execute(f"""
            SELECT count(*),min(file_sha256),min(file_sha256)=max(file_sha256)
                AND count(file_sha256)=count(*) AND regexp_full_match(min(file_sha256),'[0-9a-f]{{64}}')
            FROM {dataset}
        """).fetchone()
        if count and not valid:
            raise ValueError(f"Inconsistent source digest for {dataset}")
        stats[dataset] = count
        con.execute("INSERT INTO lobby_hashes VALUES (?,?)", [dataset, sha])
    for dataset in ("spicygov_lobbying_filings", "spicyregs_lobbying_filings"):
        if con.execute(f"SELECT count(DISTINCT filing_uuid) FROM {dataset}").fetchone()[0] != stats[dataset]:
            raise ValueError(f"Ambiguous filing key in {dataset}")
    for dataset, index in (("d_lobbying_affiliated_organizations", "affiliated_organization_index"),
                           ("d_lobbying_foreign_entities", "foreign_entity_index")):
        if con.execute(f"SELECT count(DISTINCT (filing_uuid,{index})) FROM {dataset}").fetchone()[0] != stats[dataset]:
            raise ValueError(f"Ambiguous mention key in {dataset}")
    con.execute(_REPORTS)
    stats["shared_reports"], stats["client_differences"], stats["registrant_differences"] = con.execute(
        "SELECT count(*),countif(client_diff),countif(registrant_diff) FROM lobby_compare"
    ).fetchone()
    stats["held_date_rows"] = con.execute(
        "SELECT count(*) FROM lobby_reports WHERE (year(posted)>=filing_year) IS NOT TRUE"
    ).fetchone()[0]
    con.execute("CREATE TEMP TABLE lobby_points(system VARCHAR,source_id VARCHAR,name VARCHAR,k VARCHAR,"
                "role VARCHAR,posted DATE,dataset VARCHAR,record VARCHAR,pos BIGINT,disputed BOOLEAN)")
    roles = ("client", "registrant")
    for role in roles:
        con.execute(_annual(role))
    con.execute(_mentions("d_lobbying_affiliated_organizations", "affiliated_organization_index", "affiliate"))
    con.execute(_mentions("d_lobbying_foreign_entities", "foreign_entity_index", "foreign_party"))
    con.execute("CREATE TEMP TABLE lobby_profiles AS " + " UNION ALL ".join(map(_profiles, roles)))
    con.execute(_HEARINGS)
    con.execute(_CLASSIFY.replace("{organization}", _organization("name")))
    stats["annual_points"] = con.execute("SELECT count(*) FROM lobby_points").fetchone()[0]
    stats["tiers"] = dict(con.execute("SELECT tier,count(*) FROM lobby_evidence GROUP BY tier").fetchall())
    for table in ("competition", "terms", "hearings", "profiles", "points", "reports", "compare", "hashes"):
        con.execute("DROP TABLE lobby_" + table)
    for view in ("gov", "regs"):
        con.execute("DROP VIEW lobby_" + view)
    return stats
