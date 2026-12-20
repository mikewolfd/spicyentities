"""Private nonprofit references for comment recovery. No identifiers are issued.

Read the business names from retained IRS history, where RecipientTable has
already been checked for person fields. The original grant also tells us
whether the recipient is a sponsor or the grantmaker itself. A submission
year dates the report only. Only a filer's own return dates its spelling.
"""

from spicyentities.grant_recipient_reconcile import _RECONCILE_MACROS
from spicyentities.nonprofit_review import _SPONSOR_SIGNAL


INPUTS = tuple(f"d_irs990_grants_{year}" for year in range(2019, 2027))


# Keep every actual tax period, including amendments. Do not bridge periods
# without a return or infer continuity from organization type alone.
_FORMS = """
CREATE TEMP MACRO tax_number(e) AS
    regexp_full_match(e,'[0-9]{9}') AND NOT is_placeholder_ein(e)
    AND NOT regexp_matches(e,'^[0-9]00000000$|^99999990[12]$');

-- Only drop an initial article and the interchangeable nonprofit endings.
-- In particular, Inc, LLC, LP, and a separately named chapter cannot collapse.
CREATE TEMP MACRO tax_key(s) AS
    regexp_replace(regexp_replace(bridge_key(s),'^the ',''),' (inc|incorporated)$','');

CREATE TEMP TABLE tax_form AS
SELECT source_id AS ein, value AS name, tax_key(value) AS k,
       observed_on AS start_on, observed_through AS end_on,
       source_sha256, locator, upper(nullif(trim(region),'')) AS region
FROM irs
WHERE kind='name' AND role='filer' AND source_system='ein' AND date_basis='tax_period'
  AND scope IN ('own_return','own_return_990','own_return_990EZ','own_return_990PF','own_return_990T')
  AND observed_on<=observed_through AND tax_number(source_id) AND nullif(trim(value),'') IS NOT NULL;

CREATE TEMP TABLE tax_bmf AS
SELECT r.ein, tax_key(r.organization_name) AS k, r.source_sha256, r.source_locator,
       upper(nullif(trim(r.state),'')) AS region, r.exempt_status IN ('01','02') AS active,
       coalesce(r.group_exemption_number,'0000')<>'0000' AS group_exemption
FROM tax_roster r
WHERE r.snapshot_date IS NOT NULL AND tax_number(r.ein);
"""

# Keep a reopenable example and a count for each *exact* spelling in each
# submission file. All rows stay in retained history. Never transfer a grant
# maker's number. The sponsor tests use purpose without exporting that text.
_REPORTS = """
CREATE TEMP TABLE tax_recipient AS
SELECT h.source_id AS ein, h.value AS name, tax_key(h.value) AS k, h.raw_time AS report_year,
       h.source_sha256, min(h.locator) AS locator, count(*) AS reports,
       min(upper(nullif(trim(h.region),''))) AS first_region,
       max(upper(nullif(trim(h.region),''))) AS last_region
FROM irs h ANTI JOIN tax_veto v ON v.file_sha256=h.source_sha256 AND v.record_id=h.record_id
WHERE h.kind='name' AND h.role='reported_recipient' AND h.source_system='ein'
  AND h.scope='third_party' AND h.date_basis='submission_year'
  AND h.field_path='RecipientBusinessName' AND tax_number(h.source_id)
  AND nullif(trim(h.value),'') IS NOT NULL
GROUP BY h.source_id,h.value,h.raw_time,h.source_sha256;
DROP TABLE tax_veto;

-- A second number for this name is a veto, even when it is absent from
-- the current roster. Avoid the same error when a name has multiple owners.
CREATE TEMP TABLE tax_conflict AS
SELECT k FROM (SELECT ein,k FROM tax_bmf UNION ALL SELECT ein,k FROM tax_form
               UNION ALL SELECT ein,k FROM tax_recipient
               UNION ALL SELECT own_ein,tax_key(name_key) FROM prior_review)
GROUP BY k HAVING min(ein)<>max(ein);

CREATE TEMP TABLE tax_labels AS
-- A retained duplicate label belongs to its verified current owner. A
-- merger, a defunct entity or an unredirected namesake still vetoes a match.
WITH redirects AS (
    SELECT r.superseded_id,r.current_id
    FROM entity_redirects r JOIN organizations prior
        ON r.superseded_id=prior.org_id AND prior.status='duplicate'
    JOIN organizations active ON r.current_id=active.org_id AND active.status='active'
    WHERE r.reason='duplicate' AND r.entity_kind='organization'
)
SELECT tax_key(l.label) AS k, min(coalesce(r.current_id,l.entity_id)) AS owner,
       max(coalesce(r.current_id,l.entity_id)) AS last_owner
FROM labels l LEFT JOIN redirects r ON r.superseded_id=l.entity_id
WHERE l.entity_kind='organization' GROUP BY 1;

CREATE TEMP TABLE tax_block AS
SELECT left_source_identifier AS ein FROM review_queue WHERE left_source_system='ein'
UNION SELECT right_source_identifier FROM review_queue WHERE right_source_system='ein'
UNION SELECT holder_identifier FROM claims WHERE holder_system='ein'
UNION SELECT c.source_identifier FROM claims c
LEFT JOIN identifiers i ON i.source_system='ein' AND c.source_identifier=i.source_identifier
    AND i.entity_kind='organization'
LEFT JOIN identifiers h ON c.holder_system=h.source_system AND c.holder_identifier=h.source_identifier
    AND h.entity_kind='organization'
WHERE c.source_system='ein' AND (i.org_id IS NULL OR
    (c.holder_system IS NOT NULL AND h.org_id IS DISTINCT FROM i.org_id))
UNION SELECT own_ein FROM prior_review WHERE review_decision NOT IN
    ('unchanged_roster_candidate','retain_roster_filer','reuse_reviewed_proposal',
     'one_registration_proposal','existing_organization') OR review_decision IS NULL;

-- Only an explicit declaration of the former name can connect it to the
-- roster owner. The earlier spelling must have its own dated return. Do
-- not borrow the date of the declaration as a name change date.
CREATE TEMP TABLE tax_former AS
WITH signals AS (
    SELECT ein,start_on,locator,source_sha256,
        regexp_split_to_array(k,' (fka|f k a|formerly known as) ') AS names
    FROM tax_form WHERE regexp_matches(k,' (fka|f k a|formerly known as) ')
)
SELECT s.ein,tax_key(s.names[2]) AS old_k, tax_key(s.names[1]) AS now_k,
       min(s.start_on) AS stated,
       first(s.locator ORDER BY s.start_on,s.source_sha256,s.locator) AS declaration,
       first(s.source_sha256 ORDER BY s.start_on,s.source_sha256,s.locator) AS declaration_sha
FROM signals s SEMI JOIN tax_form later
    ON later.ein=s.ein AND later.k=tax_key(s.names[1]) AND later.start_on>s.start_on
WHERE len(names)=2
GROUP BY ALL;

-- A reviewed registration can have the roster spelling as an alias,
-- including when the registered and mailing addresses differ. Require
-- the same incumbent identifier and an uncontested alias on that owner.
CREATE TEMP TABLE tax_identity AS
WITH reviewed AS (
    SELECT DISTINCT c.source_identifier AS ein, i.org_id, c.holder_system IS NOT NULL AS registration
    FROM (SELECT * FROM claims UNION ALL BY NAME SELECT NULL::VARCHAR AS claim_source WHERE false) c
    JOIN identifiers i ON i.source_system=coalesce(c.holder_system,'ein')
        AND i.source_identifier=coalesce(c.holder_identifier,c.source_identifier)
    WHERE c.source_system='ein' AND (c.holder_system='sam' OR c.holder_system IS NULL)
        AND (c.claim_source='comment-nonprofits@1' OR
             (c.claim_source='comment-organizations@1' AND c.holder_system IS NULL
              AND c.holder_identifier IS NULL))
)
SELECT r.ein,r.k,r.region,r.source_sha256,r.source_locator,i.valid_from,i.valid_through,
       CASE WHEN o.audience='publishable' AND o.status='active'
             -- Foreign roster rows have no US state. Only a reviewed own
             -- filer can use that path, with the exact roster key and owner.
             AND (((o.state=r.region OR (v.org_id IS NOT NULL AND o.state IS NULL AND r.region IS NULL))
                    AND tax_key(o.canonical_name)=r.k) OR v.registration)
             AND l.owner=o.org_id AND l.last_owner=o.org_id
            THEN o.org_id END AS org_id,
       CASE WHEN NOT coalesce(r.active,false) THEN 'inactive_roster'
            WHEN r.group_exemption THEN 'group_exemption'
            WHEN c.k IS NOT NULL THEN 'competing_numbers'
            WHEN b.ein IS NOT NULL OR p.k IS NOT NULL THEN 'prior_review'
            WHEN l.owner IS NOT NULL AND
                 (l.owner IS DISTINCT FROM i.org_id OR l.last_owner IS DISTINCT FROM i.org_id)
              THEN 'competing_owner'
            WHEN i.org_id IS NOT NULL AND (o.status IS DISTINCT FROM 'active' OR o.audience IS DISTINCT FROM 'publishable'
                 OR (NOT coalesce(v.registration,false) AND (o.state IS DISTINCT FROM r.region
                     OR tax_key(o.canonical_name) IS DISTINCT FROM r.k))
                 OR (v.org_id IS NOT NULL AND l.owner IS DISTINCT FROM i.org_id))
              THEN 'incompatible_owner'
       END AS reason
FROM tax_bmf r
LEFT JOIN tax_conflict c USING(k)
LEFT JOIN tax_block b USING(ein)
LEFT JOIN (SELECT DISTINCT tax_key(name_key) AS k FROM prior_review
           WHERE review_decision LIKE 'hold_%' OR review_decision IS NULL) p USING(k)
LEFT JOIN tax_labels l USING(k)
LEFT JOIN identifiers i ON i.source_system='ein' AND i.source_identifier=r.ein AND i.entity_kind='organization'
LEFT JOIN organizations o ON i.org_id=o.org_id
LEFT JOIN reviewed v ON v.ein=r.ein AND v.org_id=i.org_id;
DROP TABLE tax_bmf;

-- A name in a historical filer row is a source reference even when the
-- current roster has changed. Block all competing keys and held names.
CREATE TEMP TABLE tax_history AS
SELECT DISTINCT f.ein,f.k FROM tax_form f
ANTI JOIN tax_block b USING(ein)
ANTI JOIN tax_conflict c USING(k)
ANTI JOIN tax_labels l USING(k)
ANTI JOIN prior_review p ON tax_key(p.name_key)=f.k
WHERE NOT regexp_matches(f.k,' (fka|f k a|formerly known as|dba|d b a) ');

DROP TABLE tax_conflict;
DROP TABLE tax_labels;
DROP TABLE tax_block;
"""

# The ID is an existing owner's only, corroborated by the registered name,
# state, return name, identifier tenure and competing-label checks. Reports
# are only evidence of an organization being named on someone else's grant.
_OUTPUT = """
CREATE TEMP TABLE tax_evidence AS
WITH checked AS (
    SELECT f.*,i.source_locator AS roster,
       CASE WHEN i.ein IS NULL THEN 'no_roster'
            WHEN i.reason IS NOT NULL THEN i.reason
            WHEN f.region IS NOT NULL AND i.region IS DISTINCT FROM f.region THEN 'different_region'
            WHEN f.start_on<i.valid_from OR f.end_on>i.valid_through THEN 'outside_tenure'
            WHEN i.k<>f.k AND x.ein IS NULL THEN 'different_roster_name'
       END AS warning, i.org_id, h.ein IS NOT NULL AS historical, x.declaration, x.declaration_sha
    FROM tax_form f LEFT JOIN tax_identity i USING(ein)
    LEFT JOIN tax_history h ON h.ein=f.ein AND h.k=f.k
    LEFT JOIN tax_former x ON x.ein=f.ein AND x.old_k=f.k AND x.now_k=i.k
        -- A change of article or legal suffix may leave the key identical.
        -- Keep the filing locator after that exact key gains an owner.
        AND (h.ein IS NOT NULL OR f.k=i.k) AND f.end_on<x.stated
)
SELECT 'ein' AS system,ein AS source_id,name,'filer' AS role,start_on,end_on,
       CASE WHEN warning IS NULL THEN org_id END AS org_id,
       CASE WHEN warning IN ('different_roster_name','no_roster') AND historical THEN 'source'
            WHEN warning IS NOT NULL THEN 'review'
            WHEN org_id IS NOT NULL THEN 'catalog' ELSE 'corroborated' END AS tier,
       CASE WHEN declaration IS NULL THEN
            to_json(struct_pack(source_sha256:=source_sha256,record:=locator,
                                roster:=roster,reason:=warning))
       ELSE to_json(struct_pack(source_sha256:=source_sha256,record:=locator,
                                roster:=roster,reason:=warning,declaration:=declaration,
                                declaration_sha256:=declaration_sha)) END::VARCHAR AS locator
FROM checked;
DROP TABLE tax_form;
DROP TABLE tax_former;
DROP TABLE tax_history;

INSERT INTO tax_evidence
WITH checked AS (
    SELECT g.*,i.source_locator AS roster,
       CASE WHEN i.ein IS NULL THEN 'no_roster'
            WHEN i.k<>g.k THEN 'different_roster_name'
            WHEN i.reason IS NOT NULL THEN i.reason
            WHEN i.region<>g.first_region OR i.region<>g.last_region THEN 'different_region'
       END AS warning
    FROM tax_recipient g LEFT JOIN tax_identity i USING(ein)
)
SELECT 'ein',ein,name,'recipient',NULL,NULL,NULL,
       CASE WHEN warning IS NULL THEN 'source' ELSE 'review' END,
       to_json(struct_pack(source_sha256:=source_sha256,record:=locator,
                           submission_year:=report_year,reports:=reports,
                           roster:=roster,reason:=warning))::VARCHAR
FROM checked;
DROP TABLE tax_recipient;
DROP TABLE tax_identity;
"""


def build(con):
    """Build private tax references from a single pinned history generation."""
    grants = " UNION ALL ".join(
        f"SELECT file_sha256,submission_year,filing_id,source_xpath,entry_ordinal,ein,recipient_ein,"
        f"recipient_name,purpose FROM {table}" for table in INPUTS
    )
    con.execute(f"CREATE TEMP VIEW tax_raw AS {grants}")
    diff = con.execute("""
        WITH original AS (SELECT file_sha256 AS sha, submission_year::VARCHAR AS yr, count(*) AS n
                          FROM tax_raw GROUP BY ALL),
        history AS (SELECT source_sha256 AS sha,raw_time AS yr,count(*) AS n FROM irs
                    WHERE role='reported_recipient' AND scope='third_party' GROUP BY ALL)
        SELECT 1 FROM original FULL JOIN history USING(sha,yr,n)
        WHERE original.n IS NULL OR history.n IS NULL LIMIT 1""").fetchone()
    if diff:
        raise ValueError("Grant files disagree with retained IRS history")
    con.execute("""
        CREATE TEMP TABLE tax_veto AS SELECT file_sha256,
          filing_id||':'||source_xpath||':'||entry_ordinal AS record_id
        FROM tax_raw WHERE trim(ein)=trim(recipient_ein) OR
             regexp_matches(lower(coalesce(recipient_name,'')||' | '||coalesce(purpose,'')),?)
        """, [_SPONSOR_SIGNAL])
    vetoed = con.execute("SELECT count(*) FROM tax_veto").fetchone()[0]
    con.execute("DROP VIEW tax_raw")
    con.execute(_RECONCILE_MACROS)
    con.execute(_FORMS)
    con.execute(_REPORTS)
    roster, = con.execute("""
        SELECT CASE WHEN count(DISTINCT source_sha256)=1 AND count(*)=count(DISTINCT ein)
              AND count(*)=count(source_sha256) AND count(*)=count(k) AND count(*)=count(source_locator)
               THEN min(source_sha256) END FROM tax_identity
        """).fetchone()
    if not roster:
        raise ValueError("Missing, mixed or ambiguous nonprofit roster")
    con.execute(_OUTPUT)
    counts = con.execute("SELECT role,tier,count(*) FROM tax_evidence GROUP BY ALL ORDER BY ALL").fetchall()
    return {
        "roster_sha256": roster, "grant_vetoes": vetoed,
        **{f"{role}_{tier}": count for role, tier, count in counts},
    }
