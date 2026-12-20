"""Private Congressional Tech directory and dated appearance evidence.

An affiliation is an observation, never a claim of authorship. A directory
group, automatic match or redirect cannot establish a SpicyEntities ID.
"""

INPUTS = (
    "g_organizations", "g_organization_ids", "g_witness_organizations",
    "g_witnesses", "g_meetings", "g_detail", "g_ct_appearances",
)

# Only explicit source identifiers may resolve an organization. In particular
# the hash of a bag of words is not an identifier in the entity catalog.
_OWNERS = """
CREATE TEMP TABLE ct_owners AS
WITH external AS (
    SELECT org_id AS ct_id, scheme, value, scheme||':'||value AS anchor,
           CASE scheme WHEN 'wikidata' THEN 'wikidata_org'
                       WHEN 'fr_agency' THEN 'federal_register_agency'
                       WHEN 'refspec_target' THEN CASE
                         WHEN starts_with(value, 'urn:ref:opm-ehri-agency-subelement:') THEN 'opm_subelement'
                         WHEN starts_with(value, 'urn:ref:federal-hierarchy-org:') THEN 'federal_hierarchy_org'
                       END END AS sys,
           CASE WHEN scheme='refspec_target' THEN regexp_extract(value,'[^:]+$') ELSE value END AS id,
           count(*) OVER (PARTITION BY scheme,value) AS owners
    FROM g_organization_ids WHERE scheme IN ('wikidata','fr_agency','refspec_target')
), disputes AS (
    SELECT left_source_system AS sys,left_source_identifier AS id FROM review_queue
    UNION SELECT right_source_system,right_source_identifier FROM review_queue
), keyed AS (
    SELECT k.ct_id, min(k.value) FILTER (k.scheme='wikidata') AS qid,
           min(k.value) FILTER (k.scheme='fr_agency') AS agency,
           min(k.value) FILTER (k.scheme='refspec_target') AS ref_target,
           bool_or(k.owners<>1 OR d.id IS NOT NULL) OR count(DISTINCT i.org_id)>1 AS conflicted,
           min(i.org_id) FILTER (k.anchor=c.anchor) AS owner,
           min(i.valid_from) FILTER (k.anchor=c.anchor) AS valid_from,
           min(i.valid_through) FILTER (k.anchor=c.anchor) AS valid_through
    FROM external k JOIN g_organizations c ON c.org_id=k.ct_id
    LEFT JOIN identifiers i ON i.source_system=k.sys AND i.source_identifier=k.id
                            AND i.entity_kind='organization'
    LEFT JOIN disputes d ON k.sys=d.sys AND k.id=d.id
    GROUP BY k.ct_id
)
SELECT c.org_id AS ct_id, c.display_name, c.anchor, c.file_sha256, c.file_row_number,
       bridge_key(c.display_name) AS displayed, c.kind, k.qid, k.agency, k.ref_target,
       c.has_conflict IS NOT FALSE OR coalesce(k.conflicted,false) AS contested,
       k.owner, k.valid_from, k.valid_through,
       o.audience='publishable' AND o.status='active'
          AND bridge_key(o.canonical_name)=bridge_key(c.display_name) AS direct_owner,
       o.org_kind='federal_agency' AND c.anchor='fr_agency:'||k.agency AS federal
FROM g_organizations c LEFT JOIN keyed k ON k.ct_id=c.org_id
LEFT JOIN organizations o ON o.org_id=k.owner
"""

# One date per observation, never a span between hearings. Published hearing
# packages can predate the meeting register. Require both package and witness
# to agree and leave conflicting dates out of the usable evidence.
_OBSERVATIONS = """
CREATE TEMP TABLE ct_observations AS
WITH records AS (
    -- The directory and DDK witnesses both include reviewed edits. Reopen
    -- the retained source field before accepting any affiliation. Multiple
    -- parses of one page can disagree even when the record digest agrees.
    SELECT source,record_sha,entry.source_locator, min(package_id) AS package,
           min(entry.organization) AS org, min(entry.on_behalf_of) AS behalf,
           count(DISTINCT (entry.organization,entry.on_behalf_of))>1 AS divergent,
           min(file_row_number) AS original_row, any_value(held_dates) AS dates
    FROM (SELECT source,record_sha,package_id,file_row_number,held_dates,unnest(appearances) AS entry
          FROM g_ct_appearances)
    GROUP BY source,record_sha,entry.source_locator
), published AS (
    SELECT package_id,witness_key,min(document_date) AS observed,
           min(document_date)<>max(document_date) AS disagreement
    FROM (SELECT package_id, unnest(witness_keys) AS witness_key, document_date
          FROM g_detail WHERE document_date_status='accepted'
            AND document_date_source IN ('content','meeting')
            AND NOT hidden AND removed_on IS NULL AND document_date IS NOT NULL)
    GROUP BY package_id,witness_key
)
SELECT a.org_id AS ct_id, a.raw_text, bridge_key(a.raw_text) AS spelling,
       a.field, a.method, a.evidence, a.file_row_number, a.file_sha256, a.witness_key,
       w.event_id,w.package_id,lower(hex(w.record_sha)) AS witness_digest,
       r.original_row, w.source_locator,
       CASE WHEN NOT coalesce(p.disagreement,false)
                  AND (m.meeting_date IS NULL OR p.observed IS NULL OR m.meeting_date=p.observed)
            AND (m.meeting_date IS NOT NULL OR coalesce(len(r.dates),0)<=1)
            THEN coalesce(m.meeting_date,p.observed,try_cast(r.dates[1] AS DATE)) END AS observed,
       CASE WHEN m.meeting_date IS NOT NULL THEN 'meeting' WHEN p.observed IS NOT NULL THEN 'package'
            WHEN len(r.dates)=1 THEN 'reported_hearing' END AS basis,
       CASE WHEN w.superseded_by IS NOT NULL THEN 'superseded'
            WHEN w.retirement_status IS NOT NULL OR w.listing_status IS DISTINCT FROM 'listed' THEN 'withdrawn'
            WHEN m.not_held OR w.testified IS FALSE THEN 'not_held_or_absent'
            WHEN p.disagreement OR m.meeting_date<>p.observed OR
              (len(r.dates)>0 AND NOT list_contains(r.dates,coalesce(m.meeting_date,p.observed)::VARCHAR))
              THEN 'conflicting_dates'
            WHEN r.divergent OR a.raw_text IS DISTINCT FROM
              CASE a.field WHEN 'organization' THEN r.org ELSE r.behalf END THEN 'changed_source_field'
       END AS warning,
       a.raw_text IS NOT DISTINCT FROM
         CASE a.field WHEN 'organization' THEN w.organization WHEN 'on_behalf_of' THEN w.on_behalf_of END
         AND w.witness_key IS NOT NULL AND a.witness_key IS NOT NULL AND w.record_sha IS NOT NULL
         AND r.original_row IS NOT NULL AND w.package_id IS NOT DISTINCT FROM r.package
         AND nullif(trim(a.raw_text),'') IS NOT NULL AS intact,
       bridge_key(w.name)=bridge_key(a.raw_text) AS named_person
FROM g_witness_organizations a LEFT JOIN g_witnesses w USING(witness_key)
LEFT JOIN g_meetings m USING(event_id) LEFT JOIN published p USING(package_id,witness_key)
LEFT JOIN records r ON w.record_sha=r.record_sha AND w.source=r.source AND w.source_locator=r.source_locator
"""

# Only explicitly national, whole names can provide an additional federal
# spelling. Preserve all words in "Department of [the] X" vs "X Department".
# A unit named before or after its agency is a different, unresolved phrase.
_NAMES = r"""
CREATE TEMP TABLE ct_names AS
WITH spellings AS (
    SELECT ct_id, displayed AS spelling, false AS named_person FROM ct_owners
    UNION ALL SELECT ct_id, spelling, named_person FROM ct_observations
), groups AS (
    SELECT spelling,count(DISTINCT ct_id)>1 AS namesake,
           bool_or(coalesce(named_person,false)) AS named_person
    FROM spellings GROUP BY spelling
), registered AS (
    SELECT DISTINCT bridge_key(label) AS spelling, entity_id
    FROM labels WHERE entity_kind='organization'
)
SELECT g.*,min(entity_id) AS first_owner,max(entity_id) AS last_owner
FROM groups g LEFT JOIN registered r USING(spelling) GROUP BY ALL
"""

_EVIDENCE = r"""
CREATE TEMP TABLE congress_evidence AS
WITH entries AS (
    SELECT ct_id, display_name AS name, displayed AS spelling, 'directory' AS role,
           NULL::DATE AS observed, file_sha256, file_row_number, NULL AS warning, NULL AS method,
           NULL AS witness_key, NULL AS witness_digest, NULL AS event_id, NULL AS package_id,
           NULL AS basis, NULL AS evidence, NULL AS original_row, NULL AS source_locator
    FROM ct_owners
    UNION ALL
    SELECT ct_id, raw_text, spelling, 'witness_'||field, observed, file_sha256, file_row_number,
           warning, method, witness_key, witness_digest, event_id, package_id, basis, evidence, original_row, source_locator
    FROM ct_observations
), compared AS (
    SELECT a.*, c.anchor,c.qid,c.agency,c.ref_target,c.owner,c.valid_from,c.valid_through,
           c.direct_owner, a.spelling=c.displayed AS same_name,
           (n.first_owner<>c.owner OR n.last_owner<>c.owner) AS other_owner,
           c.federal AND a.method='registry' AND a.evidence='refspec:fr:'||c.agency
            AND regexp_matches(a.spelling,'^(u s|us|united states) ')
            AND regexp_replace(a.spelling,'^(u s|us|united states) ','')
               IN (c.displayed, CASE WHEN ends_with(c.displayed,' department') THEN
                   'department of '||regexp_replace(c.displayed,' department$','') END,
                   CASE WHEN ends_with(c.displayed,' department') THEN
                   'department of the '||regexp_replace(c.displayed,' department$','') END) AS federal_alias,
           coalesce(a.warning, CASE WHEN c.contested THEN 'contested_key'
                     WHEN n.namesake THEN 'namesake'
                     WHEN c.kind='citizen' OR a.spelling=''
                       OR regexp_matches(a.name,'(?i)^(former|retired|employee|president|secretary|senior advisor|director|testifying|representing|on behalf of) |;\s*\S| (on behalf of|representing) ')
                       THEN 'non_institutional'
                     WHEN c.owner IS NOT NULL AND NOT c.direct_owner THEN 'owner_or_scope' END) AS blocked
    FROM entries a JOIN ct_owners c USING(ct_id) JOIN ct_names n USING(spelling)
    WHERE NOT n.named_person AND NOT regexp_matches(a.name,
         '(?i)@|https?://|www[.]|[0-9]{3}[-. ][0-9]{3}[-. ][0-9]{4}|\b(private citizen|private individual|personal capacity)\b')
), qualified AS (
    SELECT *, CASE WHEN blocked IS NOT NULL THEN 'review'
                   WHEN NOT same_name AND federal_alias IS NOT TRUE THEN 'source'
                   WHEN other_owner THEN 'review'
                   WHEN direct_owner AND (valid_from IS NULL OR observed>=valid_from)
                        AND (valid_through IS NULL OR observed<=valid_through) THEN 'catalog'
                   ELSE 'source' END AS tier,
           NOT same_name AND federal_alias IS NOT TRUE AS witness_only
    FROM compared
), retained AS (
    SELECT * FROM qualified
    UNION ALL
    SELECT * REPLACE('registry_alias' AS role) FROM qualified
    WHERE tier='catalog' AND federal_alias AND NOT same_name AND valid_from IS NULL AND valid_through IS NULL
    QUALIFY row_number() OVER (PARTITION BY ct_id,spelling ORDER BY file_row_number)=1
)
-- An unmatched raw wording identifies just the cited witness field. Never
-- forward the directory group's identifiers to a different named unit.
SELECT CASE WHEN witness_only THEN 'ct_witness_org' ELSE 'ct_org' END AS system,
       CASE WHEN witness_only THEN witness_key||':'||role ELSE ct_id END AS source_id, name, role,
       CASE WHEN role<>'registry_alias' THEN observed END AS start_on,
       CASE WHEN role<>'registry_alias' THEN observed END AS end_on,
       CASE WHEN tier='catalog' THEN owner END AS org_id, tier,
       json_object('source_sha256',file_sha256, 'record',
          CASE WHEN role='directory' THEN 'g_organizations:' ELSE 'g_witness_organizations:' END||file_row_number,
          'anchor',CASE WHEN NOT witness_only THEN anchor END,
          'qid',CASE WHEN NOT witness_only THEN qid END,
          'fr_agency',CASE WHEN NOT witness_only THEN agency END,
          'refspec_target',CASE WHEN NOT witness_only THEN ref_target END,
          'method',method,'witness_key',witness_key,'record_sha',witness_digest,'event_id',event_id,
          'original_row',original_row,'source_locator',source_locator,
          'package_id',package_id,'date_basis',CASE WHEN observed IS NOT NULL THEN basis END,'observed_on',observed,
          'reason',coalesce(blocked,CASE WHEN witness_only THEN 'raw_field'
                                         WHEN other_owner THEN 'competing_owner' END))::VARCHAR AS locator
FROM retained
"""


def build(con) -> dict:
    """Read verified private inputs. Refuse a broken join instead of losing witnesses."""
    con.execute(_OWNERS)
    con.execute(_OBSERVATIONS)
    directory, appearances, bad = con.execute("""
        SELECT (SELECT count(*) FROM g_organizations),
               (SELECT count(*) FROM g_witness_organizations),
               (SELECT count(*)-count(DISTINCT ct_id) FROM ct_owners) +
               (SELECT count(*) FROM ct_owners WHERE trim(ct_id)='' OR nullif(trim(display_name),'') IS NULL) +
               (SELECT count(*) FROM g_organization_ids k ANTI JOIN g_organizations g USING(org_id)) +
               (SELECT count(*) FROM ct_observations a LEFT JOIN ct_owners c USING(ct_id)
                WHERE c.ct_id IS NULL OR a.intact IS NOT TRUE OR trim(a.witness_key)='') +
               (SELECT count(*)-count(DISTINCT (witness_key,field)) FROM ct_observations) +
               abs((SELECT count(*) FROM ct_observations)-(SELECT count(*) FROM g_witness_organizations))
    """).fetchone()
    if bad or not directory or not appearances:
        raise ValueError("Inconsistent Congressional Tech directory or witness record")
    con.execute(_NAMES)
    con.execute(_EVIDENCE)
    n, dated, owners, aliases, held, qids = con.execute("""
        SELECT count(*),count(start_on),count(DISTINCT org_id),countif(role='registry_alias'),
               countif(tier='review'),count(DISTINCT locator->>'qid') FROM congress_evidence
    """).fetchone()
    for table in ("ct_names", "ct_observations", "ct_owners"):
        con.execute("DROP TABLE " + table)
    return dict(directory=directory, appearances=appearances, dated=dated, owners=owners,
                qids=qids, aliases=aliases, held=held, withheld=directory+appearances+aliases-n)
