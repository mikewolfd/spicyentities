"""Find possible existing owners before another nonprofit is issued an ID.

This private comparison covers every roster-backed filer, including filers
without a comment. No result from a fuzzy name or a shared office is an ID.
Keep the original spelling, filing period and registration locator for review.
"""

from pathlib import Path

from spicyentities.guards import FEC_FILER_KINDS
from spicyentities.history import runner
from spicyentities.names import registered_sql


# Relax spelling only when finding candidates. Do not change the global name
# key, legal form, issuer checks or the tax-number conflict rules.
_FIND = rf"""
CREATE TEMP MACRO registered_name(s) AS __REGISTERED_KEY__;
CREATE TEMP MACRO filer_key(s) AS
    replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(
        legal_core(regexp_replace(s,' (the|nfp)$','')),
        '\b(assoc|assn|ass n)\b','association','g'),
        '\bctr\b','center','g'),'\b(coop|co op)\b','cooperative','g'),
        '\b(incorporated|inc|corporation|corp|the|of|and)\b','', 'g'),' ','');
CREATE TEMP MACRO local_zip(s) AS
    CASE WHEN regexp_matches(s,'^[0-9]{{5}}') AND left(s,5)<>'00000' THEN left(s,5) END;

CREATE TEMP TABLE filer_scope AS
WITH filings AS (
    SELECT source_id AS ein, min(org_id) AS owner,
           first(locator ORDER BY end_on DESC, start_on DESC, locator) AS proof
    FROM tax_evidence WHERE system='ein' AND role='filer' AND tier IN ('catalog','corroborated')
    GROUP BY source_id
)
SELECT r.ein, r.organization_name, r.city, r.state, local_zip(r.zip_code) AS zip,
       r.source_locator AS roster, f.proof, f.owner, d.decision
FROM filings f JOIN tax_roster r USING(ein) LEFT JOIN nonprofit_decisions d USING(ein);

-- An old spelling can locate a registration. It does not establish a legal
-- change date or authorize transferring the registration to another owner.
CREATE TEMP TABLE filer_spellings AS
WITH names AS (
    SELECT ein,organization_name AS spelling, false AS alternate,
           NULL::DATE AS start_on,NULL::DATE AS end_on,proof AS filing FROM filer_scope
    UNION ALL
    SELECT e.source_id,e.name,true,e.start_on,e.end_on,e.locator
    FROM tax_evidence e JOIN filer_scope f ON f.ein=e.source_id
    WHERE e.system='ein' AND e.role='filer' AND e.start_on<=e.end_on
      AND bridge_key(e.name)<>bridge_key(f.organization_name)
    QUALIFY row_number() OVER (PARTITION BY e.source_id,e.name
                               ORDER BY e.end_on DESC,e.start_on DESC,e.locator)=1
)
SELECT *,registered_name(bridge_key(strip_accents(spelling))) AS k,filer_key(k) AS compact
FROM names;

-- Exclude the labels the nonprofit landing itself supplied. Otherwise
-- every new ID would appear to have been present in a prior registry.
CREATE TEMP TABLE incumbent_names AS
SELECT DISTINCT l.entity_id AS candidate,l.label,o.org_kind,o.state AS registered_state,
       o.status,o.audience,registered_name(bridge_key(strip_accents(l.label))) AS k,filer_key(k) AS compact
FROM labels l JOIN organizations o ON o.org_id=l.entity_id
ANTI JOIN filer_scope f ON f.owner=l.entity_id AND bridge_key(f.organization_name)=bridge_key(l.label)
WHERE l.entity_kind='organization' AND o.status<>'duplicate' AND l.label_kind IN ('canonical','former','alias');

CREATE TEMP TABLE registered_places AS
SELECT DISTINCT i.org_id AS candidate,i.source_identifier AS uei,upper(trim(a.city)) AS city,
       upper(trim(a.region)) AS state,local_zip(a.postal_code) AS zip,
       a.role,a.locator,a.source_sha256
FROM identifiers i JOIN sam a ON a.source_system='sam' AND i.source_identifier=a.source_id
WHERE i.source_system='sam' AND i.is_primary
  AND ((a.kind='address' AND a.role='mailing') OR (a.kind='name' AND a.role='legal'))
  AND a.source IN ('sam:registration-snapshot','sam:entityData');

CREATE TEMP TABLE filer_candidates AS
WITH possible AS (
    SELECT s.ein,s.spelling,s.alternate,s.start_on,s.end_on,s.filing,n.candidate,n.label,
           CASE WHEN s.k=n.k THEN 'registered_spelling' ELSE 'spacing_or_abbreviation' END AS pattern
    FROM filer_spellings s JOIN incumbent_names n ON s.compact=n.compact
    WHERE length(s.compact)>=10 OR s.k=n.k
    UNION ALL
    -- Block by ZIP and the first letters before testing truncations and typos.
    -- Keep these suggestions distinct from matches on the complete spelling.
    SELECT s.ein,s.spelling,s.alternate,s.start_on,s.end_on,s.filing,n.candidate,n.label,
           CASE WHEN starts_with(s.compact,n.compact) OR starts_with(n.compact,s.compact)
                THEN 'shorter_registration' ELSE 'similar_local_name' END AS pattern
    FROM filer_scope f JOIN filer_spellings s USING(ein)
    JOIN registered_places p ON p.state=f.state AND p.zip=f.zip
    JOIN incumbent_names n ON n.candidate=p.candidate AND left(s.compact,5)=left(n.compact,5)
    WHERE s.compact<>n.compact AND least(length(s.compact),length(n.compact))>=12
      AND (starts_with(s.compact,n.compact) OR starts_with(n.compact,s.compact)
           OR jaro_winkler_similarity(s.compact,n.compact)>=0.95
           -- A long shared core can survive a state abbreviation in the
           -- middle or a change of the registration ending. Review only.
           OR (least(length(s.compact),length(n.compact))>=24
               AND (right(s.compact,12)=right(n.compact,12) OR left(s.compact,18)=left(n.compact,18))
               AND jaro_winkler_similarity(s.compact,n.compact)>=0.88))
), matches AS (
    SELECT s.*,n.org_kind,n.status,n.audience,p.uei,p.role,p.city,p.state,p.zip,p.locator,p.source_sha256,
           CASE WHEN f.state=p.state AND f.zip=p.zip THEN 'same_zip'
                WHEN f.state=p.state AND nullif(upper(trim(f.city)),'')=p.city THEN 'same_city'
                WHEN f.state=coalesce(p.state,n.registered_state) THEN 'same_state'
                WHEN f.state IS NULL OR coalesce(p.state,n.registered_state) IS NULL THEN 'unknown'
                ELSE 'different_state' END AS locality
    FROM possible s JOIN filer_scope f USING(ein) JOIN incumbent_names n USING(candidate,label)
    LEFT JOIN registered_places p USING(candidate)
)
SELECT * FROM matches QUALIFY row_number() OVER (PARTITION BY ein,candidate ORDER BY
    CASE locality WHEN 'same_zip' THEN 1 WHEN 'same_city' THEN 2 WHEN 'same_state' THEN 3 ELSE 4 END,
    alternate,CASE pattern WHEN 'registered_spelling' THEN 1 WHEN 'spacing_or_abbreviation' THEN 2 ELSE 3 END,
    spelling,label,source_sha256,locator,role,city,state,zip,uei)=1;

-- A similar registration may already have a separate local IRS entry
-- even when neither tax number is in the identity catalog. Keep the
-- alternate roster locators. A registration does not assert that number.
CREATE TEMP TABLE local_numbers AS
SELECT c.ein,c.candidate,r.ein AS other_ein,r.source_locator AS roster,r.organization_name
FROM filer_candidates c JOIN tax_roster r
  ON c.state=r.state AND c.zip=local_zip(r.zip_code)
 AND legal_core(bridge_key(c.label))=legal_core(bridge_key(r.organization_name))
WHERE c.ein<>r.ein AND c.locality='same_zip';

-- Distinct filers can share an office for years. A pair of dated returns
-- speaks to coexistence, not ownership of a registration or a merger.
CREATE TEMP TABLE concurrent_returns AS
SELECT DISTINCT c.ein,c.candidate,c.other_ein,a.start_on,a.end_on,
       a.locator AS filing,b.locator AS other_filing
FROM local_numbers c JOIN tax_evidence a ON a.source_id=c.ein
JOIN tax_evidence b ON b.source_id=c.other_ein AND b.start_on=a.start_on AND b.end_on=a.end_on
WHERE a.system='ein' AND b.system='ein' AND a.role='filer' AND b.role='filer'
  AND a.start_on<=a.end_on AND a.locator<>b.locator
  AND bridge_key(b.name)=bridge_key(c.organization_name);

CREATE TEMP TABLE local_conflicts AS
SELECT ein,candidate,list(struct_pack(ein := other_ein, roster := roster) ORDER BY other_ein,roster) AS other_numbers
FROM local_numbers GROUP BY ein,candidate;

CREATE TEMP VIEW filer_patterns AS
WITH options AS (
    SELECT ein,count(*) AS owners FROM filer_candidates GROUP BY ein
), collisions AS (
    SELECT candidate,count(*) AS filers FROM filer_candidates GROUP BY candidate
), existing AS (
    SELECT org_id AS candidate,min(source_identifier) AS first_ein,max(source_identifier) AS last_ein
    FROM identifiers WHERE source_system='ein' GROUP BY org_id
)
SELECT f.ein,f.organization_name,f.city AS roster_city,f.state AS roster_state,f.zip AS roster_zip,f.roster,
       f.owner,f.decision,c.* EXCLUDE(ein,filing),coalesce(c.filing,f.proof) AS filing,
       coalesce(o.owners,0) AS owners,b.filers,l.other_numbers,d.concurrent_filings,
       CASE WHEN f.decision='held' THEN 'held'
            WHEN c.pattern='shorter_registration' AND (
                regexp_matches(bridge_key(c.label),' (county|state)( of)?$')
                OR regexp_matches(bridge_key(c.label),' (foundation|manor|llc)( inc)?$')
                OR regexp_matches(bridge_key(c.label),' (education|research) (and )?research foundation '))
                THEN 'related_name'
            WHEN c.candidate IS NULL THEN 'no_name_match'
            WHEN l.other_numbers IS NOT NULL OR o.owners>1 OR b.filers>1 OR x.first_ein<>f.ein OR x.last_ein<>f.ein
                 OR (f.owner IS NOT NULL AND f.owner<>c.candidate) THEN 'competing'
            WHEN c.status<>'active' OR c.audience<>'publishable' OR c.org_kind IN {FEC_FILER_KINDS}
                THEN 'restricted'
            WHEN c.locality NOT IN ('same_zip','same_city') THEN 'check_location'
            WHEN c.alternate THEN 'check_history'
            WHEN c.pattern IN ('similar_local_name','shorter_registration') THEN 'check_short_name'
            ELSE 'check_registration' END AS finding
FROM filer_scope f LEFT JOIN filer_candidates c USING(ein) LEFT JOIN options o USING(ein)
LEFT JOIN collisions b USING(candidate) LEFT JOIN existing x USING(candidate)
LEFT JOIN local_conflicts l ON l.ein=f.ein AND l.candidate=c.candidate
LEFT JOIN (
    SELECT ein,candidate,list(struct_pack(other_ein:=other_ein, start_on:=start_on, end_on:=end_on,
           filing:=filing, other_filing:=other_filing)
           ORDER BY other_ein,start_on,end_on,filing,other_filing) AS concurrent_filings
    FROM concurrent_returns GROUP BY ein,candidate
) d ON d.ein=f.ein AND d.candidate=c.candidate;
""".replace("__REGISTERED_KEY__", registered_sql("s"))


def verify_separate_filings(con, decisions):
    """Stop if the independent returns that resolved a shared office disappear."""
    for row in decisions:
        proof = row.get("separate_filer")
        if proof is None:
            continue
        reg = proof["registration"]
        periods = proof["matched_periods"]
        if not periods or row["ein"] == proof["other_ein"] or row["existing"]:
            raise ValueError("Expected separate nonprofit filings")
        actual = set(con.execute("""
            SELECT a.start_on::VARCHAR, a.end_on::VARCHAR, a.filing->>'record',
                   a.other_filing->>'record', a.other_filing->>'source_sha256'
            FROM concurrent_returns a JOIN filer_candidates c USING(ein,candidate)
            WHERE a.ein=? AND a.other_ein=? AND a.candidate=? AND c.uei=?
              AND (a.other_filing->>'roster')=?
        """, [row["ein"], proof["other_ein"], reg["org_id"], reg["uei"],
              proof["other_roster"]["locator"]]).fetchall())
        for r in periods:
            if (r["start_on"], r["end_on"], r["own"], r["other"], r["source_sha256"]) not in actual:
                raise ValueError(f"Separate nonprofit filings changed for {row['ein']}")


def collect(con, out: Path, *, catalog_lock: str, history_sha256: str, inputs_sha256: str, decisions=()):
    """Save a private, reproducible comparison. Leave ownership and holds unchanged."""
    target = out / "nonprofit-patterns.parquet"
    if out.stat().st_mode & 0o077:
        raise ValueError("Expected private nonprofit comparison directory")
    if target.exists():
        raise FileExistsError(target)
    con.execute(_FIND)
    verify_separate_filings(con, decisions)
    con.execute("COPY (FROM filer_patterns ORDER BY ein,candidate) TO ? (FORMAT parquet, COMPRESSION zstd)",
                [str(target)])
    target.chmod(0o600)
    totals = con.execute("""SELECT finding,count(DISTINCT ein) FROM read_parquet(?)
                             GROUP BY finding ORDER BY finding""", [str(target)]).fetchall()
    receipt = {"catalog_lock": catalog_lock, "history_sha256": history_sha256, "tax_sha256": inputs_sha256,
               "sha256": runner.digest(target), "filers_by_finding": dict(totals)}
    runner.commit_json(out / "nonprofit-patterns.json", receipt)
    return receipt
