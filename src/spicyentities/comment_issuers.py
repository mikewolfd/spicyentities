"""Private issuer candidates for a dated corporate objector label.

SEC records establish issuer identity. A self-filing supplies the year and
the spelling, never an identifier assignment. Keep registration sites,
clients, registrants and securities issuers in their own namespaces.
"""

from spicyentities.history import runner
from spicyentities.names import registered_sql


# Check collisions before limiting visibility. An unowned issuer in the
# original data or a retired issuer label can still make a name ambiguous.
_ISSUERS = """
CREATE TEMP TABLE trade_ciks AS
SELECT source_identifier AS cik, org_id, valid_from, valid_through,
       count(*) OVER (PARTITION BY source_identifier) AS owners
FROM identifiers WHERE entity_kind='organization' AND source_system='sec';

CREATE TEMP TABLE trade_names AS
SELECT source_id AS cik, value, bridge_key(value) AS issuer_k,
       observed_on, locator, source_sha256
FROM legal WHERE source_system='sec' AND kind='name' AND role='issuer' AND source='SUBMISSION.tsv';

CREATE TEMP TABLE trade_claims AS
WITH all_names AS (
    SELECT cik, issuer_k AS k FROM trade_names
    UNION ALL SELECT cik, bridge_key(canonical_name) FROM trade_ciks JOIN organizations USING(org_id)
    UNION ALL SELECT cik, bridge_key(label) FROM trade_ciks JOIN labels ON entity_id=org_id
              WHERE entity_kind='organization'
)
SELECT trade_form(k) AS form, min(cik) AS cik, count(DISTINCT cik) AS n
FROM all_names GROUP BY 1;

CREATE TEMP TABLE trade_sec AS
SELECT i.*, n.issuer_k, struct_pack(name := n.value, filed := n.observed_on,
       record := n.locator, source_sha256 := n.source_sha256) AS issuer
FROM trade_ciks i JOIN organizations o USING(org_id) JOIN trade_names n USING(cik)
JOIN trade_claims s ON trade_form(n.issuer_k)=s.form AND i.cik=s.cik
WHERE i.owners=1 AND s.n=1 AND o.status='active' AND o.audience='publishable'
  AND regexp_full_match(i.cik,'[0-9]{10}') AND i.cik<>'0000000000'
  AND n.issuer_k=bridge_key(o.canonical_name) AND n.observed_on IS NOT NULL
  AND regexp_matches(n.issuer_k,' (corp|corporation|inc|incorporated)$')
  AND trade_hash(n.source_sha256) AND nullif(trim(n.locator),'') IS NOT NULL
QUALIFY row_number() OVER (PARTITION BY i.cik ORDER BY n.observed_on,n.locator,n.source_sha256)=1;
"""

# Both profiles must describe the same self-filing. Current descriptions
# sometimes document two explicit changes of account ownership. Never
# infer the earlier name's validity from the date of a re-labeled filing.
_PROFILES = r"""
CREATE TEMP TABLE trade_spells AS
WITH paired AS (
    SELECT c.client_id, r.registrant_id, bridge_key(c.name) AS reported,
           c.effective_date AS effective, c.general_description AS closing,
           r.description AS opening, c.captured_filing_uuid AS capture,
           c.source_sha256 AS profile_sha
    FROM (FROM d_lobbying_clients QUALIFY count(*) OVER (PARTITION BY client_id)=1) c
    JOIN (FROM d_lobbying_registrants QUALIFY count(*) OVER (PARTITION BY registrant_id)=1) r
        USING(registrant_id)
    JOIN spicygov_lobbying_filings f ON c.captured_filing_uuid=f.filing_uuid
       AND r.captured_filing_uuid=f.filing_uuid AND c.client_id=f.client_id
       AND r.registrant_id=f.registrant_id AND c.source_sha256=f.source_sha256
       AND r.source_sha256=f.source_sha256 AND c.name=f.client_name AND r.name=f.registrant_name
    WHERE c.client_self_select IS TRUE AND bridge_key(c.name)=bridge_key(r.name)
      AND trade_hash(c.source_sha256) AND c.effective_date IS NOT NULL
      AND try_cast(f.filing_uuid AS UUID) IS NOT NULL
      AND regexp_full_match(c.client_id,'[1-9][0-9]*') AND regexp_full_match(r.registrant_id,'[1-9][0-9]*')
    QUALIFY count(*) OVER (PARTITION BY c.client_id)=1 AND count(*) OVER (PARTITION BY r.registrant_id)=1
), parsed AS (
    SELECT *, regexp_extract(reported,'^(.+) (?:formerly|formally) known as (.+)$',
                             ['current_name','prior_name']) AS alias,
           trade_change(opening) AS entry, trade_change(closing) AS exit
    FROM paired
)
SELECT *, coalesce(nullif(alias.prior_name,''),reported) AS k,
       try_strptime(exit.day,'%m/%d/%Y')::DATE AS transition
FROM parsed;

CREATE TEMP TABLE trade_profiles AS
SELECT p.*, s.* FROM trade_spells p JOIN trade_sec s ON
    trade_form(coalesce(nullif(p.alias.current_name,''),p.reported))=trade_form(s.issuer_k)
WHERE ((p.k=p.reported AND p.k<>s.issuer_k AND p.transition IS NULL)
    OR (p.alias.current_name=s.issuer_k AND p.k<>p.alias.current_name
        AND bridge_key(entry.after_name)=p.k AND bridge_key(exit.before_name)=p.k
        AND bridge_key(exit.after_name)=s.issuer_k
        AND try_strptime(entry.day,'%m/%d/%Y')::DATE=p.effective AND p.transition>p.effective))
  AND regexp_matches(p.k,' (corp|corporation|inc|incorporated)$')
  AND NOT EXISTS (FROM trade_claims a WHERE a.form=trade_form(p.k) AND (a.n<>1 OR a.cik<>s.cik));
"""

# The two legal spellings must appear on a single UEI in the original
# registrations. Its identifier and its location never select the issuer.
_SPELLINGS = """
CREATE TEMP TABLE trade_spelling AS
WITH spellings AS (
    SELECT source_id AS uei, bridge_key(value) AS k,
           min(struct_pack(name := value, record := locator, source_sha256)) AS evidence
    FROM sam
    WHERE source_system='sam' AND source='sam:entityData' AND kind='name' AND role='legal'
      AND nullif(trim(locator),'') IS NOT NULL AND trade_hash(source_sha256)
      AND regexp_full_match(source_id,'[A-Z0-9]{12}')
      AND bridge_key(value) IN (SELECT k FROM trade_profiles UNION SELECT issuer_k FROM trade_profiles)
    GROUP BY 1,2
)
SELECT p.k, p.cik, min(struct_pack(a.uei, reported := a.evidence, issuer := b.evidence)) AS sam_pair
FROM trade_profiles p JOIN spellings a ON p.k=a.k JOIN spellings b ON a.uei=b.uei AND b.k=p.issuer_k
WHERE p.k=p.reported GROUP BY 1,2;

CREATE TEMP TABLE trade_candidates AS
SELECT p.*, s.sam_pair, NULL::JSON AS sec_former
FROM trade_profiles p LEFT JOIN trade_spelling s USING(k,cik)
WHERE p.k<>p.reported OR s.sam_pair IS NOT NULL;
"""

# Require independent agreement on the issuer's CIK and *current* name.
# Check every SEC root before narrowing to dated, usable prior spellings.
# A SAM site sharing a current name does not transfer its identity to the
# issuer. A second organization claiming the old spelling blocks the link.
_FORMER = """
CREATE TEMP TABLE trade_roots AS
SELECT *, bridge_key(current_name) AS issuer_k, trade_form(bridge_key(former_name)) AS form
FROM sec_former_names;

INSERT INTO trade_candidates BY NAME
WITH claims AS (
    SELECT cik, trade_form(issuer_k) AS form FROM trade_roots
    UNION ALL SELECT cik, form FROM trade_roots
), prior AS (
    SELECT form, min(cik) AS cik, min(issuer_k) AS issuer_k,
           min(valid_from) AS first_on, min(valid_through) AS last_on,
           min(struct_pack(current_name,former_name,valid_from,valid_through,
                           record := locator,source_sha256)) AS proof
    FROM trade_roots
    WHERE regexp_matches(form,' (corp|inc)$')
    GROUP BY form
    HAVING count(DISTINCT (cik,valid_from,valid_through))=1
       AND bool_and(valid_from IS NOT NULL AND valid_through IS NOT NULL AND valid_from<=valid_through
                    AND nullif(trim(locator),'') IS NOT NULL AND trade_hash(source_sha256) IS TRUE)
), profiles AS (
    SELECT *, trade_form(k) AS form FROM trade_spells
    QUALIFY count(*) OVER (PARTITION BY trade_form(k))=1
), matches AS (
    SELECT p.* EXCLUDE(form), s.* REPLACE(greatest(s.valid_from,f.first_on) AS valid_from,
                                         least(s.valid_through,f.last_on) AS valid_through),
           to_json(f.proof) AS sec_former
    FROM profiles p JOIN prior f USING(form) JOIN trade_sec s USING(cik,issuer_k)
    WHERE p.k=p.reported AND p.transition IS NULL AND f.form<>trade_form(s.issuer_k)
      AND NOT EXISTS (FROM trade_roots r WHERE r.cik=s.cik AND r.issuer_k IS DISTINCT FROM s.issuer_k)
      AND NOT EXISTS (FROM claims c WHERE c.cik IS DISTINCT FROM s.cik
                       AND c.form IN (f.form,trade_form(s.issuer_k)))
      AND NOT EXISTS (FROM trade_claims a WHERE a.form=f.form AND (a.n<>1 OR a.cik<>s.cik))
), owners AS (
    SELECT org_id, canonical_name AS name FROM organizations
    UNION ALL SELECT entity_id, label FROM labels WHERE entity_kind='organization'
)
SELECT m.* FROM matches m
ANTI JOIN owners o ON trade_form(bridge_key(o.name))=trade_form(m.k) AND o.org_id<>m.org_id;
"""

_YEARS = """
CREATE TEMP TABLE trade_issuers AS
WITH reports AS (
    SELECT f.* FROM spicygov_lobbying_filings f
    SEMI JOIN trade_candidates c USING(client_id,registrant_id)
    QUALIFY count(*) OVER (PARTITION BY filing_uuid)=1
), parties AS (
    SELECT n.* FROM source_names n SEMI JOIN reports f ON n.record_id=f.filing_uuid
    WHERE n.source='lobbying_filings'
    QUALIFY count(*) OVER (PARTITION BY n.record_id)=2
), observed AS (
    SELECT c.*, f.filing_year AS yr, a.observed_on, a.record_id, a.locator AS history_record,
           a.source_sha256 AS history_sha, f.source_sha256 AS filing_sha,
           greatest(make_date(yr,1,1),c.effective,c.valid_from) AS start_on,
           least(make_date(yr,12,31),c.valid_through,c.transition-1) AS end_on
    FROM trade_candidates c
    JOIN parties a ON c.client_id=a.source_id AND a.source_system='lda_client' AND a.role='client'
    JOIN parties b ON a.record_id=b.record_id AND a.observed_on=b.observed_on
        AND a.source_sha256=b.source_sha256 AND a.locator=b.locator
        AND c.registrant_id=b.source_id AND b.source_system='lda_registrant' AND b.role='registrant'
    JOIN reports f ON f.filing_uuid=a.record_id
        AND f.client_id=c.client_id AND f.registrant_id=c.registrant_id
        AND f.client_name=a.name AND f.registrant_name=b.name
        AND (f.dt_posted AT TIME ZONE 'UTC')::DATE=a.observed_on
    WHERE f.filing_year=year(a.observed_on)
      AND bridge_key(a.name)=c.reported AND bridge_key(b.name)=c.reported
      AND try_cast(a.record_id AS UUID) IS NOT NULL AND nullif(trim(a.locator),'') IS NOT NULL
      AND trade_hash(a.source_sha256) AND trade_hash(f.source_sha256)
), supported AS (
    SELECT * FROM observed WHERE observed_on BETWEEN start_on AND end_on
    QUALIFY count(DISTINCT cik) OVER (PARTITION BY k,yr)=1
        AND row_number() OVER (PARTITION BY k,yr ORDER BY observed_on,record_id,history_sha,history_record)=1
),
evidence AS (
    SELECT k, org_id, start_on, end_on, sec_former,
           struct_pack(cik,issuer,record := record_id,source_sha256 := filing_sha,
               observed_on,history_record,history_sha,client_id,registrant_id,reported,
               capture,profile_sha,effective,transition,
               opening := IF(k<>reported,opening,NULL),closing := IF(k<>reported,closing,NULL),
               sam_pair) AS proof
    FROM supported
)
SELECT k, org_id, start_on, end_on,
       CASE WHEN sec_former IS NULL THEN to_json(proof)
            ELSE to_json(struct_insert(proof,sec_former := sec_former)) END::VARCHAR AS locator
FROM evidence;
"""


def collect(con, out, references, counts, *, former=False):
    """Export one deterministic evidence row per supported spelling and year."""
    key = "trade_issuers"
    target = out / (key + ".parquet")
    if target.exists():
        raise FileExistsError(target)
    con.execute(f"CREATE TEMP MACRO trade_form(k) AS {registered_sql('k')}")
    con.execute(r"""
        CREATE TEMP MACRO trade_hash(h) AS regexp_full_match(h,'(sha256:)?[0-9a-f]{64}');
        CREATE TEMP MACRO trade_change(d) AS regexp_extract(trim(d),
            '(?i)^(.+?) (?:was )?separated on ([0-9]{1,2}/[0-9]{1,2}/[0-9]{4}) and this account now belongs to (.+)$',
            ['before_name','day','after_name']);
    """)
    for sql in (_ISSUERS, _PROFILES, _SPELLINGS):
        con.execute(sql)
    if former:
        con.execute(_FORMER)
    con.execute(_YEARS)
    count, = con.execute("COPY (FROM trade_issuers ORDER BY ALL) TO ? (FORMAT parquet, COMPRESSION zstd)",
                         [str(target)]).fetchone()
    target.chmod(0o600)
    references[key] = {"path": str(target.resolve()), "sha256": runner.digest(target)}
    counts[key] = count
    names, issuers = con.execute("SELECT count(DISTINCT k), count(DISTINCT org_id) FROM trade_issuers").fetchone()
    return {"years_supported": count, "names": names, "issuers": issuers}
