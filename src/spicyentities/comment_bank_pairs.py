"""Compare bank and SAM registrations privately. Neither register assigns the other one's ID."""

from pathlib import Path

from spicyentities.history import runner


# Keep whole tokens, including the building number, street suffix and any unit.
# A missing suite or a street/avenue disagreement still needs a source check.
_STREET = """
CREATE OR REPLACE TEMP MACRO bank_street(s) AS list_transform(string_split(bridge_key(s),' '),
    x -> coalesce(map{'north':'n','south':'s','east':'e','west':'w','suite':'ste','street':'st',
        'avenue':'ave','road':'rd','drive':'dr','parkway':'pkwy','boulevard':'blvd','highway':'hwy',
        'lane':'ln','square':'sq','place':'pl','expressway':'expy','plaza':'plz',
        'northeast':'ne','northwest':'nw','southeast':'se','southwest':'sw',
        'first':'1st','second':'2nd','third':'3rd','fourth':'4th','fifth':'5th','sixth':'6th',
        'seventh':'7th','eighth':'8th','ninth':'9th','tenth':'10th'}[x],x))
"""


def _snapshot(table):
    # Count before filtering: one active spelling cannot hide another record for that UEI.
    general = "entity_eft_indicator IS NULL AND" if table == "b_sam_entities" else ""
    return f"""
        SELECT uei, legal_business_name, bridge_key(legal_business_name) AS k, bridge_key(city) AS town,
               upper(trim(state)) AS st, trim(zip_code)[:5] AS zip5,
               try_cast(registration_date AS DATE) AS signup,
               try_cast(registration_expiration_date AS DATE) AS expires,
               registration_status, exclusion_status_flag, file_sha256, file_row_number
        FROM {table}
        QUALIFY {general} count(*) OVER (PARTITION BY uei)=1"""


_PAIRS = f"""
WITH owners AS (
    SELECT * FROM identifiers
    WHERE entity_kind='organization' AND source_system IN ('lei','fdic_cert','sam')
    QUALIFY count(*) OVER (PARTITION BY source_system,source_identifier)=1 AND valid_through IS NULL
), banks AS (
    SELECT record_id AS lei, cert, certificate_claims, claim_locators, record, source_sha256, source_path, source_version, receipt_sha256, registered_on,
        max(value) FILTER(kind='name' AND role='legal') AS bank_name,
        max(city) FILTER(kind='address' AND role='headquarters') AS city,
        max(region) FILTER(kind='address' AND role='headquarters') AS region,
        max(postal_code) FILTER(kind='address' AND role='headquarters') AS postal,
        max(concat_ws(' ',address_line1,address_line2)) FILTER(kind='address' AND role='headquarters') AS street,
        CASE WHEN countif(kind='address' AND role='legal')=1
             THEN max(concat_ws(' ',address_line1,address_line2)) FILTER(kind='address' AND role='legal' AND country='US')
        END AS legal_street,
        max(city) FILTER(kind='address' AND role='legal') AS legal_city,
        max(region) FILTER(kind='address' AND role='legal') AS legal_region,
        max(postal_code) FILTER(kind='address' AND role='legal') AS legal_postal,
        max(valid_from) FILTER(kind='creation') AS created_on,
        max(value) FILTER(kind='registration') AS lei_status
    FROM bank_facts GROUP BY ALL
    HAVING countif(kind='name' AND role='legal')=1
       AND countif(kind='address' AND role='headquarters')=1
       AND countif(kind='address' AND role='headquarters' AND country='US')=1
       AND countif(kind='registration_reference' AND role='RA000744' AND value=cert)=1
       AND countif(kind='registration')=1 AND countif(kind='status' AND value='ACTIVE')=1
), active AS (
    SELECT b.*, o.org_id AS bank_id, bridge_key(bank_name) AS k, bridge_key(city) AS town,
           region[4:] AS st, postal[:5] AS zip5
    FROM banks b
    JOIN owners c ON c.source_system='fdic_cert' AND c.source_identifier=b.cert AND c.is_primary
    JOIN owners l ON l.source_system='lei' AND l.source_identifier=b.lei AND l.org_id=c.org_id
    JOIN organizations o ON o.org_id=c.org_id
    WHERE o.org_kind='fdic_insured_institution' AND o.status='active' AND o.audience='publishable'
      AND regexp_full_match(region,'US-[A-Z]{{2}}') AND regexp_full_match(postal,'[0-9]{{5}}(-[0-9]{{4}})?')
      AND bridge_key(city)<>'' AND bridge_key(bank_name) NOT IN ('','bank')
), primary_sam AS ({_snapshot('b_sam_entities')}),
peer AS ({_snapshot('spicyregs_sam_entities')}),
matched AS MATERIALIZED (
    SELECT b.*, s.org_id AS sam_id, a.uei, a.legal_business_name, a.signup, a.expires,
        a.file_sha256 AS sam_sha256, a.file_row_number AS sam_row, p.file_sha256 AS peer_sha256,
        p.file_row_number AS peer_row, p.expires AS peer_expires, p.exclusion_status_flag AS peer_exclusion
    FROM active b JOIN primary_sam a USING(k,town,st,zip5)
    JOIN peer p USING(uei,k,town,st,zip5,signup)
    JOIN owners s ON s.source_system='sam' AND s.source_identifier=a.uei AND s.is_primary
    JOIN organizations o ON o.org_id=s.org_id
    WHERE o.status='active' AND o.org_kind='sam_registrant' AND o.audience='publishable'
      AND b.bank_id<>s.org_id AND a.registration_status='Active' AND p.registration_status='Active'
      AND a.exclusion_status_flag='N' AND (p.exclusion_status_flag IS NULL OR p.exclusion_status_flag='N')
      AND regexp_full_match(a.uei,'[A-Z0-9]{{12}}')
      AND a.expires>=a.signup AND p.expires>=p.signup
), originals AS MATERIALIZED (
    SELECT source_id AS uei, source_sha256, locator, observed_on, kind, role, value,
           address_line1, address_line2, city, region, postal_code, country
    FROM sam SEMI JOIN matched ON source_id=uei
    WHERE source='sam:entityData' AND source_system='sam' AND scope='registration'
      AND ((kind='name' AND role='legal' AND address_type='physical') OR
           (kind='registration' AND role IN ('activationDate','registrationExpirationDate','registrationStatus')))
), dates AS (
    SELECT uei, source_sha256, locator,
           max(value) FILTER(role='activationDate') AS activation,
           max(value) FILTER(role='registrationExpirationDate') AS expiration,
           max(value) FILTER(role='registrationStatus') AS status
    FROM originals WHERE kind='registration' GROUP BY ALL
    HAVING count(*)=count(DISTINCT role)
), physical AS (
    SELECT uei, source_sha256, locator, observed_on, value, city, region, postal_code, country,
           activation, expiration, status,
           concat_ws(' ',address_line1,address_line2) AS address,
           list_contains($2::VARCHAR[],source_sha256) AS complete_extract
    FROM originals LEFT JOIN dates USING(uei,source_sha256,locator)
    WHERE kind='name'
), checks AS (
    SELECT m.lei, m.uei, p.* EXCLUDE(uei),
        CASE WHEN bridge_key(p.value) IS DISTINCT FROM m.k OR bridge_key(p.city) IS DISTINCT FROM m.town
               OR p.region IS DISTINCT FROM m.st OR p.postal_code[:5] IS DISTINCT FROM m.zip5
               OR p.country IS DISTINCT FROM 'USA' THEN 'different_name_or_locality'
             WHEN bridge_key(p.address)='' OR bridge_key(m.street)='' THEN 'missing_street'
             WHEN bridge_key(p.address)=bridge_key(m.street) THEN 'same_street'
             WHEN bank_street(p.address)=bank_street(m.street) THEN 'street_abbreviation'
             WHEN bridge_key(m.legal_city)=m.town AND m.legal_region=m.region AND m.legal_postal[:5]=m.zip5
               AND bank_street(p.address)=bank_street(m.legal_street)
               THEN IF(bridge_key(p.address)=bridge_key(m.legal_street),'legal_street','legal_street_abbreviation')
             ELSE 'different_street' END AS finding
    FROM matched m JOIN physical p USING(uei)
), evidence AS (
    SELECT lei, uei, count(*) AS observations, countif(complete_extract) AS complete_observations,
           CASE WHEN countif(complete_extract)=0 THEN 'incomplete_extract'
                WHEN count(DISTINCT finding)>1 THEN 'mixed_evidence' ELSE min(finding) END AS street_check,
           list(struct_pack(source_sha256:=source_sha256, locator:=locator, complete_extract:=complete_extract,
                 observed_on:=observed_on, activation:=activation, expiration:=expiration,
                 status:=status, finding:=finding) ORDER BY source_sha256,locator) AS originals
    FROM checks GROUP BY lei,uei
)
SELECT m.*, try_cast(source_version[:10] AS DATE) AS registry_snapshot,
       certificate_claims>1 AS repeated_certificate,
       count(*) OVER (PARTITION BY bank_id)=1 AND count(*) OVER (PARTITION BY sam_id)=1
       AND count(*) OVER (PARTITION BY k)=1 AS one_to_one,
       coalesce(street_check,'no_physical_record') AS street_check,
       coalesce(observations,0) AS observations, coalesce(complete_observations,0) AS complete_observations, originals
FROM matched m LEFT JOIN evidence USING(lei,uei) ORDER BY lei,uei
"""


def collect(con, out: Path, *, sam_parts, catalog_lock, history_sha256):
    """Save evidence separately from comment references and ID decisions."""
    target = out / "bank-pairs.parquet"
    if out.stat().st_mode & 0o077:
        raise ValueError("Expected private bank comparison directory")
    if target.exists() or target.with_suffix(".json").exists():
        raise FileExistsError(target)
    complete = [a["input_sha256"] for part in sam_parts if (a := part["accounting"]).get("count_status") == "exact"]
    con.execute(_STREET)
    con.execute(f"COPY ({_PAIRS}) TO $1 (FORMAT parquet, COMPRESSION zstd)", [str(target), complete])
    target.chmod(0o600)
    totals = con.execute("""SELECT street_check,count(*) FROM read_parquet(?)
                            GROUP BY street_check ORDER BY street_check""", [str(target)]).fetchall()
    report = {"catalog_lock": catalog_lock, "history_sha256": history_sha256, "sha256": runner.digest(target),
              "pairs_by_street_check": dict(totals)}
    runner.commit_json(target.with_suffix(".json"), report)
    return report
