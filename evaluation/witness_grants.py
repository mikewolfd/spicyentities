"""Reopen the witness organization and Schedule I review, ss-zhmb.

Use identities already accepted in the catalog. Never use a reported tax number
to infer that two organizations or two names refer to the same party.
"""
import argparse
import json
from pathlib import Path

import duckdb

from spicyentities.history.runner import digest
from spicyentities.nonprofit_review import _BRIDGE_MACROS, _SPONSOR_SIGNAL

INPUTS_SHA256 = '82b3b24e95eb1d275a2ff75d712f2aebf7c01aeb80abc20ccbf6149d49710502'


def load(db, path):
    if digest(path) != INPUTS_SHA256:
        raise ValueError("Unexpected review manifest")
    manifest = json.loads(path.read_bytes())
    groups = {'grants': [], 'filings': []}
    for name, (file, sha) in manifest['files'].items():
        if digest(file) != sha:
            raise ValueError(f'Changed input {name}')
        if name.startswith('d_irs990_grants_'):
            groups['grants'].append(file)
        elif name.startswith('irs990_filings_'):
            groups['filings'].append(file)
        else:
            db.read_parquet(file).create_view(name)
    for name, files in groups.items():
        db.read_parquet(files).create_view(name)
    for version in ('old', 'new'):
        db.execute(f"""CREATE TEMP VIEW rep_{version} AS SELECT DISTINCT object_entity_id AS org_id
                       FROM edges_{version} WHERE relationship_type='testified_representing'""")
    # Require a corresponding publishable v56 row for the actual consumer keys.
    for a, b, fields, scope in (
        ('cw_new', 'compiled_cw', 'org_id,org_kind,ein', "audience='publishable'"),
        ('edges_new', 'compiled_edges', 'relationship_key,object_entity_id,subject_identifier',
         "audience='publishable' AND relationship_type='testified_representing'"),
        ('ids_new', 'compiled_ids', 'org_id,source_identifier,valid_from,valid_through', "source_system='ein'"),
    ):
        if db.execute(f"""SELECT {fields} FROM {a} WHERE {scope}
                          EXCEPT SELECT {fields} FROM {b} WHERE {scope} LIMIT 1""").fetchone():
            raise ValueError(f'Unverified public data in {a}')
    return manifest['locks']


def review(db):
    db.execute(_BRIDGE_MACROS)
    db.execute("""
        CREATE TEMP TABLE appearance AS
        SELECT e.subject_identifier AS witness_key, e.object_entity_id AS org_id,
               e.valid_from AS appearance_date,e.date_precision,e.conflict,w.event_id
        FROM edges_new e JOIN w ON e.subject_identifier=w.witness_key
        WHERE e.relationship_type='testified_representing';
        CREATE TEMP TABLE owners AS
        SELECT 'v42' AS vintage, 'current' AS scope, org_id,org_kind,ein
        FROM rep_old JOIN cw_old USING(org_id) WHERE ein IS NOT NULL
        UNION ALL SELECT 'v42','history',org_id,org_kind,source_identifier
        FROM rep_old JOIN cw_old USING(org_id) JOIN ids_old USING(org_id) WHERE source_system='ein'
        UNION ALL SELECT 'v56','current',org_id,org_kind,ein
        FROM rep_new JOIN cw_new USING(org_id) WHERE ein IS NOT NULL
        UNION ALL SELECT 'v56','history',org_id,org_kind,source_identifier
        FROM rep_new JOIN cw_new USING(org_id) JOIN ids_new USING(org_id) WHERE source_system='ein';
    """)
    # A competing owner must stop the comparison before multiplying any report.
    for version in ('old', 'new'):
        if db.execute(f"""SELECT source_identifier FROM ids_{version} WHERE source_system='ein'
                          GROUP BY 1 HAVING count(DISTINCT org_id)>1 LIMIT 1""").fetchone():
            raise ValueError("Shared EIN requires review")
    db.execute("""
        CREATE TEMP TABLE selected_grants AS
        SELECT g.ein AS reporter, recipient_ein AS ein,recipient_name, g.filing_id,
               entry_ordinal,purpose,cash_raw,noncash_raw,
               regexp_matches(lower(coalesce(recipient_name,'')||' | '||coalesce(purpose,'')),?) AS sponsor
        FROM grants g SEMI JOIN owners o ON g.recipient_ein=o.ein
    """, [_SPONSOR_SIGNAL])
    db.execute("""
        CREATE TEMP TABLE matched AS
        SELECT g.*, f.tax_period_begin::DATE AS start_on, f.tax_period_end::DATE AS end_on,
               f.amended_status, f.organization_name AS grantmaker
        FROM selected_grants g LEFT JOIN filings f ON g.filing_id=f.filing_id AND g.reporter=f.ein;
        CREATE TEMP MACRO norm(s) AS
            regexp_replace(regexp_replace(bridge_key(s),'^the ',''),' (inc|incorporated)$','');
        CREATE TEMP TABLE nonedu AS
        SELECT o.org_id,o.org_kind,o.ein,c.canonical_name,c.status,r.organization_name AS registered_name,
               r.exempt_status,r.group_exemption_number,norm(r.organization_name) AS roster_key
        FROM owners o JOIN cw_new c USING(org_id,org_kind,ein) LEFT JOIN roster r USING(ein)
        WHERE o.vintage='v56' AND o.scope='current' AND o.org_kind<>'postsecondary_institution';
        CREATE TEMP TABLE own AS
        SELECT n.ein,f.tax_period_begin::DATE AS start_on,f.tax_period_end::DATE AS end_on
        FROM nonedu n JOIN filings f ON n.ein=f.ein AND norm(f.organization_name)=n.roster_key
        WHERE f.amended_status='absent'
          AND NOT EXISTS(SELECT 1 FROM filings other WHERE other.ein=n.ein
                         AND other.tax_period_begin=f.tax_period_begin AND other.tax_period_end=f.tax_period_end
                         AND other.filing_id<>f.filing_id);
        CREATE TEMP TABLE revisions AS
        WITH periods AS (SELECT DISTINCT reporter,start_on,end_on FROM matched)
        SELECT p.*,count(*) AS filings,bool_or(f.amended_status IS DISTINCT FROM 'absent') AS amended
        FROM filings f JOIN periods p ON p.reporter=f.ein AND p.start_on=f.tax_period_begin::DATE
                        AND p.end_on=f.tax_period_end::DATE GROUP BY ALL;
        CREATE TEMP TABLE audited AS
        SELECT n.org_id,n.org_kind,n.ein,n.canonical_name,g.recipient_name,g.reporter,g.filing_id,g.entry_ordinal,
               g.start_on,g.end_on,g.amended_status,g.purpose,g.cash_raw,g.noncash_raw,
            CASE WHEN g.ein IS NULL THEN 'no_report'
                 WHEN n.status IS DISTINCT FROM 'active' OR n.exempt_status IS NULL OR n.exempt_status NOT IN ('01','02')
                      OR coalesce(n.group_exemption_number,'0000')<>'0000' THEN 'roster_or_status'
                 WHEN n.ein=g.reporter THEN 'self'
                 WHEN g.sponsor THEN 'possible_sponsor_or_beneficiary'
                 WHEN g.start_on IS NULL OR g.end_on IS NULL OR g.start_on>g.end_on THEN 'missing_period'
                 WHEN r.filings<>1 OR r.amended OR r.reporter IS NULL THEN 'amended_or_repeated_period'
                 WHEN norm(g.recipient_name) IS DISTINCT FROM n.roster_key THEN 'name_variation'
                 WHEN NOT EXISTS(SELECT 1 FROM own f WHERE f.ein=n.ein AND f.start_on<=g.end_on
                                 AND f.end_on>=g.start_on) THEN 'no_matching_own_period'
                 ELSE 'eligible_for_review' END AS why
        FROM nonedu n LEFT JOIN matched g ON g.ein=n.ein LEFT JOIN revisions r USING(reporter,start_on,end_on);
        CREATE TEMP TABLE eligible_days AS
        SELECT DISTINCT s.org_id,s.org_kind,s.filing_id,s.entry_ordinal,a.witness_key,a.event_id,a.appearance_date,s.ein
        FROM audited s JOIN appearance a USING(org_id)
        WHERE why='eligible_for_review' AND a.date_precision='exact_day' AND NOT a.conflict
          AND a.appearance_date BETWEEN s.start_on AND s.end_on
          AND EXISTS(SELECT 1 FROM own o WHERE o.ein=s.ein AND a.appearance_date BETWEEN o.start_on AND o.end_on);
    """)


_SUMMARIES = {
    'baseline_and_extension': """
        SELECT vintage,scope,org_kind,count(DISTINCT o.org_id) AS orgs,count(DISTINCT o.ein) AS ids,
               count(DISTINCT g.ein) AS recipient_ids,count(DISTINCT reporter) AS grantmakers,count(g.ein) AS entries
        FROM owners o LEFT JOIN matched g USING(ein) GROUP BY ALL""",
    'history_test': """
        SELECT CASE WHEN i.valid_from IS NULL THEN 'undated'
                    WHEN g.start_on<i.valid_from THEN 'before_start'
                    WHEN g.start_on>i.valid_through THEN 'after_end'
                    WHEN g.end_on>i.valid_through THEN 'straddles_end'
                    WHEN g.start_on>=i.valid_from AND g.end_on>=g.start_on THEN 'contained'
                    ELSE 'missing_period' END AS period,
               count(DISTINCT i.org_id) AS orgs,count(DISTINCT g.ein) AS ids,count(*) AS entries
        FROM matched g JOIN ids_new i ON i.source_system='ein' AND i.source_identifier=g.ein
        JOIN rep_new USING(org_id) GROUP BY ALL""",
    'population': """
        SELECT count(*) AS listings,count(DISTINCT witness_key) AS witness_keys,
               count(DISTINCT org_id) AS organizations,countif(conflict) AS conflicts,
               (SELECT count(*) FROM rep_new JOIN rep_old USING(org_id)) AS shared_orgs,
               (SELECT count(*) FROM grants) AS schedule_i_entries,
               (SELECT count(*) FROM (SELECT org_id FROM owners WHERE vintage='v56' AND scope='history'
                                      GROUP BY org_id HAVING count(DISTINCT ein)>1)) AS multiple_ids
        FROM appearance""",
    'changes': """
        SELECT a.org_kind,count(DISTINCT a.org_id) AS orgs,count(DISTINCT p.org_id) AS incumbents,
               count(DISTINCT p.ein) AS old_ids,count(DISTINCT a.reporter) AS grantmakers,
               count(DISTINCT a.filing_id) AS filings,countif(a.amended_status='reported') AS amended_entries
        FROM audited a LEFT JOIN cw_old p USING(org_id) GROUP BY GROUPING SETS ((a.org_kind),())""",
    'review': """
        SELECT org_kind,why,count(DISTINCT org_id) AS orgs,count(filing_id) AS entries
        FROM audited GROUP BY ALL""",
    'exact_day': """
        SELECT org_kind,count(DISTINCT org_id) AS orgs,count(DISTINCT (filing_id,entry_ordinal)) AS entries,
               count(DISTINCT witness_key) AS listings,count(*) AS pairs FROM eligible_days GROUP BY ALL""",
    'topic': """
        SELECT w.event_id,m.title,m.meeting_date,count(*) AS listings,count(a.org_id) AS projected,
               count(c.ein) AS with_ein,count(w.testified) AS stated_testimony
        FROM w JOIN m USING(event_id) LEFT JOIN appearance a USING(witness_key,event_id)
        LEFT JOIN cw_new c USING(org_id) WHERE w.event_id IN (114443,115023) GROUP BY ALL""",
}

_FILES = {
    'organizations': """
        SELECT org_id,org_kind,canonical_name,ein, count(filing_id) AS entries,
               countif(why='eligible_for_review') AS eligible,string_agg(DISTINCT why,', ' ORDER BY why) AS reasons
        FROM audited GROUP BY ALL""",
    'dispositions': """
        SELECT org_id,ein,reporter,filing_id,entry_ordinal,start_on,end_on,why FROM audited
        WHERE filing_id IS NOT NULL""",
    'exact_day': """SELECT * FROM eligible_days""",
    'controls': """
        SELECT * FROM audited WHERE (filing_id IN ('202310129349301201','202430189349301363','202302279349303890')
            AND ein='420897662') OR why='possible_sponsor_or_beneficiary'""",
    'dated_id': """
        SELECT i.org_id,i.source_identifier AS ein,i.valid_from,i.valid_through,g.filing_id,g.start_on,g.end_on
        FROM ids_new i LEFT JOIN matched g ON g.ein=i.source_identifier AND g.filing_id='201901439349300605'
        WHERE i.org_id='org:eca034ca9a0b4923' AND i.source_system='ein'""",
    'farm_bill': """
        SELECT w.event_id,w.witness_key,w.organization,w.listing_status,w.testified,a.org_id,c.ein,w.source_locator
        FROM w LEFT JOIN appearance a USING(witness_key,event_id) LEFT JOIN cw_new c USING(org_id)
        WHERE w.event_id IN (114443,115023)""",
    'farm_bill_own': """
        SELECT DISTINCT d.event_id,d.witness_key,n.ein,f.filing_id,f.organization_name,
               f.tax_period_begin,f.tax_period_end,f.amended_status
        FROM appearance d JOIN nonedu n USING(org_id) JOIN filings f USING(ein)
        WHERE d.event_id IN (114443,115023)
          AND d.appearance_date BETWEEN f.tax_period_begin::DATE AND f.tax_period_end::DATE""",
    'farm_bill_periods': """
        SELECT d.event_id,d.witness_key,d.appearance_date,a.ein,a.reporter,a.filing_id,a.entry_ordinal,
               a.start_on,a.end_on,a.purpose,a.cash_raw,a.noncash_raw,a.why AS entry_decision,
               e.witness_key IS NOT NULL AS eligible_on_day
        FROM appearance d JOIN audited a USING(org_id)
        LEFT JOIN eligible_days e USING(org_id,witness_key,filing_id,entry_ordinal)
        WHERE d.event_id IN (114443,115023) AND d.appearance_date BETWEEN a.start_on AND a.end_on""",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inputs', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Use a fresh review directory")
    with duckdb.connect(config={'threads': 2, 'memory_limit': '950MB', 'max_temp_directory_size': '1GB'}) as db:
        result = {'locks': load(db, args.inputs)}
        review(db)
        for name, query in _SUMMARIES.items():
            rows = db.sql(query + ' ORDER BY ALL')
            result[name] = [dict(zip(rows.columns, row)) for row in rows.fetchall()]
        args.output.mkdir(mode=0o700)
        for name, query in _FILES.items():
            db.sql(query + ' ORDER BY ALL').write_csv(str(args.output / f'{name}.csv'), header=True)
        (args.output / 'results.json').write_text(json.dumps(result, indent=2, default=str) + '\n')


if __name__ == '__main__':
    main()
