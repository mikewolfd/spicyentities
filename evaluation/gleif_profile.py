"""Reproduce the 2026-12-04 GLEIF bulk comparison (ss-9hoc). No network or issuance."""
from __future__ import annotations

import argparse
import json
import tempfile
import zipfile
from collections import defaultdict
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.csv as csv

from spicyentities import ddk_sidecar
from spicyentities.entity_graph import _components
from spicyentities.history.runner import digest

# Full CSV ZIPs from the 08:00 UTC publication, never a mix of daily deltas.
L1 = {
    'LEI': 'lei', 'Entity.LegalName': 'legal_name', 'Entity.LegalJurisdiction': 'jurisdiction',
    'Entity.HeadquartersAddress.Country': 'hq', 'Entity.EntityCategory': 'category',
    'Entity.RegistrationAuthority.RegistrationAuthorityEntityID': 'registry_id',
    'Entity.EntityStatus': 'state', 'Registration.RegistrationStatus': 'reg',
}
PIN = {
    'lei2': ('d5046b4251f43b2ec9e3f21683f316fec7400e25c7012f8579cf4fea3c6979b3', 513_526_902, 5_116_759_264, 3_517_020),
    'rr': ('7d5b45833807de3609c84b58e81c6974b7898a8434ee685cd2a2bf9a8179e72e', 24_593_191, 246_025_787, 494_606),
    'repex': ('a1d27b4bf2cc118022cc73fa5e929aec7d526217e7e8049f8afe923338efaffb', 63_219_335, 725_867_481, 6_525_903),
}


def read_snapshot(con, root, source, columns):
    sha, size, expanded, rows = PIN[source]
    path = root / 'objects' / 'sha256' / sha[:2] / sha
    if path.stat().st_size != size or digest(path) != sha:
        raise ValueError(f'Unexpected {source} snapshot')
    with zipfile.ZipFile(path) as archive:
        entry, = archive.infolist()
        if (entry.filename != f'20261204-0800-gleif-goldencopy-{source}-golden-copy.csv'
                or entry.file_size != expanded):
            raise ValueError(f'Unexpected {source} content')
        with archive.open(entry) as stream:
            reader = csv.open_csv(
                stream, read_options=csv.ReadOptions(block_size=4 << 20),
                parse_options=csv.ParseOptions(newlines_in_values=True),
                convert_options=csv.ConvertOptions(
                    include_columns=list(columns), column_types={k: pa.string() for k in columns},
                    null_values=[''], strings_can_be_null=True),
            )
            con.register('source_rows', reader)
            projection = ', '.join(f'"{key}" AS {alias}' for key, alias in columns.items())
            con.execute(f'CREATE TABLE {source} AS SELECT {projection} FROM source_rows')
            con.unregister('source_rows')
    if con.execute(f'SELECT count(*) FROM {source}').fetchone()[0] != rows:
        raise ValueError(f'Incomplete {source} extract')


def load(con, root, public_dir):
    release = ddk_sidecar.load_publication_manifest(public_dir=public_dir, verify_local_export=False)
    for name in ('entity_identifiers', 'organizations', 'projected_relationships'):
        entry = release.tables[name]
        path = entry.local_path
        if path is None or path.stat().st_size != entry.size or digest(path) != entry.sha256:
            raise ValueError(f'Unverified release table {name}')
        con.read_parquet(str(path)).create_view(name)
    read_snapshot(con, root, 'rr', {
        'Relationship.StartNode.NodeID': 'child', 'Relationship.EndNode.NodeID': 'parent',
        'Relationship.StartNode.NodeIDType': 'child_kind', 'Relationship.EndNode.NodeIDType': 'parent_kind',
        'Relationship.RelationshipType': 'kind', 'Relationship.RelationshipStatus': 'state',
        'Registration.RegistrationStatus': 'reg', 'Registration.ValidationSources': 'support',
        'Registration.ValidationDocuments': 'documents', 'Registration.ValidationReference': 'ref',
        **{f'Relationship.Period.{n}.{field}': f'{field}{n}' for n in range(1, 6)
           for field in ('periodType', 'startDate', 'endDate')},
    })
    read_snapshot(con, root, 'repex', {
        'LEI': 'lei', 'Exception.Category': 'category',
        **{f'Exception.Reason.{n}': f'reason{n}' for n in range(1, 6)},
    })
    read_snapshot(con, root, 'lei2', L1)
    return release.lock_sha256


def cycles(pairs):
    # Same self-edge and strongly connected component test as the serving graph.
    ids, graph = {}, defaultdict(list)
    for src, dst in pairs:
        graph[ids.setdefault(src, len(ids))].append(ids.setdefault(dst, len(ids)))
    bad = _components(graph)
    return {'pairs': len(pairs), 'cyclic_components': len(set(bad.values())), 'cyclic_nodes': len(bad)}


def profile(con):
    def rows(query):
        result = con.execute(query)
        names = [x[0] for x in result.description]
        return [dict(zip(names, r)) for r in result.fetchall()]

    def period(col):
        cases = [f"CASE WHEN periodType{n} = 'RELATIONSHIP_PERIOD' THEN {col}{n}::TIMESTAMPTZ END"
                 for n in range(1, 6)]
        return 'coalesce(' + ','.join(cases) + ')'

    con.execute(f"""
        CREATE TEMP TABLE consolidation AS
        SELECT child, parent, kind, state, reg, support, documents, ref,
               {period('startDate')} AS since, {period('endDate')} AS until
        FROM rr WHERE kind IN ('IS_DIRECTLY_CONSOLIDATED_BY','IS_ULTIMATELY_CONSOLIDATED_BY')
            AND child_kind='LEI' AND parent_kind='LEI';
        CREATE TEMP TABLE sam AS
        SELECT subject_entity_id AS child, object_entity_id AS parent, is_current, conflict
        FROM projected_relationships WHERE relationship_type='ultimate_parent' AND audience='publishable';
    """)
    con.execute(r"""
        CREATE TEMP TABLE prior AS
        SELECT i.source_identifier AS lei, i.org_id, o.status
        FROM entity_identifiers i JOIN organizations o USING(org_id)
        WHERE i.source_system='lei' AND o.audience='publishable';
        CREATE TEMP TABLE known AS
        WITH incumbents AS (
            SELECT i.org_id, i.source_identifier AS lei
            FROM entity_identifiers i JOIN organizations o USING(org_id)
            CROSS JOIN (SELECT DISTINCT as_of FROM projected_relationships)
            WHERE i.source_system='lei' AND o.status='active' AND o.audience='publishable'
              AND (i.valid_from IS NULL OR i.valid_from <= as_of)
              AND (i.valid_through IS NULL OR i.valid_through >= as_of)
        )
        SELECT lei, org_id, min(i.source_system) AS authority
        FROM incumbents JOIN entity_identifiers i USING(org_id)
        WHERE i.source_system IN ('sam', 'sec', 'fdic_cert') AND i.is_primary
        GROUP BY ALL;
        CREATE TEMP TABLE entities AS
        WITH funds AS (
            SELECT DISTINCT child AS lei FROM rr
            WHERE kind IN ('IS_SUBFUND_OF','IS_FEEDER_TO','IS_FUND-MANAGED_BY')
        )
        SELECT e.lei, k.org_id, a.status AS prior_status, k.authority, e.reg, e.state, e.category,
               coalesce(e.jurisdiction='US' OR starts_with(e.jurisdiction,'US-'),false) AS us_law,
               coalesce(e.hq='US',false) AS us_hq,
               (e.category='FUND' OR f.lei IS NOT NULL
                OR coalesce(regexp_full_match(trim(e.registry_id),'S[0-9]{9}|805-[0-9]{10}'),false)) AS fund,
               (e.reg='ISSUED' AND e.state='ACTIVE') AS live
        FROM lei2 e LEFT JOIN known k USING(lei) LEFT JOIN funds f USING(lei) LEFT JOIN prior a USING(lei);
        CREATE TEMP TABLE edges AS
        SELECT r.*, c.org_id AS child_id, p.org_id AS parent_id, c.authority AS registry,
               c.us_law OR c.us_hq AS us_child, NOT c.fund AND NOT p.fund AS nonfund,
               r.reg='PUBLISHED' AND r.state='ACTIVE' AND r.since <= TIMESTAMPTZ '2026-12-04 08:00:00+00'
               AND (r.until IS NULL OR r.until >= TIMESTAMPTZ '2026-12-04 08:00:00+00') AS reported,
               c.live AND p.live AS live_endpoints,
               documents='ACCOUNTS_FILING' AND support='FULLY_CORROBORATED' AS account_evidence
        FROM consolidation r LEFT JOIN entities c ON c.lei=r.child LEFT JOIN entities p ON p.lei=r.parent;
    """)
    if con.execute("SELECT count(*) <> count(DISTINCT lei) FROM entities").fetchone()[0]:
        raise ValueError("A registry or catalog join repeated a legal entity")
    results = {
        'vendor_leads': rows("""SELECT lei,legal_name,jurisdiction FROM lei2 WHERE regexp_matches(
            upper(legal_name),'DOMINION VOTING|LIBERTY ?VOTE|CLEAR ?BALLOT|KNOW ?INK|RUNBECK') ORDER BY ALL"""),
        'prior': rows("SELECT prior_status,count(*) AS n FROM entities WHERE prior_status IS NOT NULL GROUP BY ALL ORDER BY ALL"),
        'release_date': con.execute("SELECT DISTINCT as_of::VARCHAR FROM projected_relationships").fetchone()[0],
        'sam_overlap': rows("""SELECT count(*) AS shared_endpoints FROM known
            WHERE org_id IN (SELECT child FROM sam UNION SELECT parent FROM sam)""")[0],
        'geo': rows("""SELECT us_law,us_hq,count(*) AS records, countif(NOT fund) AS nonfund,
                       countif(NOT fund AND live) AS live_nonfund,
                       countif(NOT fund AND live AND prior_status IS NULL) AS live_nonfund_no_lei,
                       countif(NOT fund AND live AND prior_status IS NULL AND category='GENERAL') AS unlinked_general
                       FROM entities GROUP BY ALL ORDER BY ALL"""),
        'status': rows("""SELECT state,reg,count(*) AS records,countif(org_id IS NOT NULL) AS incumbents
                          FROM entities WHERE (us_law OR us_hq) AND NOT fund GROUP BY ALL ORDER BY ALL"""),
        'known': rows("""SELECT authority,count(*) AS records,countif(live AND NOT fund) AS live_nonfund,
                            countif(fund) AS fund,countif(reg='LAPSED') AS lapsed
                         FROM entities WHERE org_id IS NOT NULL GROUP BY ALL ORDER BY ALL"""),
        'relationships': rows("""SELECT kind,count(*) AS records,countif(reported) AS current_reports,
                          countif(us_child) AS us_child,countif(us_child AND nonfund AND reported) AS us_nonfund,
                          countif(us_child AND nonfund AND reported AND live_endpoints) AS live_us,
                          countif(us_child AND nonfund AND reported AND live_endpoints AND account_evidence) AS accounts,
                          count(child_id) AS known_child,count(parent_id) AS known_parent,
                          countif(child_id IS NOT NULL AND parent_id IS NOT NULL) AS both_known
                          FROM edges GROUP BY ALL ORDER BY ALL"""),
        'both': rows("""SELECT kind,child,parent,child_id,parent_id,reg,state,support,documents,ref,
                         since::VARCHAR AS since,until::VARCHAR AS until,nonfund,live_endpoints,reported,
                         account_evidence FROM edges WHERE child_id IS NOT NULL AND parent_id IS NOT NULL ORDER BY ALL"""),
        'exceptions': rows("""SELECT r.category,count(*) AS records,countif(us_law OR us_hq) AS us,
                            count(org_id) AS known, countif(reason2 IS NOT NULL) AS multiple_reasons
                            FROM repex r LEFT JOIN entities USING(lei) GROUP BY ALL ORDER BY ALL"""),
        'exception_reasons': rows("""WITH items AS (SELECT category,
            unnest([reason1,reason2,reason3,reason4,reason5]) AS reason FROM repex SEMI JOIN known USING(lei))
            SELECT category,reason,count(*) AS n FROM items WHERE reason IS NOT NULL GROUP BY ALL ORDER BY ALL"""),
    }

    def pairs(query):
        return set(con.execute(query).fetchall())

    sam = pairs("SELECT child,parent FROM sam WHERE is_current AND NOT conflict")
    candidates = pairs("""SELECT child_id,parent_id FROM edges WHERE child_id IS NOT NULL AND parent_id IS NOT NULL
                          AND nonfund AND reported AND live_endpoints AND account_evidence""")
    results['graph'] = {
        'all_sam': cycles(pairs("SELECT child,parent FROM sam")),
        'usable_sam': cycles(sam),
        'gleif_reports': cycles(pairs("SELECT child,parent FROM edges WHERE reported")),
        'account_pairs': len(candidates),
        'incremental': len(candidates - sam),
        'combined': cycles(sam | candidates),
    }
    results['graph']['current_sam'] = cycles(pairs("SELECT child,parent FROM sam WHERE is_current"))
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--public-dir', required=True, type=Path)
    parser.add_argument('--raw-root', required=True, type=Path)
    args = parser.parse_args()
    limits = {'threads': 2, 'memory_limit': '1GB', 'max_temp_directory_size': '1550MB'}
    with tempfile.TemporaryDirectory() as temp:
        with duckdb.connect(str(Path(temp) / 'scope.duckdb'), config=limits) as con:
            con.execute("SET timezone='UTC'")
            lock = load(con, args.raw_root, args.public_dir)
            report = {'release_lock': lock, 'snapshot': '2026-12-04T08:00:00Z', **profile(con)}
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
