"""Dated, local retrieval evidence for reviewed former names.

Keep each report and its period. Neither a lobbying client nor a committee
can grant an identifier, change legal tenure or authorize participation.
"""
from __future__ import annotations

import re
from datetime import date
from pathlib import Path

import pyarrow as pa

from spicyentities import build
from spicyentities.guards import FEC_FILER_KINDS
from spicyentities.history import runner
from spicyentities.names import normalize_name, normalized_sql


def sources(config, con):
    history = Path(config["history"])
    selected = runner.read_pinned(history, config["history_sha256"])
    inventory = runner.inputs(Path(config["inputs"]), selected["inputs_sha256"])
    hashes = {}
    for alias, group, filename in (
        ("filings", "RL0", "lobbying_filings.parquet"),
        ("clients", "P4", "lobbying_clients.parquet"),
        ("cycles", "P4", "fec_committee_history.parquet"),
    ):
        item, = (i for i in inventory if i["group"] == group and Path(i["path"]).name == filename)
        runner.verify_files([item])
        con.read_parquet(item["path"]).create_view(alias)
        hashes[alias] = item["sha256"]
    family = selected["families"]["irs"]
    root = history.parent / "irs" / family["fingerprint"]
    parts = runner.read_pinned(root / "parts.json", family["sha256"])
    if parts["inputs_sha256"] != selected["inputs_sha256"]:
        raise ValueError("Unrelated tax return inventory")
    con.read_parquet([str(runner.verify_part(root, part)) for part in parts["parts"]]).create_view("tax")
    return hashes


def mailbox_returns(reviewed):
    """Some own returns append a private mailbox to the organization's name."""
    for row in reviewed:
        if row["internal"] or not row["ein"]:
            continue
        former = {normalize_name(name) for kind, name, _, _ in row["labels"] if kind == "former"}
        for filing in row.get("returns", []):
            raw = filing["name"]
            match = re.fullmatch(r"(.+?)\s+PMB\s*#\s*\d+", raw.strip(), flags=re.I)
            if not match or not filing["period_begin"] or not filing["period_end"]:
                continue
            name = normalize_name(match[1])
            if name in former and name == normalize_name(row["roster"]["name"]) and filing["ein"] == row["ein"]:
                yield dict(ein=row["ein"], spelling=name, raw_name=raw, locator=filing["filing_id"],
                           corroboration=filing["member_sha256"], period_start=date.fromisoformat(filing["period_begin"]),
                           period_end=date.fromisoformat(filing["period_end"]))


def prepare(con, reviewed):
    names = pa.Table.from_pylist([
        {"ein": row["ein"], "label": name}
        for row in reviewed if not row["internal"] and row["ein"]
        for kind, name, _, _ in row["labels"] if kind == "former"
    ], schema=pa.schema([("ein", pa.string()), ("label", pa.string())]))
    con.register("reviewed_names", names)
    con.register("mailboxes", pa.Table.from_pylist(list(mailbox_returns(reviewed)), schema=pa.schema([
        ("ein", pa.string()), ("spelling", pa.string()), ("raw_name", pa.string()), ("locator", pa.string()),
        ("corroboration", pa.string()), ("period_start", pa.date32()), ("period_end", pa.date32())])))
    key = normalized_sql("replace(z,'&',' and ')")
    # Source spellings include both "oil pipe lines" and "oil pipelines".
    key = f"replace({key}, 'oil pipe lines', 'oil pipelines')"
    con.execute(f"""
        CREATE TEMP MACRO core(z) AS regexp_replace(regexp_replace(
            regexp_replace({key}, '(^| )(ass n|assn|assoc)($| )', '\\1association\\3', 'g'),
            '^the ', ''), '( (incorporated|inc|corp|corporation|llc|l l c|ltd))+$', '');
        CREATE TEMP TABLE former AS
          SELECT DISTINCT n.ein, o.org_id, n.label, core(n.label) AS k, core(o.canonical_name) AS latest, o.state
          FROM reviewed_names n JOIN ids i ON i.source_system='ein' AND i.source_identifier=n.ein
          JOIN orgs o ON o.org_id=i.org_id JOIN labels l ON l.entity_id=o.org_id AND l.label=n.label
          WHERE l.entity_kind='organization' AND l.label_kind='former'
            AND l.valid_from IS NOT NULL AND l.valid_through IS NOT NULL
            AND o.audience='publishable' AND o.status='active';
        CREATE TEMP TABLE conflicts AS
          SELECT DISTINCT f.org_id, f.label, 'multiple_filers' AS reason
          FROM former f JOIN tax t ON f.k=core(t.value) AND f.ein<>t.source_id
          WHERE t.source_system='ein' AND t.kind='name' AND t.role IN ('roster_organization','filer')
          UNION
          SELECT DISTINCT f.org_id, f.label, 'other_owner'
          FROM former f JOIN labels l ON f.k=core(l.label) AND l.entity_id<>f.org_id
          JOIN orgs o ON o.org_id=l.entity_id
          WHERE l.entity_kind='organization' AND o.status='active' AND o.org_kind NOT IN {FEC_FILER_KINDS};
    """)


def observations(con):
    con.execute(r"""
        -- Only a connected organization's own old and new names on the same
        -- committee qualify. A committee name alone is never a lookup key.
        CREATE TEMP TABLE connected AS
          SELECT committee_id, cycle::INT AS yr, connected_organization_name AS raw_name,
                 core(regexp_replace(connected_organization_name,
                     '(?i)(/small business committee| small business committee pac \(ema sbc pac\)| political action committee \(''gma pac''\)|,? pac)$','')) AS k
          FROM cycles WHERE connected_organization_name IS NOT NULL;
        CREATE TEMP TABLE election AS
          SELECT f.org_id, f.label, f.k, 'connected_organization' AS basis, c.raw_name,
                 c.committee_id || '/' || c.yr AS locator,
                 min(n.committee_id || '/' || n.yr) AS corroboration,
                 make_date(c.yr-1,1,1) AS period_start, make_date(c.yr,12,31) AS period_end
          FROM connected c JOIN former f USING (k)
          JOIN connected n ON n.committee_id=c.committee_id AND n.k=f.latest AND n.yr>c.yr
          WHERE c.yr % 2=0 AND f.k<>f.latest
          GROUP BY ALL;
        -- A profile can be updated retrospectively. Preserve the role, spelling
        -- and report boundaries instead of treating it as a dated legal event.
        CREATE TEMP TABLE lobbying AS
          WITH reports AS (
            SELECT filing_uuid, client_id, registrant_id, client_name AS raw_name, core(client_name) AS spelling,
                   core(registrant_name)=core(client_name) AS self_named,
                   regexp_replace(spelling,'^.* (fka|pka|formerly known as) ', '') AS old_key,
                   core(regexp_replace(spelling,' (fka|pka|formerly known as) .*$','')) AS current_key,
                   filing_year::INT AS yr, filing_period, termination_date::DATE AS ended,
                   CASE filing_period WHEN 'first_quarter' THEN 1 WHEN 'second_quarter' THEN 4
                     WHEN 'third_quarter' THEN 7 WHEN 'fourth_quarter' THEN 10
                     WHEN 'mid_year' THEN 1 WHEN 'year_end' THEN 7 END AS mo
            FROM filings WHERE filing_type NOT IN ('RR', 'RA') AND client_name IS NOT NULL
          ), target_reports AS MATERIALIZED (
            SELECT * FROM reports WHERE spelling IN (SELECT k FROM former)
              OR (spelling<>old_key AND current_key IN (SELECT latest FROM former))
          ), candidates AS (
            SELECT f.*, r.*, c.state AS client_state,
                   make_date(r.yr, r.mo, 1) AS period_start,
                   least(r.ended, (period_start + CASE WHEN filing_period IN ('mid_year','year_end')
                        THEN INTERVAL 6 MONTH ELSE INTERVAL 3 MONTH END - INTERVAL 1 DAY)::DATE) AS period_end
            FROM target_reports r JOIN clients c USING (client_id,registrant_id)
            JOIN former f ON (r.spelling=f.k OR (r.current_key=f.latest AND r.spelling<>r.old_key AND (
                r.old_key=f.k OR
                -- The source truncates client names at 80 characters. Require the
                -- full current name, state and a unique prefix within that owner.
                (length(r.raw_name)=80 AND length(r.old_key)>=16 AND f.state=c.state
                 AND starts_with(f.k, r.old_key))
            )))
            WHERE r.mo IS NOT NULL AND (r.old_key=f.k OR NOT EXISTS (
              SELECT 1 FROM former other WHERE other.latest=f.latest
                AND starts_with(other.k,r.old_key) AND (other.org_id<>f.org_id OR other.k<>f.k)))
          )
          SELECT DISTINCT org_id, label, k, CASE
              WHEN old_key<>k THEN 'truncated_former_client'
              WHEN spelling<>k THEN 'explicit_former_client'
              WHEN self_named AND EXISTS (
                SELECT 1 FROM candidates x WHERE x.org_id=c.org_id AND x.label=c.label
                AND x.spelling<>x.k AND x.old_key=x.k AND x.state=x.client_state
              ) THEN 'self_report_with_rename'
              WHEN state=client_state THEN 'client_region'
              WHEN EXISTS (SELECT 1 FROM election e WHERE e.org_id=c.org_id AND e.label=c.label)
                THEN 'client_confirmed_by_cycle'
              ELSE 'unconfirmed_region' END AS basis,
              raw_name, filing_uuid AS locator, registrant_id || '/' || client_id AS corroboration,
              period_start, period_end
          FROM candidates c;
        -- Both spellings must independently be reviewed former names of this owner.
        -- Use the other spelling's actual filing period, without crossing gaps.
        CREATE TEMP TABLE variants AS
          SELECT DISTINCT a.org_id, a.label, a.k, 'same_filer_variant' AS basis, b.label AS raw_name,
                 a.org_id || '/' || b.label || '/' || l.tenure AS locator, a.ein AS corroboration,
                 l.valid_from AS period_start, l.valid_through AS period_end
          FROM former a JOIN former b USING (org_id,k) JOIN labels l ON l.entity_id=b.org_id AND l.label=b.label
          WHERE a.label<>b.label AND l.label_kind='former' AND l.valid_from IS NOT NULL AND l.valid_through IS NOT NULL
          UNION ALL
          SELECT DISTINCT a.org_id, a.label, a.k, 'own_filing_mailbox', m.raw_name,
                 m.locator, m.corroboration, m.period_start, m.period_end
          FROM former a JOIN mailboxes m ON m.ein=a.ein AND core(m.spelling)=a.k;
    """)


def collect(config, release, out: Path, reviewed: list[dict]) -> dict:
    with runner.connect(out / "scratch", threads=4, memory="3GB") as con:
        hashes = sources(config, con)
        for alias, name in (("ids", "entity-identifiers"), ("orgs", "organizations"), ("labels", "entity-labels")):
            con.read_parquet(str(release.data_dir / "tables/linked" / (name + ".parquet"))).create_view(alias)
        prepare(con, reviewed)
        observations(con)
        cutoff = date.fromisoformat(build.SEED_OBSERVED_AT[:10])
        con.execute("""
            CREATE TEMP TABLE findings AS
            SELECT DISTINCT r.*, ? AS catalog_lock,
                   CASE WHEN basis='connected_organization' THEN ? WHEN basis='same_filer_variant' THEN ?
                        WHEN basis='own_filing_mailbox' THEN replace(corroboration,'sha256:','')
                        ELSE ? END AS source_sha256,
                   CASE WHEN basis NOT IN ('connected_organization','same_filer_variant','own_filing_mailbox') THEN ? END AS profile_sha256,
                   CASE WHEN reason IS NOT NULL THEN reason
                     WHEN basis='unconfirmed_region' THEN basis
                     WHEN period_start IS NULL OR period_end IS NULL OR period_end<period_start
                       OR period_end>=? THEN 'outside_period' END AS held
            FROM (FROM election UNION ALL FROM lobbying UNION ALL FROM variants) r LEFT JOIN conflicts USING(org_id,label)
        """, [release.lock_sha256, hashes["cycles"], runner.digest(release.data_dir / "tables/linked/entity-labels.parquet"),
              hashes["filings"], hashes["clients"], cutoff])
        for name, condition in (("reported-periods", "held IS NULL"), ("held-periods", "held IS NOT NULL")):
            con.execute(f"COPY (SELECT * FROM findings WHERE {condition} ORDER BY ALL) TO ? "
                        "(FORMAT parquet, COMPRESSION zstd)", [str(out / (name + ".parquet"))])
        totals = con.execute("""SELECT count(*),count(DISTINCT org_id),count(DISTINCT (org_id,label,period_start,period_end))
                                FROM findings WHERE held IS NULL""").fetchone()
        receipt = dict(reports=totals[0], organizations=totals[1], periods=totals[2], sources=hashes,
                       held=dict(con.execute("SELECT held,count(*) FROM findings WHERE held IS NOT NULL GROUP BY 1").fetchall()))
        runner.commit_json(out / "periods.json", receipt)
        return receipt
