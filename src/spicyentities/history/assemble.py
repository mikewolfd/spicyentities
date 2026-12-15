"""Assemble one immutable lookup from explicitly selected private family receipts.

A profile association gives readers a way to find source records. It cannot
authorize a merge, a successor, a new alias, or historical attribution.
"""
import argparse
from contextlib import closing
from pathlib import Path
import re
import tempfile

from .. import label_hygiene
from .runner import FAMILIES, FORMAT, commit_json, connect, digest, lit, read_pinned, verify_part


def selections(root, pins, inputs_sha256):
    if set(pins) != set(FAMILIES):
        raise ValueError("Select each organization family exactly once")
    for family, (generation, sha) in sorted(pins.items()):
        if not re.fullmatch("[0-9a-f]{64}", generation):
            raise ValueError("Invalid history generation")
        folder = root / family / generation
        if folder.is_symlink() or not folder.resolve().is_relative_to(root.resolve()):
            raise ValueError("Nonlocal history family")
        receipt = read_pinned(folder / "parts.json", sha)
        if (receipt["format"] != FORMAT or receipt["fingerprint"] != generation
                or receipt["family"] != family or receipt["inputs_sha256"] != inputs_sha256
                or not receipt["parts"]):
            raise ValueError("Incompatible history generation")
        for module, expected in receipt["reader"].items():
            code = Path(__file__).with_name(module)
            if not code.exists():
                code = code.parent.parent / module
            if digest(code) != expected:
                raise ValueError(f"Reader changed for {family}: {module}")
        seen = set()
        for part in receipt["parts"]:
            if part["file"] in seen or part["fingerprint"] != generation:
                raise ValueError("Duplicate or mismatched partition")
            seen.add(part["file"])
            yield family, part, verify_part(folder, part)


def install_alias_guard(con):
    # Older releases contain aliases now excluded by the label importer.
    # Use its exact predicate at both index and detail time, leaving prior
    # source bytes and independently reported legal names intact.
    label_hygiene.install_label_hygiene_macros(con)
    # The shared SQL helper omits the short-label check done by the importer.
    con.execute("""CREATE OR REPLACE TEMP MACRO history_rejected_alias(s) AS
        (se_is_poison_org_label(s) OR length(se_norm_label(s)) <= 2)""")


def subjects(con, ids, education=()):
    install_alias_guard(con)
    con.execute("CREATE OR REPLACE TEMP TABLE reuse(source_id VARCHAR PRIMARY KEY)")
    if education:
        con.execute("""INSERT INTO reuse SELECT DISTINCT source_id FROM read_parquet(?)
              WHERE source_system='ipeds_unitid' AND role='unitid_reuse_candidate'""", [list(map(str,education))])
    # Keep EIN evidence accessible by its native number only.
    # Use only identifiers copied from the reviewed release after exclusions.
    con.execute(f"""CREATE OR REPLACE TEMP TABLE owners AS
        SELECT source_system, source_id, value AS org_id, valid_from, valid_through
        FROM read_parquet({lit(ids)}) WHERE kind='identifier' AND source_system<>'ein'
        UNION ALL
        SELECT DISTINCT 'spicyentities', value, value, NULL, NULL FROM read_parquet({lit(ids)})
        WHERE kind='identifier'""")
    if con.execute("""SELECT 1 FROM owners GROUP BY source_system, source_id
                      HAVING count(*)>1 OR count(org_id)=0 LIMIT 1""").fetchone():
        raise ValueError("Duplicate or missing profile owner")


def association_sql(table="facts"):
    """No inferred ownership in missing periods or across adjacent snapshots."""
    return f"""SELECT f.*, i.org_id AS profile_id,
        CASE WHEN f.kind='hold' OR starts_with(f.kind,'held_') OR starts_with(f.scope, 'held_')
               OR (f.source_system='ipeds_unitid' AND f.source_id IN (SELECT source_id FROM reuse))
             THEN 'held'
             WHEN CASE WHEN f.source_system='spicyentities' AND f.kind='alias'
                         AND f.role IN ('alias','short','matching_alias')
                       THEN history_rejected_alias(f.value) ELSE false END THEN 'held'
             WHEN CASE WHEN f.source_system='spicyentities' AND f.role IN ('alias','short','matching_alias','dba')
                       THEN se_is_federal_agency_collision_label(f.value,f.scope) ELSE false END THEN 'held'
             WHEN i.org_id IS NULL THEN 'source_only'
             WHEN f.source_system='spicyentities' THEN 'catalog'
             WHEN f.source_system NOT IN ('ein','lda_client','lda_registrant','ipeds_unitid')
              AND f.kind IN ('name','former_name','trade_name','legal_name','alias','address')
              AND f.event_id IS NULL AND f.relationship_type IS NULL
              AND f.valid_from IS NULL AND f.valid_through IS NULL
              AND f.observed_on IS NOT NULL AND i.valid_from IS NOT NULL
              AND i.valid_through IS NOT NULL AND f.observed_on>=i.valid_from
              AND coalesce(f.observed_through,f.observed_on)<=i.valid_through THEN 'dated_owner'
             ELSE 'identifier_only' END AS basis
        FROM {table} f LEFT JOIN owners i
          ON i.source_system=f.source_system AND i.source_id=f.source_id
          AND i.source_system<>'ein'"""


# Match the label importer's strip() semantics without touching original
# values, punctuation, word boundaries, distinct evidence keys or dates.
DISPLAY_SQL = r"""nullif(regexp_replace(
    CASE WHEN kind IN ('name','former_name','trade_name','alias','legal_name','operating_name')
              AND coalesce(scope,'') <> 'third_party' THEN value
         WHEN kind='event' THEN event_type
         WHEN kind='relationship' THEN relationship_type END,
    '^[\s\p{Z}\x0b\x1c-\x1f\x{85}]+|[\s\p{Z}\x0b\x1c-\x1f\x{85}]+$', '', 'g'), '')"""


def aggregate(con, family, path, target):
    con.execute(f"CREATE OR REPLACE TEMP VIEW facts AS FROM read_parquet({lit(path)})")
    con.execute("CREATE OR REPLACE TEMP VIEW linked_facts AS " + association_sql())
    totals = con.execute("""SELECT source_system,kind,basis,count(*),
          countif(observed_on IS NOT NULL), countif(valid_from IS NOT NULL OR valid_through IS NOT NULL),
          countif(raw_time IS NOT NULL), countif(address_line1 IS NOT NULL OR city IS NOT NULL),
          countif(event_id IS NOT NULL), countif(captured_at IS NOT NULL)
          FROM linked_facts GROUP BY ALL ORDER BY 1,2,3""").fetchall()
    # Keep non-name values, addresses and third-party claims in private partitions.
    # Each reported endpoint is counted once in the coverage report. An opposite
    # endpoint adds a profile lookup only, never another supporting source record.
    con.execute(f"""COPY (
        WITH visible AS (
          SELECT profile_id AS org_id, source_system, source_id, kind, role, basis,
                 {DISPLAY_SQL} AS display_value,
                 observed_on,observed_through
          FROM linked_facts WHERE profile_id IS NOT NULL AND basis <> 'held'
          UNION ALL
          SELECT i.org_id,i.source_system,i.source_id,'relationship','object','identifier_only',
                 f.relationship_type, f.observed_on,f.observed_through
          FROM linked_facts f JOIN owners i ON f.object_system=i.source_system AND f.object_id=i.source_id
          WHERE f.relationship_type IS NOT NULL AND f.basis<>'held'
        )
        SELECT org_id, {lit(family)} AS family, source_system,source_id,kind,role,display_value,basis,
               min(observed_on) AS first_observed,
               max(coalesce(observed_through, observed_on)) AS last_observed, count(*) AS reports
        FROM visible GROUP BY ALL
      ) TO {lit(target)} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)""")
    return totals


def assemble(root: Path, inputs_sha256: str, pins: dict, target: Path):
    if target.parent != root or target.name != "history.json":
        raise ValueError("Use a fresh history.json in the partition root")
    index = root / "index.parquet"
    if target.exists():
        raise FileExistsError("History generation already sealed")
    selected = list(selections(root, pins, inputs_sha256))
    ids, = [p for f, _, p in selected if f == "registry" and p.name == "identifiers.parquet"]
    counts, total = [], 0
    with tempfile.TemporaryDirectory(dir=root) as work, closing(connect(Path(work)/"spill", 2, "3200MB")) as con:
        subjects(con, ids, [p for family,_,p in selected if family=="education"])
        for seq, (family, part, path) in enumerate(selected):
            temp = Path(work) / f"groups{seq}.parquet"
            result = aggregate(con, family, path, temp)
            if sum(row[3] for row in result) != part["rows"]:
                raise ValueError(f"Unbalanced profile join {path.name}")
            counts.extend((family, path.name, *r) for r in result)
            total += part["rows"]
            print(f"{seq+1}/{len(selected)} {family} {path.name} {total:,}", flush=True)
        stage = Path(work)/"staged.parquet"
        con.execute(f"""COPY (
          WITH grouped AS (
            SELECT org_id,family,source_system,source_id,kind,role,display_value,basis,
                 min(first_observed) AS first_observed,max(last_observed) AS last_observed,sum(reports)::BIGINT AS reports
              FROM read_parquet({lit(str(Path(work)/'groups*.parquet'))}) GROUP BY ALL
          )
          SELECT sha256(to_json([org_id,family,source_system,source_id,kind,role,display_value,basis])) AS history_id, *
            FROM grouped ORDER BY org_id, family, history_id
          ) TO {lit(stage)} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)""")
        n, different, orgs, bad = con.execute("""SELECT count(*),count(DISTINCT history_id),count(DISTINCT org_id),
                 countif(reports<1 OR org_id IS NULL OR (first_observed>last_observed))
              FROM read_parquet(?)""", [str(stage)]).fetchone()
        if not n or n != different or bad:
            raise ValueError("Incomplete or invalid profile index")
        stage.replace(index)
    coverage = root / "coverage.json"
    commit_json(coverage, {"columns": ["family", "file", "system", "kind", "basis", "facts", "observed",
                                          "effective", "raw_time", "address", "event", "captured"],
                           "data": counts, "total": total, "profiles": orgs})
    bundle = {"format": FORMAT, "coverage": "local_sources", "inputs_sha256": inputs_sha256,
              "families": {key: {"fingerprint": fp, "sha256": sha} for key, (fp, sha) in pins.items()},
              "index": {"file": index.name, "rows": n, "sha256": digest(index)},
              "coverage_sha256": digest(coverage), "assembler_sha256": digest(Path(__file__)),
              "label_hygiene_sha256": digest(label_hygiene.__file__)}
    commit_json(target, bundle)
    print(target, digest(target), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--inputs-sha256", required=True)
    parser.add_argument("--family", nargs=3, action="append", metavar=("NAME","GENERATION","SHA256"), required=True)
    args = parser.parse_args()
    pins = {k:(fp,sha) for k,fp,sha in args.family}
    if len(pins) != len(args.family):
        parser.error("Repeated family")
    assemble(args.root,args.inputs_sha256,pins,args.root / "history.json")


if __name__ == "__main__":
    main()
