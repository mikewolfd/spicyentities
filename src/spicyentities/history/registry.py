"""Preserve explicitly approved catalog episodes without following current redirects."""
from pathlib import Path
from .runner import lit

TABLES = ("organizations", "entity-labels", "entity-lifecycle-events", "entity-relationships",
          "entity-identifiers", "entity-redirects", "identifier-attributes")


def select_inputs(files):
    from . import sam
    return [r for r in files if r["group"] == "reviewed" and Path(r["path"]).stem in TABLES] + sam.select_inputs(files)


def partitions(con, files):
    from .sam import denied_ueis
    import pyarrow as pa
    denied = denied_ueis(files)
    con.register("history_denied", pa.table({"uei": pa.array(sorted(denied), type=pa.string())}))
    files = [f for f in files if f["group"] == "reviewed"]
    tables = {Path(f["path"]).stem: f for f in files}
    if set(tables) != set(TABLES) or len(tables) != len(files):
        raise ValueError("Require one complete reviewed registry version")
    for name, row in tables.items():
        con.execute(f"CREATE TEMP VIEW {name.replace('-', '_')} AS FROM read_parquet({lit(row['path'])})")
    con.execute("""CREATE TEMP VIEW orgs AS
        SELECT org_id, org_kind FROM organizations WHERE audience='publishable' AND status <> 'withdrawn'
        AND org_id NOT IN (SELECT org_id FROM entity_identifiers i JOIN history_denied d
          ON i.source_system='sam' AND i.source_identifier=d.uei WHERE org_id IS NOT NULL)""")

    def meta(name, key, *, episode=False):
        item = tables[name]
        key = f"({key})::VARCHAR"
        src = "asserted_by" if episode else "'spicyentities'"
        locator = "evidence_locator" if episode else f"'linked/{name}#' || {key}"
        return f"""{src} AS source, {lit(item['version'])} AS source_version,
          {lit(item['sha256'])} AS source_sha256, 'linked/{name}' AS source_path,
          {key} AS record_id, {locator} AS locator"""

    # Keep ID periods distinct from names. A display name with no dates is an
    # observation from this catalog, never an assertion about a past year.
    yield "labels", f"""SELECT {meta('entity-labels', "sha256(to_json([entity_id,label_kind,label,tenure::varchar]))")},
        'spicyentities' AS source_system, entity_id AS source_id,
        CASE label_kind WHEN 'former' THEN 'former_name' WHEN 'dba' THEN 'trade_name'
             WHEN 'canonical' THEN 'name' ELSE 'alias' END AS kind,
        label_kind AS role, label AS value, org_kind AS scope,
        'catalog_label' AS date_basis, valid_from, valid_through,
        CASE WHEN valid_from IS NULL AND valid_through IS NULL THEN 'unknown'
             WHEN org_kind='postsecondary_institution' THEN 'year' ELSE 'day' END AS precision
        FROM entity_labels JOIN orgs ON org_id=entity_id WHERE entity_kind='organization'"""
    yield "events", f"""SELECT {meta('entity-lifecycle-events','event_id')},
        'spicyentities' AS source_system, p.id AS source_id, 'event' AS kind, org_kind AS scope,
        'lifecycle' AS role, event_id, event_kind AS event_type, 'catalog_decision' AS event_status,
        p.part AS participant_role, effective_on AS valid_from, effective_on AS valid_through,
        CASE WHEN org_kind='postsecondary_institution' THEN 'year' ELSE 'day' END AS precision,
        'catalog_event' AS date_basis
        FROM entity_lifecycle_events, LATERAL (VALUES (entity_id,'subject'),(related_entity_id,'counterpart')) AS p(id,part)
        JOIN orgs ON org_id=p.id WHERE entity_kind='organization'"""
    # Preserve even internal authorized organization episodes in the local
    # evidence layer. Do not copy personal endpoints or freetext role details.
    yield "episodes", f"""SELECT {meta('entity-relationships','relationship_id', episode=True)},
        subject_system AS source_system, subject_identifier AS source_id, 'relationship' AS kind,
        'subject' AS role, relationship_type, object_system, object_identifier AS object_id,
        relationship_id AS episode_anchor, validity_basis AS date_basis, method_version,
        first_observed_on AS observed_on, last_observed_on AS observed_through,
        CASE WHEN validity_basis='stated' THEN valid_from END AS valid_from,
        CASE WHEN validity_basis='stated' THEN valid_through END AS valid_through,
        concat_ws('/',valid_from,valid_through) AS raw_time, 'organization' AS scope,
        CASE WHEN validity_basis='cycle' THEN 'cycle' WHEN validity_basis='filing_period' THEN 'period'
             ELSE 'day' END AS precision
        FROM entity_relationships WHERE subject_kind='organization' AND object_kind='organization'
        AND (subject_system<>'sam' OR subject_identifier NOT IN (SELECT uei FROM history_denied))
        AND (object_system<>'sam' OR object_identifier NOT IN (SELECT uei FROM history_denied))"""
    yield "identifiers", f"""SELECT {meta('entity-identifiers',"source_system||':'||source_identifier")},
        source_system, source_identifier AS source_id, 'identifier' AS kind,
        CASE WHEN is_primary THEN 'primary' ELSE 'additional' END AS role,
        'catalog_identifier' AS date_basis, i.org_id AS value, valid_from, valid_through,
        CASE WHEN valid_from IS NULL AND valid_through IS NULL THEN 'unknown' ELSE 'day' END AS precision
        FROM entity_identifiers i JOIN orgs USING(org_id) WHERE entity_kind='organization'"""
    yield "redirects", f"""SELECT {meta('entity-redirects','superseded_id')},
        'spicyentities' AS source_system, superseded_id AS source_id, 'redirect' AS kind,
        reason AS role, current_id AS value, since AS valid_from, 'catalog_redirect' AS date_basis,
        'day' AS precision FROM entity_redirects JOIN orgs ON org_id=superseded_id
        WHERE entity_kind='organization' AND current_id IN (SELECT org_id FROM orgs)"""
    yield "attributes", f"""SELECT {meta('identifier-attributes',"sha256(to_json([a.source_system,a.source_identifier,attribute,value]))")},
        a.source_system, a.source_identifier AS source_id, 'attribute' AS kind,
        attribute AS role, value, a.valid_from, a.valid_through, 'catalog_attribute' AS date_basis
        FROM identifier_attributes a JOIN entity_identifiers i USING(entity_kind,source_system,source_identifier)
        JOIN orgs o USING(org_id) WHERE a.entity_kind='organization'"""
