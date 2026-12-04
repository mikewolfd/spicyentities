"""Identity guards: closed value lists and ODCS SQL quality rules the seed build enforces.

The linked layer is supplied, not derived, so its rules ride as ODCS object
quality on recipe outputs that read it: `answers/entity-resolution` carries the
identity guards and each crosswalk carries the rule that its identifier
columns agree with `linked/entity-identifiers`. The seed build compiles them to
DocSpec zero-counters (`ddk.odcs_sql_counters`) and refuses to select a
release when any counter is not zero. Each rule reads the recipe's own input
tables by their SQL names.

Merge semantics follow the W4 verdict (nomenklatura Resolver ideas, our own
tables): merges come only from current positive judgements and redirects,
joined by a closure over entities; an `unsure` never connects; a current
negative whose two sides land in one closure component refuses the release, as
do two distinct values of a `once_per_entity` scheme in one component.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

from refspec.spicyentities.definitions import definition_path

ENTITY_KINDS = ("person", "organization")
STATUSES = ("active", "merged", "split", "duplicate", "withdrawn", "inactive")
CURRENT_STATUSES = ("active", "inactive")
REDIRECT_REASONS = ("merged", "duplicate")
AUDIENCES = ("publishable", "internal_evidence_only")
JUDGEMENTS = ("positive", "negative", "unsure")
# RefSpec docs/decisions.md REF-035 evidence tiers, E1 (publisher owns both
# vocabularies) through E5 (graph closure).
EVIDENCE_GRADES = ("E1", "E2", "E3", "E4", "E5")
LABEL_KINDS = ("canonical", "dba", "former", "short")
LIFECYCLE_EVENT_KINDS = ("renamed", "merged", "split", "duplicate", "withdrawn", "deactivated", "reactivated")
METHOD_VERSION_PATTERN = r"^[a-z0-9][a-z0-9_.:-]*@[0-9A-Za-z][0-9A-Za-z_.+-]*$"

# Identifier systems in linked/entity-identifiers, with the RefSpec definition
# that governs each value (federal_agencies is the Federal Register slug, which
# has no shared definition) and the L1 record each value resolves to.
SYSTEM_DEFINITIONS: Mapping[str, str | None] = {
    "bioguide": "bioguide-id",
    "fjc": "fjc-nid",
    "fec_candidate": "fec-candidate-id",
    "nppes": "npi",
    "sam": "uei",
    "sec": "sec-cik",
    "ein": "ein",
    "fec_committee": "fec-committee-id",
    "lda_registrant": "lda-registrant-id",
    "lda_client": "lda-client-id",
    "regulations_gov_agency": "regulations-gov-agency-code",
    "federal_agencies": None,
}
SYSTEM_SOURCES: Mapping[str, tuple[str, str]] = {
    "bioguide": ("bioguide-members-ref", "bioguide_id"),
    "fjc": ("fjc-judges-ref", "fjc_nid"),
    "fec_candidate": ("fec-candidates-ref", "candidate_id"),
    "nppes": ("nppes-providers-ref", "npi"),
    "sam": ("sam-entities-ref", "uei"),
    "sec": ("sec-issuers-ref", "cik"),
    "ein": ("irs-exempt-organizations-ref", "ein"),
    "fec_committee": ("fec-committees-ref", "committee_id"),
    "lda_registrant": ("lda-registrants-ref", "registrant_id"),
    "lda_client": ("lda-clients-ref", "client_id"),
    "regulations_gov_agency": ("federal-agencies", "agency_code"),
    "federal_agencies": ("federal-agencies", "agency_id"),
}
# The EIN definition's usageNote: shared across related filers (a sponsor and its
# PAC); a crosswalk attribute, never a merge key.
NON_MERGE_KEY_SYSTEMS = ("ein",)


def definition_multiplicity(stem: str) -> str | None:
    """The refspec-vendor `multiplicity` custom property of an installed definition."""
    definition = json.loads(definition_path(stem).read_bytes())
    values = [prop["value"] for prop in definition.get("customProperties", ())
              if prop.get("vendor") == "refspec" and prop.get("property") == "multiplicity"]
    return values[0] if values else None


def once_per_entity_systems() -> tuple[str, ...]:
    """Identifier systems whose RefSpec definition allows one value per entity."""
    return tuple(sorted(system for system, stem in SYSTEM_DEFINITIONS.items()
                        if stem is not None and definition_multiplicity(stem) == "once_per_entity"))


def _in(values: Sequence[str]) -> str:
    return ", ".join("'" + value.replace("'", "''") + "'" for value in values)


def _rule(name: str, description: str, query: str) -> dict[str, Any]:
    return {"name": name, "description": description, "type": "sql", "query": query.strip(), "mustBe": 0}


# Each identifier resolves to one entity; positive judgements and redirects join
# entities into closure components; `rep` names a node's component.
_COMPONENTS = f"""
WITH RECURSIVE
idx AS (
  SELECT entity_kind, source_system, source_identifier, COALESCE(person_id, org_id) AS entity_id
  FROM entity_identifiers
),
cur AS (SELECT * FROM entity_judgements WHERE retracted_at IS NULL),
pos AS (
  SELECT l.entity_id AS a, r.entity_id AS b
  FROM cur AS j
  JOIN idx AS l ON l.entity_kind = j.entity_kind AND l.source_system = j.left_source_system
    AND l.source_identifier = j.left_source_identifier
  JOIN idx AS r ON r.entity_kind = j.entity_kind AND r.source_system = j.right_source_system
    AND r.source_identifier = j.right_source_identifier
  WHERE j.judgement = 'positive' AND l.entity_id <> r.entity_id
  UNION ALL
  SELECT superseded_id AS a, current_id AS b FROM entity_redirects
),
edge AS (SELECT a, b FROM pos UNION SELECT b AS a, a AS b FROM pos),
reach(a, b) AS (
  SELECT a, b FROM edge
  UNION
  SELECT reach.a, edge.b FROM reach JOIN edge ON reach.b = edge.a
),
comp AS (SELECT a AS entity_id, MIN(b) AS rep FROM reach GROUP BY a),
node AS (
  SELECT idx.entity_kind, idx.source_system, idx.source_identifier,
    CASE WHEN comp.rep IS NULL OR idx.entity_id < comp.rep THEN idx.entity_id ELSE comp.rep END AS rep
  FROM idx LEFT JOIN comp ON comp.entity_id = idx.entity_id
)
"""

_SPINE = """
spine AS (
  SELECT 'person' AS entity_kind, person_id AS entity_id, status, canonical_name FROM people
  UNION ALL
  SELECT 'organization' AS entity_kind, org_id AS entity_id, status, canonical_name FROM organizations
)
"""

_PAIR_KEYS = ("entity_kind", "left_source_system", "left_source_identifier",
              "right_source_system", "right_source_identifier")

# Primary keys of the supplied linked tables, by SQL input name.
LINKED_PRIMARY_KEYS: Mapping[str, tuple[str, ...]] = {
    "people": ("person_id",),
    "organizations": ("org_id",),
    "entity_identifiers": ("entity_kind", "source_system", "source_identifier"),
    "entity_judgements": ("judgement_id",),
    "entity_redirects": ("superseded_id",),
    "entity_labels": ("entity_id", "label_kind", "label"),
    "entity_lifecycle_events": ("event_id",),
}

CLOSED_LISTS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("people", "status", STATUSES),
    ("people", "audience", AUDIENCES),
    ("organizations", "status", STATUSES),
    ("organizations", "audience", AUDIENCES),
    ("entity_identifiers", "entity_kind", ENTITY_KINDS),
    ("entity_identifiers", "source_system", tuple(SYSTEM_DEFINITIONS)),
    ("entity_judgements", "entity_kind", ENTITY_KINDS),
    ("entity_judgements", "judgement", JUDGEMENTS),
    ("entity_judgements", "evidence_grade", EVIDENCE_GRADES),
    ("entity_judgements", "audience", AUDIENCES),
    ("entity_judgements", "left_source_system", tuple(SYSTEM_DEFINITIONS)),
    ("entity_judgements", "right_source_system", tuple(SYSTEM_DEFINITIONS)),
    ("entity_redirects", "entity_kind", ENTITY_KINDS),
    ("entity_redirects", "reason", REDIRECT_REASONS),
    ("entity_labels", "entity_kind", ENTITY_KINDS),
    ("entity_labels", "label_kind", LABEL_KINDS),
    ("entity_lifecycle_events", "entity_kind", ENTITY_KINDS),
    ("entity_lifecycle_events", "event_kind", LIFECYCLE_EVENT_KINDS),
)


def entity_resolution_guards() -> list[dict[str, Any]]:
    """The identity guards, as ODCS SQL quality rules on answers/entity-resolution."""
    once = once_per_entity_systems()
    rules: list[dict[str, Any]] = []

    # (1) Merge refusal.
    rules.append(_rule(
        "guard:merge-across-negative-judgement",
        "No current negative judgement may join two identifiers that positive judgements, redirects or the index place in one entity.",
        _COMPONENTS + """
SELECT COUNT(*) AS violations
FROM cur AS j
JOIN node AS l ON l.entity_kind = j.entity_kind AND l.source_system = j.left_source_system
  AND l.source_identifier = j.left_source_identifier
JOIN node AS r ON r.entity_kind = j.entity_kind AND r.source_system = j.right_source_system
  AND r.source_identifier = j.right_source_identifier
WHERE j.judgement = 'negative' AND l.rep = r.rep
""",
    ))
    rules.append(_rule(
        "guard:merge-gives-two-once-per-entity-values",
        f"No entity, after merges, may hold two values of a once_per_entity scheme ({', '.join(once)}; read from the RefSpec definitions' multiplicity).",
        _COMPONENTS + f"""
SELECT COUNT(*) AS violations FROM (
  SELECT rep, entity_kind, source_system FROM node
  WHERE source_system IN ({_in(once)})
  GROUP BY rep, entity_kind, source_system
  HAVING COUNT(DISTINCT source_identifier) > 1
) AS clash
""",
    ))
    rules.append(_rule(
        "guard:non-merge-key-positive",
        f"No current positive judgement may equate an identifier of a non-merge-key system ({', '.join(NON_MERGE_KEY_SYSTEMS)}).",
        f"""
SELECT COUNT(*) AS violations FROM entity_judgements
WHERE retracted_at IS NULL AND judgement = 'positive'
  AND (left_source_system IN ({_in(NON_MERGE_KEY_SYSTEMS)}) OR right_source_system IN ({_in(NON_MERGE_KEY_SYSTEMS)}))
""",
    ))
    rules.append(_rule(
        "guard:positive-judgement-applied",
        "Both sides of a current positive judgement resolve, after one redirect hop, to the same current entity.",
        """
WITH idx AS (
  SELECT i.entity_kind, i.source_system, i.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM entity_identifiers AS i
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
)
SELECT COUNT(*) AS violations
FROM entity_judgements AS j
LEFT JOIN idx AS l ON l.entity_kind = j.entity_kind AND l.source_system = j.left_source_system
  AND l.source_identifier = j.left_source_identifier
LEFT JOIN idx AS r ON r.entity_kind = j.entity_kind AND r.source_system = j.right_source_system
  AND r.source_identifier = j.right_source_identifier
WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
  AND (l.entity_id IS NULL OR r.entity_id IS NULL OR l.entity_id <> r.entity_id)
""",
    ))

    # (2) Closed value lists and the method@version shape.
    for table, column, values in CLOSED_LISTS:
        rules.append(_rule(
            f"guard:closed-list:{table}.{column}",
            f"{table}.{column} takes only {', '.join(values)}.",
            f"SELECT COUNT(*) AS violations FROM {table} WHERE {column} IS NULL OR {column} NOT IN ({_in(values)})",
        ))
    rules.append(_rule(
        "guard:method-version-shape",
        "entity_judgements.method_version is method@version.",
        f"SELECT COUNT(*) AS violations FROM entity_judgements WHERE NOT regexp_like(method_version, '{METHOD_VERSION_PATTERN}')",
    ))

    # (3) entity_kind agrees with the populated id column and the id prefix.
    rules.append(_rule(
        "guard:entity-kind-id-column",
        "Person identifiers fill person_id only and organization identifiers org_id only; every entity_id carries its kind's prefix.",
        """
SELECT
  (SELECT COUNT(*) FROM entity_identifiers
   WHERE (entity_kind = 'person' AND (person_id IS NULL OR org_id IS NOT NULL))
      OR (entity_kind = 'organization' AND (org_id IS NULL OR person_id IS NOT NULL)))
  + (SELECT COUNT(*) FROM (
       SELECT entity_kind, entity_id FROM entity_labels
       UNION ALL SELECT entity_kind, entity_id FROM entity_lifecycle_events
       UNION ALL SELECT entity_kind, related_entity_id FROM entity_lifecycle_events WHERE related_entity_id IS NOT NULL
       UNION ALL SELECT entity_kind, superseded_id FROM entity_redirects
       UNION ALL SELECT entity_kind, current_id FROM entity_redirects
     ) AS ids
     WHERE NOT ((entity_kind = 'person' AND starts_with(entity_id, 'person:'))
             OR (entity_kind = 'organization' AND starts_with(entity_id, 'org:'))))
  AS violations
""",
    ))

    # (4) Date ordering.
    rules.append(_rule(
        "guard:date-order",
        "valid_from <= valid_through on identifiers and labels; created_at <= retracted_at on judgements.",
        """
SELECT
  (SELECT COUNT(*) FROM entity_identifiers WHERE valid_from > valid_through)
  + (SELECT COUNT(*) FROM entity_labels WHERE valid_from > valid_through)
  + (SELECT COUNT(*) FROM entity_judgements WHERE created_at > retracted_at)
  AS violations
""",
    ))

    # (5) Parent hierarchy is acyclic.
    rules.append(_rule(
        "guard:parent-cycle",
        "No organization is its own ancestor through parent_org_id.",
        """
WITH RECURSIVE up(org_id, ancestor) AS (
  SELECT org_id, parent_org_id FROM organizations WHERE parent_org_id IS NOT NULL
  UNION
  SELECT up.org_id, o.parent_org_id FROM up JOIN organizations AS o ON o.org_id = up.ancestor
  WHERE o.parent_org_id IS NOT NULL
)
SELECT COUNT(DISTINCT org_id) AS violations FROM up WHERE org_id = ancestor
""",
    ))

    # (6) Every identity reference resolves.
    rules.append(_rule(
        "guard:identity-targets-resolve",
        "Identifiers, labels, events, redirects and both judgement sides name existing entities or indexed identifiers.",
        "WITH " + _SPINE.strip() + """
SELECT
  (SELECT COUNT(*) FROM entity_identifiers AS i LEFT JOIN spine AS s
     ON s.entity_kind = i.entity_kind AND s.entity_id = COALESCE(i.person_id, i.org_id) WHERE s.entity_id IS NULL)
  + (SELECT COUNT(*) FROM (
       SELECT entity_kind, entity_id FROM entity_labels
       UNION ALL SELECT entity_kind, entity_id FROM entity_lifecycle_events
       UNION ALL SELECT entity_kind, related_entity_id FROM entity_lifecycle_events WHERE related_entity_id IS NOT NULL
       UNION ALL SELECT entity_kind, superseded_id FROM entity_redirects
       UNION ALL SELECT entity_kind, current_id FROM entity_redirects
     ) AS ref LEFT JOIN spine AS s ON s.entity_kind = ref.entity_kind AND s.entity_id = ref.entity_id
     WHERE s.entity_id IS NULL)
  + (SELECT COUNT(*) FROM (
       SELECT entity_kind, left_source_system AS source_system, left_source_identifier AS source_identifier
       FROM entity_judgements
       UNION ALL
       SELECT entity_kind, right_source_system, right_source_identifier FROM entity_judgements
     ) AS side LEFT JOIN entity_identifiers AS i ON i.entity_kind = side.entity_kind
       AND i.source_system = side.source_system AND i.source_identifier = side.source_identifier
     WHERE i.source_identifier IS NULL)
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:index-names-current-entities",
        "Identifiers resolve only to active or inactive entities; superseded entities answer through redirects.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM entity_identifiers AS i
JOIN spine AS s ON s.entity_kind = i.entity_kind AND s.entity_id = COALESCE(i.person_id, i.org_id)
WHERE s.status NOT IN ({_in(CURRENT_STATUSES)})
""",
    ))

    # (7) One current judgement per pair, stored in one direction.
    rules.append(_rule(
        "guard:one-current-judgement-per-pair",
        "At most one unretracted judgement per source-identifier pair.",
        f"""
SELECT COUNT(*) AS violations FROM (
  SELECT {', '.join(_PAIR_KEYS)} FROM entity_judgements WHERE retracted_at IS NULL
  GROUP BY {', '.join(_PAIR_KEYS)} HAVING COUNT(*) > 1
) AS dup
""",
    ))
    rules.append(_rule(
        "guard:judgement-pair-order",
        "A pair is stored once, left side ordered before right by (source_system, source_identifier).",
        """
SELECT COUNT(*) AS violations FROM entity_judgements
WHERE NOT (left_source_system < right_source_system
  OR (left_source_system = right_source_system AND left_source_identifier < right_source_identifier))
""",
    ))

    # (8) Redirects resolve in one hop and agree with status.
    rules.append(_rule(
        "guard:redirect-one-hop",
        "Every redirect lands on an active or inactive entity that is not itself redirected.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM entity_redirects AS r
LEFT JOIN spine AS s ON s.entity_kind = r.entity_kind AND s.entity_id = r.current_id
LEFT JOIN entity_redirects AS again ON again.superseded_id = r.current_id
WHERE again.superseded_id IS NOT NULL OR s.status IS NULL OR s.status NOT IN ({_in(CURRENT_STATUSES)})
""",
    ))
    rules.append(_rule(
        "guard:status-redirect-agreement",
        "Merged and duplicate entities have exactly one redirect, whose reason is their status; no other entity has one.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM spine AS s
LEFT JOIN (SELECT superseded_id, MIN(reason) AS reason, COUNT(*) AS n FROM entity_redirects GROUP BY superseded_id) AS r
  ON r.superseded_id = s.entity_id
WHERE (s.status IN ({_in(REDIRECT_REASONS)}) AND (r.n IS NULL OR r.n <> 1 OR r.reason <> s.status))
   OR (s.status NOT IN ({_in(REDIRECT_REASONS)}) AND r.n IS NOT NULL)
""",
    ))

    # Spine coherence: keys, labels, primary anchors, agency successions.
    for table, keys in LINKED_PRIMARY_KEYS.items():
        cols = ", ".join(keys)
        rules.append(_rule(
            f"guard:primary-key:{table}",
            f"{table} holds one row per ({cols}); for entity_identifiers this means each identifier has one owner.",
            f"SELECT COUNT(*) AS violations FROM (SELECT {cols} FROM {table} GROUP BY {cols} HAVING COUNT(*) > 1) AS dup",
        ))
    rules.append(_rule(
        "guard:canonical-label-agrees",
        "Each entity has exactly one current canonical label, equal to its canonical_name.",
        "WITH " + _SPINE.strip() + """
SELECT COUNT(*) AS violations FROM spine AS s
LEFT JOIN (
  SELECT entity_kind, entity_id, MIN(label) AS label, COUNT(*) AS n FROM entity_labels
  WHERE label_kind = 'canonical' AND valid_through IS NULL GROUP BY entity_kind, entity_id
) AS l ON l.entity_kind = s.entity_kind AND l.entity_id = s.entity_id
WHERE l.n IS NULL OR l.n <> 1 OR l.label <> s.canonical_name
""",
    ))
    rules.append(_rule(
        "guard:one-primary-anchor",
        "Each active or inactive entity has exactly one current primary identifier, its external anchor.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM spine AS s
LEFT JOIN (
  SELECT COALESCE(person_id, org_id) AS entity_id, COUNT(*) AS n FROM entity_identifiers
  WHERE is_primary AND valid_through IS NULL GROUP BY COALESCE(person_id, org_id)
) AS p ON p.entity_id = s.entity_id
WHERE s.status IN ({_in(CURRENT_STATUSES)}) AND (p.n IS NULL OR p.n <> 1)
""",
    ))
    rules.append(_rule(
        "guard:agency-succession-same-entity",
        "A Federal Register agency and its REF-072 successor resolve, after one redirect hop, to one entity: a rename is a label and a lifecycle event, never a new entity.",
        """
WITH slug AS (
  SELECT i.source_identifier AS agency_id, COALESCE(r.current_id, i.org_id) AS entity_id
  FROM entity_identifiers AS i
  LEFT JOIN entity_redirects AS r ON r.superseded_id = i.org_id
  WHERE i.entity_kind = 'organization' AND i.source_system = 'federal_agencies'
)
SELECT COUNT(*) AS violations FROM federal_agencies AS a
LEFT JOIN slug AS p ON p.agency_id = a.agency_id
LEFT JOIN slug AS s ON s.agency_id = a.successor_agency_id
WHERE a.successor_agency_id IS NOT NULL
  AND (p.entity_id IS NULL OR s.entity_id IS NULL OR p.entity_id <> s.entity_id)
""",
    ))
    return rules


def crosswalk_agreement_rules(id_column: str, projections: Mapping[str, str]) -> list[dict[str, Any]]:
    """Each crosswalk identifier column equals a current index value of its system, and is filled when one exists."""
    rules = []
    for column, system in projections.items():
        rules.append(_rule(
            f"guard:crosswalk-agrees:{column}",
            f"{column} is a current {system} identifier of the row's entity in linked/entity-identifiers, and is filled whenever one exists.",
            f"""
SELECT
  (SELECT COUNT(*) FROM ${{object}} AS x
   LEFT JOIN entity_identifiers AS i ON i.{id_column} = x.{id_column} AND i.source_system = '{system}'
     AND i.source_identifier = x.{column} AND i.valid_through IS NULL
   WHERE x.{column} IS NOT NULL AND i.source_identifier IS NULL)
  + (SELECT COUNT(*) FROM ${{object}} AS x
     JOIN entity_identifiers AS i ON i.{id_column} = x.{id_column} AND i.source_system = '{system}'
       AND i.valid_through IS NULL
     WHERE x.{column} IS NULL)
  AS violations
""",
        ))
    return rules
