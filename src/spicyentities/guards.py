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
# alias: another published name; matching_alias: a free-text token kept for matching, never displayed (P5 D6).
LABEL_KINDS = ("canonical", "dba", "former", "short", "alias", "matching_alias")
LIFECYCLE_EVENT_KINDS = ("renamed", "merged", "split", "duplicate", "withdrawn", "deactivated", "reactivated")
METHOD_VERSION_PATTERN = r"^[a-z0-9][a-z0-9_.:-]*@[0-9A-Za-z][0-9A-Za-z_.+-]*$"

# Identifier systems in linked/entity-identifiers, with the RefSpec definition
# that governs each value and the L1 record each value resolves to. Systems
# with no shared definition: federal_agencies (the Federal Register slug),
# ipeds_system (IPEDS F1SYSCOD system codes) and ipeds_unitid_previous (a
# re-issued UnitID's earlier tenure, the bioguide_previous pattern; ss-kssi).
# A system keys one entity kind (guard:system-single-kind), so Wikidata QIDs
# are `wikidata` on people and `wikidata_org` on organizations.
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
    # Phase 2 people (ADJUDICATION sheet A; RefSpec 10b0cf84).
    "bioguide_previous": "bioguide-previous-id",
    "ballotpedia": "ballotpedia-title",
    "bonica_rid": "bonica-rid",
    "cspan": "cspan-id",
    "google_entity_id": "google-entity-id",
    "govtrack": "govtrack-id",
    "house_history": "house-history-id",
    "icpsr": "icpsr-id",
    "lis": "lis-id",
    "maplight": "maplight-id",
    "opensecrets": "opensecrets-id",
    "pictorial": "pictorial-id",
    "thomas": "thomas-id",
    "votesmart": "votesmart-id",
    "wikidata": "wikidata-qid",
    "wikipedia": "wikipedia-title",
    # Phase 2 organizations.
    "fdic_cert": "fdic-cert",
    "ipeds_system": None,
    "ipeds_unitid": "ipeds-unitid",
    "ipeds_unitid_previous": None,
    "lei": "lei",
    "opeid": "opeid",
    "ror": "ror-id",
    "sec_series": "sec-series-id",
    "wikidata_org": "wikidata-qid",
}
# Systems whose values are re-issued to a different entity over time: they are
# once_per_entity only among values current at as_of, and an entity recovers its
# ledger ID only through a value it still holds (an end-dated value never does).
TIME_SCOPED_SYSTEMS = ("bioguide", "ipeds_unitid")
# L1 datasets that carry identifiers of many systems, one system per row in a
# discriminator column: an identifier joins only the rows of its own system.
DISCRIMINATED_SOURCES: Mapping[str, str] = {"bundle-identifier-claims": "source_system"}
_CLAIMS = ("bundle-identifier-claims", "source_identifier", False)
_LEGACY_SOURCES: Mapping[str, tuple[tuple[str, str, bool], ...]] = {
    "bioguide": (("bioguide-members-ref", "bioguide_id", True), _CLAIMS),
    "fjc": (("fjc-judges-ref", "fjc_nid", True), _CLAIMS),
    "fec_candidate": (("fec-candidates-ref", "candidate_id", True), _CLAIMS),
    "nppes": (("nppes-providers-ref", "npi", True),),
    "sam": (("sam-entities-ref", "uei", True), _CLAIMS),
    "sec": (("sec-issuers-ref", "cik", True), _CLAIMS),
    "ein": (("irs-exempt-organizations-ref", "ein", True), ("sec-issuers-ref", "ein", False), _CLAIMS),
    "fec_committee": (("fec-committees-ref", "committee_id", True), _CLAIMS),
    "lda_registrant": (("lda-registrants-ref", "registrant_id", True),),
    "lda_client": (("lda-clients-ref", "client_id", True),),
    "regulations_gov_agency": (("federal-agencies", "agency_code", False),),
    "federal_agencies": (("federal-agencies", "agency_id", True),),
}
# One owner for "which L1 records can carry this identifier": the catalog's
# identifier-to-source relationships and the build's provenance both read it.
# (target dataset, column, whether the column is the target's key); every
# Phase 2 system resolves to the bundle claims that carry it.
SYSTEM_SOURCES: Mapping[str, tuple[tuple[str, str, bool], ...]] = {
    system: _LEGACY_SOURCES.get(system, (_CLAIMS,)) for system in SYSTEM_DEFINITIONS
}
# entity-matches names L1 registries; where a registry's key is an indexed
# identifier under another system label, this maps it.
MATCH_IDENTIFIER_SYSTEMS: Mapping[str, str] = {"irs_eo": "ein"}
# answers/entity-resolution: how each status answers.
RESOLUTION_STATUSES: Mapping[str, str] = {
    "active": "current", "inactive": "current", "merged": "redirected", "duplicate": "redirected",
    "split": "split", "withdrawn": "withdrawn",
}
JUDGEMENT_COLUMNS = (
    "judgement_id", "entity_kind", "left_source_system", "left_source_identifier", "right_source_system",
    "right_source_identifier", "judgement", "evidence_grade", "method_version", "actor", "created_at",
    "retracted_at", "rationale", "audience",
)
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


def anchor_recovery_systems() -> tuple[str, ...]:
    """Identifier systems an entity may recover its issued ID through after its anchor changes.

    Only schemes whose values name one entity each: the once_per_entity schemes,
    plus the Federal Register agency slug (one agency per slug; it has no RefSpec
    definition). Never EIN or any `multiple` scheme, whose values can be shared.
    """
    return (*once_per_entity_systems(), "federal_agencies")


def _in(values: Sequence[str]) -> str:
    return ", ".join("'" + value.replace("'", "''") + "'" for value in values)


def _valid_at(alias: str, as_of: str) -> str:
    """An identifier or label is current at as_of when as_of falls inside both bounds."""
    return (f"({alias}.valid_from IS NULL OR {alias}.valid_from <= {as_of}) "
            f"AND ({alias}.valid_through IS NULL OR {alias}.valid_through >= {as_of})")


# The release's effective date, carried on every answers/entity-resolution row.
_AS_OF = "(SELECT MAX(as_of) FROM ${object})"


def _rule(name: str, description: str, query: str) -> dict[str, Any]:
    return {"name": name, "description": description, "type": "sql", "query": query.strip(), "mustBe": 0}


# Merge edges for the two closure guards (ss-9vzn): only current positive
# judgements whose sides the index places on DIFFERENT entities, plus redirects.
# Nearly every positive is intra-entity and never enters the closure, so the
# walk runs over a few hundred edges instead of every judgement. DataFusion
# inlines CTEs, so `edge` reads `merge` once (both directions from one scan)
# and each closure walks from its own few start points.
_MERGE_EDGES = """
WITH RECURSIVE
idx AS (
  SELECT entity_kind, source_system, source_identifier, COALESCE(person_id, org_id) AS entity_id,
    valid_from, valid_through
  FROM entity_identifiers
),
merge AS (
  SELECT l.entity_id AS a, r.entity_id AS b
  FROM entity_judgements AS j
  JOIN idx AS l ON l.entity_kind = j.entity_kind AND l.source_system = j.left_source_system
    AND l.source_identifier = j.left_source_identifier
  JOIN idx AS r ON r.entity_kind = j.entity_kind AND r.source_system = j.right_source_system
    AND r.source_identifier = j.right_source_identifier
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive' AND l.entity_id <> r.entity_id
  UNION ALL
  SELECT superseded_id AS a, current_id AS b FROM entity_redirects
),
edge AS (
  SELECT CASE WHEN d.forward THEN a ELSE b END AS a, CASE WHEN d.forward THEN b ELSE a END AS b
  FROM merge CROSS JOIN (VALUES (TRUE), (FALSE)) AS d(forward)
),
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
        _MERGE_EDGES + """
neg AS (
  SELECT l.entity_id AS a, r.entity_id AS b
  FROM entity_judgements AS j
  JOIN idx AS l ON l.entity_kind = j.entity_kind AND l.source_system = j.left_source_system
    AND l.source_identifier = j.left_source_identifier
  JOIN idx AS r ON r.entity_kind = j.entity_kind AND r.source_system = j.right_source_system
    AND r.source_identifier = j.right_source_identifier
  WHERE j.retracted_at IS NULL AND j.judgement = 'negative'
),
reach(origin, entity_id) AS (
  SELECT a AS origin, a AS entity_id FROM neg
  UNION
  SELECT reach.origin, edge.b FROM reach JOIN edge ON edge.a = reach.entity_id
)
SELECT COUNT(*) AS violations FROM neg JOIN reach ON reach.origin = neg.a AND reach.entity_id = neg.b
""",
    ))
    rules.append(_rule(
        "guard:merge-gives-two-once-per-entity-values",
        f"No entity, after merges, may hold two values current at as_of of a once_per_entity scheme ({', '.join(once)}; read from the RefSpec definitions' multiplicity). An end-dated value (a predecessor's code) does not count.",
        _MERGE_EDGES + f"""
reach(origin, entity_id) AS (
  SELECT a AS origin, a AS entity_id FROM edge
  UNION
  SELECT reach.origin, edge.b FROM reach JOIN edge ON edge.a = reach.entity_id
),
comp AS (SELECT origin AS entity_id, MIN(entity_id) AS rep FROM reach GROUP BY origin)
SELECT COUNT(*) AS violations FROM (
  SELECT COALESCE(comp.rep, idx.entity_id) AS rep, idx.entity_kind, idx.source_system
  FROM idx LEFT JOIN comp ON comp.entity_id = idx.entity_id
  WHERE idx.source_system IN ({_in(once)}) AND {_valid_at("idx", _AS_OF)}
  GROUP BY COALESCE(comp.rep, idx.entity_id), idx.entity_kind, idx.source_system
  HAVING MIN(idx.source_identifier) <> MAX(idx.source_identifier)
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

    # (3b) one source system names one entity kind across the index: a system
    # keying both people and organizations would let one identifier answer twice
    # behind the consumers' filtered (non-key-complete) cross-catalog links.
    rules.append(_rule(
        "guard:system-single-kind",
        "Every source system keys exactly one entity kind across entity_identifiers.",
        """
SELECT COUNT(*) AS violations FROM (
  SELECT source_system FROM entity_identifiers
  GROUP BY source_system HAVING COUNT(DISTINCT entity_kind) > 1
)
""",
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
        "Identifiers, labels, events and redirects name existing entities; both sides of a judgement name indexed identifiers, except that a negative may name one side the index does not hold yet (a verified wrong pair stays recorded before its other side lands).",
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
  + (SELECT COUNT(*) FROM entity_judgements AS j
     LEFT JOIN entity_identifiers AS l ON l.entity_kind = j.entity_kind
       AND l.source_system = j.left_source_system AND l.source_identifier = j.left_source_identifier
     LEFT JOIN entity_identifiers AS r ON r.entity_kind = j.entity_kind
       AND r.source_system = j.right_source_system AND r.source_identifier = j.right_source_identifier
     WHERE (l.source_identifier IS NULL OR r.source_identifier IS NULL)
       AND NOT (j.judgement = 'negative' AND (l.source_identifier IS NOT NULL OR r.source_identifier IS NOT NULL)))
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:index-names-current-entities",
        "Identifiers current at as_of resolve only to active or inactive entities; a withdrawn or superseded entity keeps its identifiers end-dated, never deleted.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM entity_identifiers AS i
JOIN spine AS s ON s.entity_kind = i.entity_kind AND s.entity_id = COALESCE(i.person_id, i.org_id)
WHERE s.status NOT IN ({_in(CURRENT_STATUSES)}) AND {_valid_at("i", _AS_OF)}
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
        "Each entity has exactly one canonical label current at the release's as_of date, equal to its canonical_name.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM spine AS s
LEFT JOIN (
  SELECT entity_kind, entity_id, MIN(label) AS label, COUNT(*) AS n FROM entity_labels AS lab
  WHERE label_kind = 'canonical' AND {_valid_at("lab", _AS_OF)} GROUP BY entity_kind, entity_id
) AS l ON l.entity_kind = s.entity_kind AND l.entity_id = s.entity_id
WHERE l.n IS NULL OR l.n <> 1 OR l.label <> s.canonical_name
""",
    ))
    rules.append(_rule(
        "guard:one-primary-anchor",
        "Each active or inactive entity has exactly one primary identifier current at as_of, its external anchor.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM spine AS s
LEFT JOIN (
  SELECT COALESCE(person_id, org_id) AS entity_id, COUNT(*) AS n FROM entity_identifiers AS i
  WHERE is_primary AND {_valid_at("i", _AS_OF)} GROUP BY COALESCE(person_id, org_id)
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
    # Judgement history: the previously accepted release's rows survive unchanged.
    same = " AND ".join(f"(c.{col} IS NOT DISTINCT FROM p.{col})" for col in JUDGEMENT_COLUMNS
                        if col not in {"retracted_at", "audience"})
    rules.append(_rule(
        "guard:judgement-history-preserved",
        "Every judgement of the previously accepted release reappears unchanged except for two moves: a first retracted_at, and audience from publishable to internal_evidence_only. New rows append.",
        f"""
SELECT COUNT(*) AS violations FROM prior_entity_judgements AS p
LEFT JOIN entity_judgements AS c ON c.judgement_id = p.judgement_id
WHERE c.judgement_id IS NULL OR NOT ({same})
   OR NOT (p.retracted_at IS NULL OR (c.retracted_at IS NOT DISTINCT FROM p.retracted_at))
   OR NOT (c.audience = p.audience OR (p.audience = 'publishable' AND c.audience = 'internal_evidence_only'))
""",
    ))

    # Publication: a judgement is never more public than the entities it names.
    rules.append(_rule(
        "guard:judgement-audience-within-participants",
        "A current (unretracted) publishable judgement names only publishable entities; private participants keep it internal.",
        "WITH " + _SPINE.strip() + """,
side AS (
  SELECT judgement_id, entity_kind, left_source_system AS source_system, left_source_identifier AS source_identifier
  FROM entity_judgements WHERE audience = 'publishable' AND retracted_at IS NULL
  UNION ALL
  SELECT judgement_id, entity_kind, right_source_system, right_source_identifier
  FROM entity_judgements WHERE audience = 'publishable' AND retracted_at IS NULL
),
aud AS (
  SELECT entity_id, audience FROM (
    SELECT person_id AS entity_id, audience FROM people UNION ALL SELECT org_id, audience FROM organizations
  ) AS a
)
SELECT COUNT(DISTINCT side.judgement_id) AS violations FROM side
LEFT JOIN entity_identifiers AS i ON i.entity_kind = side.entity_kind AND i.source_system = side.source_system
  AND i.source_identifier = side.source_identifier
LEFT JOIN aud ON aud.entity_id = COALESCE(i.person_id, i.org_id)
WHERE aud.audience IS NULL OR aud.audience <> 'publishable'
""",
    ))

    # entity-matches is a second identity answer: where its key is indexed, it must agree.
    match_system = "CASE m.source_system " + " ".join(
        f"WHEN '{registry}' THEN '{system}'" for registry, system in MATCH_IDENTIFIER_SYSTEMS.items()
    ) + " ELSE m.source_system END"
    rules.append(_rule(
        "guard:match-agrees-with-index",
        "Every entity-matches row names an identifier current at as_of in the index and targets the current entity the index resolves it to (after one redirect hop). A match whose key is absent or retired, or whose entity no longer answers, refuses.",
        "WITH " + _SPINE.strip() + f""",
idx AS (
  SELECT i.entity_kind, i.source_system, i.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM entity_identifiers AS i
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE {_valid_at("i", _AS_OF)}
)
SELECT COUNT(*) AS violations FROM entity_matches AS m
LEFT JOIN idx ON idx.entity_kind = m.entity_kind AND idx.source_system = {match_system}
  AND idx.source_identifier = m.source_key
LEFT JOIN spine AS s ON s.entity_kind = idx.entity_kind AND s.entity_id = idx.entity_id
WHERE idx.entity_id IS NULL OR m.entity_id <> idx.entity_id
   OR s.status IS NULL OR s.status NOT IN ({_in(CURRENT_STATUSES)})
""",
    ))

    # Retired entities without one successor: split has successors, withdrawn has none.
    rules.append(_rule(
        "guard:split-successors",
        "A split entity names at least two successors through split lifecycle events, each a current entity; no other entity has split events.",
        "WITH " + _SPINE.strip() + f""",
succ AS (
  SELECT e.entity_id, COUNT(DISTINCT e.related_entity_id) AS n,
    COUNT(CASE WHEN t.status IS NULL OR t.status NOT IN ({_in(CURRENT_STATUSES)}) THEN 1 END) AS bad
  FROM entity_lifecycle_events AS e
  LEFT JOIN spine AS t ON t.entity_kind = e.entity_kind AND t.entity_id = e.related_entity_id
  WHERE e.event_kind = 'split' GROUP BY e.entity_id
)
SELECT COUNT(*) AS violations FROM spine AS s LEFT JOIN succ ON succ.entity_id = s.entity_id
WHERE (s.status = 'split' AND (succ.n IS NULL OR succ.n < 2 OR succ.bad > 0))
   OR (s.status <> 'split' AND succ.n IS NOT NULL)
""",
    ))
    rules.append(_rule(
        "guard:retired-status-has-event",
        "Split, withdrawn, merged and duplicate entities each carry a lifecycle event of that kind.",
        "WITH " + _SPINE.strip() + """
SELECT COUNT(*) AS violations FROM spine AS s
LEFT JOIN (SELECT DISTINCT entity_id, event_kind FROM entity_lifecycle_events) AS e
  ON e.entity_id = s.entity_id AND e.event_kind = s.status
WHERE s.status IN ('split', 'withdrawn', 'merged', 'duplicate') AND e.entity_id IS NULL
""",
    ))
    rules.append(_rule(
        "guard:resolution-answers",
        "Only current and redirected IDs answer with a current_entity_id; split and withdrawn IDs answer NULL with their resolution_status, never themselves.",
        """
SELECT COUNT(*) AS violations FROM ${object}
WHERE (resolution_status IN ('split', 'withdrawn') AND current_entity_id IS NOT NULL)
   OR (resolution_status IN ('current', 'redirected') AND current_entity_id IS NULL)
   OR (resolution_status = 'redirected' AND current_entity_id = entity_id)
   OR (resolution_status = 'split' AND successor_entity_ids IS NULL)
""",
    ))
    return rules


def crosswalk_agreement_rules(id_column: str, projections: Mapping[str, str]) -> list[dict[str, Any]]:
    """Each crosswalk identifier column equals a current index value of its system, and is filled when one exists."""
    rules = []
    for column, system in projections.items():
        rules.append(_rule(
            f"guard:crosswalk-agrees:{column}",
            f"{column} is a {system} identifier of the row's entity current at the row's as_of date, and is filled whenever one exists.",
            f"""
SELECT
  (SELECT COUNT(*) FROM ${{object}} AS x
   LEFT JOIN entity_identifiers AS i ON i.{id_column} = x.{id_column} AND i.source_system = '{system}'
     AND i.source_identifier = x.{column} AND {_valid_at("i", "x.as_of")}
   WHERE x.{column} IS NOT NULL AND i.source_identifier IS NULL)
  + (SELECT COUNT(*) FROM ${{object}} AS x
     JOIN entity_identifiers AS i ON i.{id_column} = x.{id_column} AND i.source_system = '{system}'
       AND {_valid_at("i", "x.as_of")}
     WHERE x.{column} IS NULL)
  AS violations
""",
        ))
    return rules
