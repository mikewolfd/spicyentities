"""Government identities and dated code ownership, independent of contractors and people."""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, date, datetime
import re

from .ledger import EntityClaim

UNITS = "linked/government-units"
CODES = "linked/government-unit-codes"
EVENTS = "linked/government-unit-events"
TABLES = (UNITS, CODES, EVENTS)
STATE = {"state", "territory", "district"}
COUNTY = {"county", "planning_region"}
COURT = {"state_court", "territorial_court"}
SYSTEMS = {
    "census_state_fips": (STATE, r"[0-9]{2}"),
    "census_county_fips": (COUNTY, r"[0-9]{5}"),
    "courtlistener_court": (COURT, r"[a-z0-9_-]+"),
}
EVENT_KINDS = ("split", "merge", "planningRegion", "rename")


def _day(value):
    return date.fromisoformat(str(value)) if value is not None else None


def _evidence(row):
    recorded = datetime.fromisoformat(str(row["recorded_at"]))
    locator, digest = row["evidence_locator"], row["source_sha256"].removeprefix("sha256:")
    if recorded.tzinfo is None or not locator.strip() or not re.fullmatch("[a-f0-9]{64}", digest):
        raise ValueError("Government identity evidence needs observation time, locator and digest")
    return {"recorded_at": recorded.astimezone(UTC), "source_sha256": digest,
            "evidence_locator": locator, "audience": "publishable"}


def _dated(row):
    start, end = _day(row["valid_from"]), _day(row["valid_through"])
    if start and end and start > end:
        raise ValueError("Reversed government identity interval")
    return {"valid_from": start, "valid_through": end, **_evidence(row)}


def _validate(data):
    """Validate before issuance as well as during builds. Never recover IDs from names."""
    units = {u["anchor"]: u for u in data.units}
    if len(units) != len(data.units) or not units:
        raise ValueError("Missing or duplicate government unit")
    owners = defaultdict(list)
    assigned = defaultdict(list)
    for u in data.units:
        _dated(u)
        anchor, kind, parent = u["anchor"], u["unit_kind"], u["parent"]
        scheme = "courtlistener_court" if anchor[0] == "courtlistener_state_court" else anchor[0]
        if (scheme not in SYSTEMS or kind not in SYSTEMS[scheme][0] or not u["canonical_name"].strip()
                or (kind in COURT and anchor[0] != "courtlistener_state_court")):
            raise ValueError(f"Invalid government anchor {anchor}")
        if kind in STATE:
            if parent is not None:
                raise ValueError("State or territory cannot have a county parent")
        elif parent not in units or units[parent]["unit_kind"] not in STATE:
            raise ValueError(f"Missing government parent for {anchor}")
        elif kind in COUNTY and not anchor[1].startswith(parent[1]):
            raise ValueError(f"County outside parent state {anchor}")
    for row in data.codes:
        dated = _dated(row)
        anchor, scheme, code = row["anchor"], row["source_system"], row["source_identifier"]
        if (anchor not in units or scheme not in SYSTEMS or units[anchor]["unit_kind"] not in SYSTEMS[scheme][0]
                or not re.fullmatch(SYSTEMS[scheme][1], code)):
            raise ValueError(f"Invalid government code {scheme} {code}")
        owners[scheme, code].append((dated["valid_from"] or date.min, dated["valid_through"] or date.max))
        assigned[anchor].append((scheme, code))
    for key, spans in owners.items():
        ordered = sorted(spans)
        if any(a[1] >= b[0] for a, b in zip(ordered, ordered[1:])):
            raise ValueError(f"Overlapping government code {key}")
    for anchor in units:
        system = "courtlistener_court" if anchor[0] == "courtlistener_state_court" else anchor[0]
        if (system, anchor[1]) not in assigned[anchor]:
            raise ValueError(f"Missing original government code {anchor}")
    steps = defaultdict(set)
    seen = set()
    for row in data.events:
        _evidence(row)
        a, b = row["anchor"], row["successor"]
        kind, day = row["event_kind"], _day(row["effective_on"])
        key = (a, b, kind, day)
        if (a not in units or b not in units or kind not in EVENT_KINDS or day is None
                or (a == b) != (kind == "rename") or key in seen
                or units[a]["parent"] != units[b]["parent"]):
            raise ValueError(f"Invalid government succession {key}")
        seen.add(key)
        if a != b:
            steps[a].add(b)

    def visit(node, path):
        if node in path or len(path) > 8:
            raise ValueError("Government succession is cyclic or exceeds the supported depth")
        for successor in steps.get(node, ()):
            visit(successor, path | {node})

    for node in steps:
        visit(node, set())
    return assigned


def claims(data):
    assigned = _validate(data)
    return [EntityClaim("gov_unit", k, tuple(sorted(assigned[k]))) for k in sorted(assigned)]


def materialize(data, ledger):
    _validate(data)

    def issued(anchor):
        return ledger.id_for("gov_unit", *anchor)

    return {
        UNITS: [{"gov_unit_id": issued(u["anchor"]), "unit_kind": u["unit_kind"],
                 "canonical_name": u["canonical_name"],
                 "parent_gov_unit_id": issued(u["parent"]) if u["parent"] else None,
                 **_dated(u)} for u in data.units],
        CODES: [{"gov_unit_id": issued(c["anchor"]), "source_system": c["source_system"],
                 "source_identifier": c["source_identifier"], **_dated(c)} for c in data.codes],
        EVENTS: [{"gov_unit_id": issued(e["anchor"]), "successor_id": issued(e["successor"]),
                  "event_kind": e["event_kind"], "effective_on": _day(e["effective_on"]),
                  **_evidence(e)} for e in data.events],
    }


def load_data(pins):
    from .acquisitions.gov_units import load_units

    return load_units(pins)


def declarations(col, table):
    def gov_id(**kwargs):
        return col("gov_unit_id", "string", "Permanent ID issued for a government unit or statistical area.", **kwargs)

    def evidence(*, dates=True):
        bounds = [col("valid_from", "date", "First known day of validity, inclusive."),
                  col("valid_through", "date", "Last day of validity, inclusive.")] if dates else []
        return [*bounds,
                col("recorded_at", "timestamp", "Time this evidence was recorded, separate from legal effect.", required=True),
                col("source_sha256", "string", "Digest of the pinned government unit evidence.", required=True),
                col("evidence_locator", "string", "Publisher source and record reference.", required=True),
                col("audience", "string", "Only verified public government records.", required=True)]

    return [
        table("government-units", role="derived", origin="rule",
              granularity="One issued government unit or statistical area.",
              description="State, territory, county, statistical area or court. Statistical areas imply no government powers.",
              properties=[gov_id(pk_pos=1),
                          col("unit_kind", "string", "Geographic or court classification.", required=True),
                          col("canonical_name", "string", "Current or last published name.", required=True),
                          col("parent_gov_unit_id", "string", "State, district or territory containing this unit."),
                          *evidence()]),
        table("government-unit-codes", role="derived", origin="rule",
              granularity="One dated assignment of a publisher code to a government unit.",
              description="Dated Census and CourtListener codes, including previous codes of a continuing unit.",
              properties=[col("source_system", "string", "Census geography or CourtListener court scheme.", pk_pos=1),
                          col("source_identifier", "string", "Exact publisher code including leading zeros.", pk_pos=2),
                          gov_id(pk_pos=3), *evidence()]),
        table("government-unit-events", role="derived", origin="rule",
              granularity="One immediate successor of a unit on a specific effective date.",
              description="Boundary succession or rename. A rename keeps the original ID. Each split branch is separate.",
              properties=[gov_id(pk_pos=1),
                          col("successor_id", "string", "Immediate successor. Same ID for a rename.", pk_pos=2),
                          col("effective_on", "date", "First day the change applies.", pk_pos=3),
                          col("event_kind", "string", "Change as classified in RefSpec.", pk_pos=4),
                          *evidence(dates=False)]),
    ]


def guards(rule):
    """Independent checks over the stored tables and the resolution output."""
    evidence = " OR ".join([
        "COALESCE(t.audience, '') <> 'publishable'", "t.recorded_at IS NULL",
        "COALESCE(length(t.source_sha256), 0) <> 64", "COALESCE(length(trim(t.evidence_locator)), 0) = 0",
    ])
    tables = [key.split("/")[1].replace("-", "_") for key in TABLES]
    checks = " + ".join(f"(SELECT COUNT(*) FROM {name} t WHERE {evidence})" for name in tables)
    return [
        rule("guard:government-evidence", "Each public government row has dated source evidence.",
             f"SELECT {checks} AS violations"),
        rule("guard:government-identity", "Each government ID and parent has the correct kind and valid dates.", """
SELECT
 (SELECT COUNT(*) - COUNT(DISTINCT gov_unit_id) FROM government_units)
 + (SELECT COUNT(*) FROM government_units u
    LEFT JOIN government_units p ON p.gov_unit_id = u.parent_gov_unit_id
    WHERE NOT regexp_like(u.gov_unit_id, '^gov_unit:[a-f0-9]{16}$')
       OR u.valid_from > u.valid_through
       OR u.unit_kind NOT IN ('state','territory','district','county','planning_region','state_court','territorial_court')
       OR (u.unit_kind IN ('state','territory','district') AND u.parent_gov_unit_id IS NOT NULL)
       OR (u.unit_kind NOT IN ('state','territory','district')
           AND (p.gov_unit_id IS NULL OR p.unit_kind NOT IN ('state','territory','district'))))
 + (SELECT COUNT(*) FROM government_units u
    LEFT JOIN (SELECT DISTINCT gov_unit_id FROM government_unit_codes) c ON c.gov_unit_id = u.gov_unit_id
    WHERE c.gov_unit_id IS NULL)
 AS violations"""),
        rule("guard:government-codes", "Publisher codes have one permanent owner at any given date.", """
SELECT
 (SELECT COUNT(*) FROM government_unit_codes c LEFT JOIN government_units u ON u.gov_unit_id=c.gov_unit_id
    WHERE u.gov_unit_id IS NULL OR c.valid_from > c.valid_through
    OR NOT ((u.unit_kind IN ('state','territory','district') AND c.source_system='census_state_fips'
             AND regexp_like(c.source_identifier,'^[0-9]{2}$'))
        OR (u.unit_kind IN ('county','planning_region') AND c.source_system='census_county_fips'
             AND regexp_like(c.source_identifier,'^[0-9]{5}$'))
        OR (u.unit_kind IN ('state_court','territorial_court') AND c.source_system='courtlistener_court'
             AND length(c.source_identifier)>0)))
 + (SELECT COUNT(*) FROM government_unit_codes a JOIN government_unit_codes b
    ON a.source_system=b.source_system AND a.source_identifier=b.source_identifier
    WHERE a.gov_unit_id < b.gov_unit_id
      AND COALESCE(a.valid_from, DATE '0001-01-01') <= COALESCE(b.valid_through, DATE '9999-12-31')
      AND COALESCE(b.valid_from, DATE '0001-01-01') <= COALESCE(a.valid_through, DATE '9999-12-31'))
 + (SELECT COUNT(*) FROM (SELECT gov_unit_id, source_system, source_identifier FROM government_unit_codes
     GROUP BY gov_unit_id, source_system, source_identifier HAVING COUNT(*) > 1) duplicates)
 AS violations"""),
        rule("guard:government-succession", "Only a rename keeps the same ID. Both units must exist.", """
SELECT COUNT(*) AS violations FROM government_unit_events e
LEFT JOIN government_units a ON a.gov_unit_id=e.gov_unit_id
LEFT JOIN government_units b ON b.gov_unit_id=e.successor_id
WHERE a.gov_unit_id IS NULL OR b.gov_unit_id IS NULL OR e.effective_on IS NULL
   OR e.event_kind NOT IN ('rename','split','planningRegion','merge')
   OR ((e.event_kind='rename') <> (e.gov_unit_id=e.successor_id))
   OR (a.parent_gov_unit_id IS DISTINCT FROM b.parent_gov_unit_id)"""),
        rule("guard:government-resolution", "Only effective branches resolve and no successor chain remains open.", """
WITH resolved AS (
 SELECT * FROM ${object} WHERE entity_kind='gov_unit'
), onward AS (
 SELECT DISTINCT gov_unit_id FROM government_unit_events WHERE event_kind <> 'rename'
 AND effective_on <= (SELECT MAX(as_of) FROM resolved)
)
SELECT
 (SELECT COUNT(*) FROM government_units u FULL JOIN resolved r ON r.entity_id=u.gov_unit_id
   LEFT JOIN onward o ON o.gov_unit_id=r.entity_id
   WHERE r.entity_id IS NULL OR u.gov_unit_id IS NULL
      OR r.audience <> 'publishable'
      OR (o.gov_unit_id IS NOT NULL AND r.current_successor_entity_ids IS NULL)
      OR (r.resolution_status='current' AND (r.current_entity_id IS DISTINCT FROM r.entity_id)))
 + (SELECT COUNT(*) FROM resolved r JOIN onward o
     ON strpos(' ' || r.current_successor_entity_ids || ' ', ' ' || o.gov_unit_id || ' ') > 0)
 AS violations"""),
    ]
