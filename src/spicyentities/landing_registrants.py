"""Land the P4 registrant bulk (SAM UEIs, FEC filers) column-wise (ss-kssi, ss-9vzn).

The ~880K SAM and FEC records are too many for the dict-per-entity path the
people and schools take (R2 measured 1.3 GB of landing dicts for 34K entities),
so they land as Arrow tables computed with DuckDB from the pinned candidates
parquet: one entity per admissible once_per_entity anchor, its canonical and
dba labels, and one L1 claim per candidate record, including the LDA records
that stay identifier-only. The rule is the landing's own (ADJUDICATION C/D):

- An entity needs a once_per_entity anchor (a UEI or an FEC committee ID) that
  fits its RefSpec grammar, a non-blank name, and no other owner in the spine
  (a fixture or an earlier landing). A blank-named record is queued, not guessed.
- LDA registrant and client IDs are `multiple` schemes: P4 bulk landing keeps
  both in `IDENTIFIER_ONLY` (`BULK_SYSTEMS`) without unscoped minting. Under the
  Ratified ADJUDICATION D8 Amendment (2026-12-23, `docs/ADJUDICATION-D8-AMENDMENT.md`),
  scoped non-colliding Senate-era corporate `lda_registrant` admission is gated by
  `can_anchor_lda_registrant(...)` and executed through `LdaLobbyingConnector`,
  while `lda_client`, the 8 colliding House-era registrant IDs (`ss-cx8b`), and
  solo-lobbyist individuals remain excluded from organization anchoring.
- IRS 527 EINs land as a source attribute table (D7); EIN never keys an entity.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa

from spicyentities.bundles import Pins, Slots
from spicyentities.guards import (
    EXCLUDED_HOUSE_COLLISION_IDS as EXCLUDED_HOUSE_COLLISION_IDS,
    EXCLUDED_LDA_REGISTRANT_IDS as EXCLUDED_LDA_REGISTRANT_IDS,
    FEC_NONCOMMITTEE_FILER,
)
from spicyentities.landing import _sha16
from spicyentities.lobbying_profiles import (
    can_anchor as can_anchor,
    can_anchor_lda_registrant as can_anchor_lda_registrant,
)

SOURCE = "p4-identifiers"
EIN_SOURCE = "p4-ein-irs527"
# ss-abet: public federal organization registries (SAM.gov registrants and FEC filings)
# publish by default (rulings.PUBLIC_FEDERAL_RECORDS).
ANCHORED = {"sam": ("sam_registrant", "publishable"),
            "fec_committee": ("political_committee", "publishable")}
IDENTIFIER_ONLY = ("lda_registrant", "lda_client")
BULK_SYSTEMS = (*ANCHORED, *IDENTIFIER_ONLY)


def _method(provenance_version: str) -> str:
    """`spicy-regs generations/<table>/<digest>` as method@version: spicy-regs-<table>@<12 hex>."""
    match = re.fullmatch(r"spicy-regs generations/([a-z0-9-]+)/([0-9a-f]{12}).*", provenance_version)
    return f"spicy-regs-{match[1]}@{match[2]}" if match else provenance_version


@dataclass(slots=True)
class RegistrantLanding:
    """Arrow tables keyed by anchor (ledger IDs are attached at build time) plus the small queue."""

    entities: pa.Table  # anchor_system, anchor_identifier, canonical_name, org_kind, state, country, status, audience
    labels: pa.Table  # anchor_system, anchor_identifier, label_kind, label
    claims: pa.Table  # source/bundle-identifier-claims columns
    ein_attributes: pa.Table  # source/irs527-ein-attributes columns
    sources: frozenset[str] = frozenset()  # digests of the pinned bundle files the tables derive from
    queue: list[dict[str, Any]] = field(default_factory=list)
    stats: Counter[str] = field(default_factory=Counter)


def _noncommittee_filers(con: Any, pins: Pins) -> None:
    """An FEC ID identifies a filing record. Neither E nor I proves organizational identity.

    Compare the candidate to the pinned FEC master and every cycle it lists.
    Require designation U and no candidate link. Incomplete, mixed
    or conflicting records retain the original kind. SAM-only replays have no
    FEC inputs. No name, audience or identifier derives from this comparison.
    """
    con.execute("CREATE TEMP TABLE noncommittee (committee_id VARCHAR)")
    if not con.execute("SELECT 1 FROM reg WHERE source_system='fec_committee' LIMIT 1").fetchone():
        return
    con.register("fec_master", pins.table("p4-fec-master", [
        "committee_id", "name", "committee_type", "committee_type_full", "designation", "candidate_ids", "cycles",
    ]))
    con.register("fec_history", pins.table("p4-fec-history", [
        "committee_id", "cycle", "committee_type", "designation", "candidate_id",
    ]))
    con.execute("""
INSERT INTO noncommittee
WITH master AS (
  SELECT * FROM fec_master QUALIFY count(*) OVER (PARTITION BY committee_id) = 1
), history AS (
  SELECT committee_id, min(committee_type) AS code, list(cycle ORDER BY cycle) AS cycles
  FROM fec_history GROUP BY committee_id
  HAVING count(*) = count(DISTINCT cycle) AND count(DISTINCT committee_type)=1
     AND bool_and(coalesce(committee_type IN ('E','I') AND designation='U' AND candidate_id IS NULL, false))
)
SELECT m.committee_id
FROM master m JOIN history h USING (committee_id) JOIN reg r ON r.source_identifier=m.committee_id
WHERE r.source_system='fec_committee' AND r.flags IS NULL AND r.name=trim(m.name)
  AND (r.attributes->>'committee_type')=m.committee_type AND (r.attributes->>'designation')=m.designation
  AND m.designation='U' AND len(m.candidate_ids)=0 AND (r.attributes->>'candidate_ids')='[]'
  AND m.committee_type=h.code AND list_sort(m.cycles)=h.cycles
  AND ((m.committee_type='I' AND m.committee_type_full='Independent expenditure filer (not a committee)')
    OR (m.committee_type='E' AND m.committee_type_full='Electioneering Communication'))
""")


def land_registrants(patterns: Mapping[str, str], reserved: Iterable[tuple[str, str]], pins: Pins) -> RegistrantLanding:
    """`patterns`: system -> RefSpec grammar; `reserved`: (system, value) already owned in the spine; `pins`: the
    one pin snapshot every read goes through (I1)."""
    import duckdb

    con = duckdb.connect()
    con.execute("SET threads = 3")
    con.execute("SET memory_limit = '2GB'")
    cand = pins.table(SOURCE, ["source_system", "source_identifier", "source_identifier_raw", "name", "attributes",
                                 "flags", "locator", "provenance_version"], systems=BULK_SYSTEMS)
    con.register("cand", cand)
    sha = pins[SOURCE].sha256
    con.register("reserved", pa.table({"source_system": pa.array([s for s, _ in reserved], pa.string()),
                                       "source_identifier": pa.array([v for _, v in reserved], pa.string())}))
    con.register("grammar", pa.table({"source_system": list(patterns), "pattern": list(patterns.values())}))
    con.execute(f"""
CREATE TEMP TABLE reg AS
SELECT c.source_system, c.source_identifier, c.source_identifier_raw, NULLIF(TRIM(c.name), '') AS name,
  c.attributes, NULLIF(c.flags, '') AS flags, c.locator, c.provenance_version,
  g.pattern IS NULL OR regexp_full_match(c.source_identifier, g.pattern) AS grammar_ok,
  r.source_identifier IS NOT NULL AS owned
FROM cand AS c
LEFT JOIN grammar AS g USING (source_system)
LEFT JOIN reserved AS r USING (source_system, source_identifier)
WHERE c.source_system IN ({", ".join(f"'{s}'" for s in (*ANCHORED, *IDENTIFIER_ONLY))})
""")
    _noncommittee_filers(con, pins)
    kinds = " ".join(f"WHEN '{s}' THEN '{k}'" for s, (k, _) in ANCHORED.items())
    audiences = " ".join(f"WHEN '{s}' THEN '{a}'" for s, (_, a) in ANCHORED.items())
    entities = con.execute(f"""
SELECT source_system AS anchor_system, source_identifier AS anchor_identifier, name AS canonical_name,
  CASE WHEN source_system='fec_committee' AND source_identifier IN (SELECT committee_id FROM noncommittee)
       THEN '{FEC_NONCOMMITTEE_FILER}' ELSE CASE source_system {kinds} END END AS org_kind,
  NULLIF(TRIM(json_extract_string(attributes, '$.state')), '') AS state,
  CAST(NULL AS VARCHAR) AS country, 'active' AS status,
  CASE source_system {audiences} END AS audience
FROM reg
WHERE source_system IN ({", ".join(f"'{s}'" for s in ANCHORED)}) AND grammar_ok AND name IS NOT NULL AND NOT owned
ORDER BY anchor_system, anchor_identifier
""").to_arrow_table()
    # SAM dba names (doing-business-as) are a label kind of their own; the canonical label is the legal name.
    labels = con.execute(f"""
WITH ent AS (
  SELECT source_system, source_identifier, name, attributes FROM reg
  WHERE source_system IN ({", ".join(f"'{s}'" for s in ANCHORED)}) AND grammar_ok AND name IS NOT NULL AND NOT owned
),
dba AS (
  SELECT DISTINCT source_system, source_identifier, NULLIF(TRIM(d), '') AS label FROM ent,
    UNNEST(CAST(json_extract(attributes, '$.dba_names') AS VARCHAR[])) AS t(d)
  WHERE source_system = 'sam' AND json_type(attributes, '$.dba_names') = 'ARRAY'
)
SELECT source_system AS anchor_system, source_identifier AS anchor_identifier, 'canonical' AS label_kind,
  name AS label FROM ent
UNION ALL
SELECT d.source_system, d.source_identifier, 'dba', d.label FROM dba AS d JOIN ent AS e USING (source_system, source_identifier)
WHERE d.label IS NOT NULL AND d.label <> e.name
ORDER BY 1, 2, 3, 4
""").to_arrow_table()
    # One claim per candidate record, on its own record (holder NULL): every value P4 read, landed or not.
    claims = con.execute(f"""
SELECT 'clm-' || substr(sha256(concat_ws('|', '{SOURCE}', locator, source_system, source_identifier_raw, '', '', '')),
    1, 16) AS claim_id,
  source_system, source_identifier, source_identifier_raw AS raw_value, 'organization' AS entity_kind,
  CAST(NULL AS VARCHAR) AS holder_system, CAST(NULL AS VARCHAR) AS holder_identifier,
  regexp_replace(provenance_version, '^spicy-regs generations/([a-z0-9-]+)/([0-9a-f]{{12}}).*$', 'spicy-regs-\\1@\\2')
    AS claim_source,  -- the same spelling as _method()
  NULLIF(concat_ws('; ', flags, CASE WHEN NOT grammar_ok THEN 'grammar misfit' END), '') AS upstream_status,
  CAST(NULL AS DATE) AS valid_from, CAST(NULL AS DATE) AS valid_through, locator, '{sha}' AS source_sha256
FROM reg ORDER BY claim_id
""").to_arrow_table()
    landing = RegistrantLanding(entities, labels, claims, _ein_attributes(con, pins),
                                frozenset(pins[name].sha256 for name in (SOURCE, EIN_SOURCE)))
    for system, value, raw, locator, version, why in con.execute(f"""
SELECT source_system, source_identifier, source_identifier_raw, locator, provenance_version,
  CASE WHEN NOT grammar_ok THEN 'grammar' ELSE 'unnamed' END
FROM reg WHERE source_system IN ({", ".join(f"'{s}'" for s in ANCHORED)}) AND NOT owned
  AND (NOT grammar_ok OR name IS NULL) ORDER BY 1, 2
""").fetchall():
        category = "grammar-misfit" if why == "grammar" else "upstream-hold"
        method = _method(version)
        landing.queue.append({
            "queue_id": f"rq-{_sha16(category, 'organization', system, value, None, None, method, locator)}",
            "category": category,
            "reason": (f"value fails the {system} definition's pattern" if why == "grammar" else
                       "the record has a blank name; an entity needs a canonical name"),
            "entity_kind": "organization", "left_source_system": system, "left_source_identifier": value,
            "right_source_system": None, "right_source_identifier": None, "proposed": "identifier",
            "evidence_grade": None, "method_version": method, "locator": locator, "detail": f"raw {raw!r}",
            "source_sha256": sha,
        })
    for system, n, owned, bad, unnamed in con.execute("""
SELECT source_system, COUNT(*), COUNT(*) FILTER (WHERE owned), COUNT(*) FILTER (WHERE NOT grammar_ok),
  COUNT(*) FILTER (WHERE name IS NULL) FROM reg GROUP BY 1 ORDER BY 1
""").fetchall():
        landing.stats[f"{system}: candidate records"] = n
        landing.stats[f"{system}: already owned in the spine (not minted)"] = owned
        landing.stats[f"{system}: grammar misfits"] = bad
        landing.stats[f"{system}: blank names"] = unnamed
    for system, n in Counter(entities["anchor_system"].to_pylist()).items():
        landing.stats[f"{system}: entities minted"] = n
    for system in IDENTIFIER_ONLY:
        landing.stats[f"{system}: identifier-only (multiple scheme, no once_per_entity anchor; D8)"] = landing.stats[
            f"{system}: candidate records"]
    return landing


def _ein_attributes(con: Any, pins: Pins) -> pa.Table:
    """IRS 527 EINs (D7): one row per EIN with its 527 names; shared-EIN clusters feed the sponsor pattern."""
    ein = pins.table(EIN_SOURCE, ["source_identifier", "name", "attributes", "flags", "locator"])
    con.register("ein527", ein)
    sha = pins[EIN_SOURCE].sha256
    return con.execute(f"""
SELECT source_identifier AS ein, NULLIF(TRIM(name), '') AS org_name,
  CAST(json_extract(attributes, '$.form8871_filings') AS BIGINT) AS form8871_filings,
  CAST(json_extract(attributes, '$.distinct_names') AS BIGINT) AS distinct_names,
  array_to_string(CAST(json_extract(attributes, '$.names') AS VARCHAR[]), ' | ') AS names,
  contains(COALESCE(flags, ''), 'shared_ein_multiple_names') AS shared_ein_multiple_names,
  locator, '{sha}' AS source_sha256
FROM ein527 ORDER BY ein
""").to_arrow_table()


# I4/ss-xkvv: one bounded slot, matching _LANDING and @pinned_once. Ledger issuance only affects sec_person/sec
# (never BULK_SYSTEMS), so callers alternating ledgers pass the same `reserved` set; keeping 1 slot ensures a warm
# process never holds two ~0.9M-row Arrow table bundles in memory at once, and a re-pin drops the prior generation.
_REGISTRANTS = Slots(1)


def landed_registrants(patterns: tuple[tuple[str, str], ...], reserved: frozenset[tuple[str, str]],
                       pins: Pins) -> RegistrantLanding:
    """The registrant landing for these patterns and reserved identifiers, computed from and keyed by one pin
    snapshot (H3/I1: caller threads its one snapshot; a re-pin recomputes)."""
    return _REGISTRANTS.get((patterns, reserved, pins.key),
                            lambda: land_registrants(dict(patterns), reserved, pins), scope=pins.key)
