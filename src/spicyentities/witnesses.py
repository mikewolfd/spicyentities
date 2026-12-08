"""Witness bridge S1 (plans/witness-s1.md; ss-39zl): spicy-regs' identity_review decisions as source rows.

spicy-regs published 3,370 `person-identity-review/1` decisions (generation f6ca49bb, 2026-11-28), each pairing a
congressional-tech hearing appearance (`ct_witness_appearance`, the CT `witness_key`) with a Senate LDA lobbyist ID.
The owner approved the import as source rows with their rule versions and provenance intact, one logbook in this
catalog, and cross-source decisions naming CT witness_keys, never CT person_keys (approved-plan.md 2026-12-04).

The source rows land `internal_evidence_only` (they carry the hearing record's names and quotes):
- `source/identity-review-events`: every published event, its 28 columns verbatim, plus the pinned CT release's
  status of its witness_key (live, redirected one hop through witness_key_map, ambiguous, unresolved, absent).
- `source/ct-witness-appearances` and `source/ct-meetings`: the pinned CT release's rows for the appearances the
  import names (projected: no names, positions or biography text), the join surface of
  answers/witness-appearance-decisions.
- `linked/review-queue`: one row per accepted event (`identity-review-import`, closed when minted) and one held per pair
  the rule quarantined (`identity-review-quarantine`; spicy-regs never published those 553, read from the ss-39zl run's own
  output, pinned as wit-quarantine).

Mint on demand (owner ruling 3, 2026-12-06, OWNER-BATCH "BATCH 2 LANDED"; plans/witnesses.md D6). The owner ratified
the rule (AUDIT-20, 20/20 same, 2026-12-05): the accepted pairs land as positives by `owner:rule-ratification@2026-12-05`.
A positive lands only when both its sides sit on one entity (guard:positive-judgement-applied), so the people these
links touch are minted, and only they: one person per connected component of the ratified SAME pairs (witness_key and
LDA lobbyist ID nodes; 1,364 on the pin), each holding every witness_key and lobbyist ID of its component (both
`multiple`). Nothing but a ratified pair joins two nodes: the 553 quarantined pairs never do (they stay held), and a
redirected witness_key lands beside its live key only when a ratified pair already put the two in one component. The
person is anchored on its lowest LDA lobbyist ID (Senate-issued, never re-keyed; CT re-keys appearances on re-fetch),
named as the hearing record printed it most often. Its identifiers' L1 records are claims read from the events (one
per side of each event). Each accepted event's queue row closes under `owner-witness-ratified-minted`; the rows stay
as the record.

Re-grade and publication (owner ruling 4, 2026-12-06). The positives re-grade E4 -> E5 append-only (each E4 row is
retracted at REGRADED_AT beside its E5 successor), and the owner's rule `owner-witness-publication@2026-12-06`
publishes the ratified links: the people, their E5 positives, their identifiers and labels (which carry their person's
audience) and their answer rows. Unratified stays internal: a person holding any value a quarantined pair names (as
published or as its current key) stays internal_evidence_only with its positives and answer rows
(guard:witness-publication-ratified-only).

Rule versions stay as published (`rule`, `policy_version`: person-identity-review/1). Columns that require
METHOD_VERSION_PATTERN (`method_version`) carry the mapped form `spicy-regs-person-identity-review@1`.

The replay here is the oracle of the published hash chain, re-derived without importing spicy-regs: canonical JSON
(sort_keys, ensure_ascii=False, compact separators), event_id = sha256 of the event without its id, candidate_digest
= sha256 of the seven content fields (spicy-regs identity_review.PERSON_DIGEST_FIELDS, copied).
"""

from __future__ import annotations

import argparse
import io
import json
import re
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from refspec.spicyentities.keys import WITNESS_KEY_PATTERN

from spicyentities.bundles import Pins, load_pins
from spicyentities.guards import system_pattern
from spicyentities.landing import _normalized_name, _sha16
from spicyentities.rulings import WITNESS_PUBLICATION

SYSTEM = "ct_witness_appearance"
LOBBYIST = "lda_lobbyist"
RULE = "person-identity-review/1"
METHOD = "spicy-regs-person-identity-review@1"
RATIFIED_ACTOR = "owner:rule-ratification@2026-12-05"
RATIFIED_AT = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)  # the owner's ratification (OWNER-BATCH, AUDIT-20)
# REF-035 E4: a human (the owner) adjudicated the rule on an audited sample; the owner-adjudication tier.
RATIFIED_GRADE = "E4"
# Owner ruling 4 (2026-12-06): the ratified positives re-grade to E5, append-only: each E4 row takes retracted_at and
# a successor row (same pair and actor, grade E5) lands at REGRADED_AT (guard:judgement-history-preserved).
REGRADED_GRADE = "E5"
REGRADED_AT = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
MINTED_RULING = "owner-witness-ratified-minted"
# Owner sanity cap (ruling 3; raised by ruling 6, 2026-12-06, ss-37fx): the plan measured the largest component at 54
# nodes. Ordinary new hearings may grow one past 60, so a component over OVERSIZE_FLAG_NODES lands and writes one held
# review-queue flag row (OVERSIZE_CATEGORY) naming its anchor and node count; one over MAX_COMPONENT_NODES means the
# inputs changed under the landing, so it refuses rather than mint it.
MAX_COMPONENT_NODES = 150
OVERSIZE_FLAG_NODES = 60
OVERSIZE_CATEGORY = "witness-component-oversize"
OVERSIZE_RULING = "owner-witness-component-oversize-held"
INTERNAL = "internal_evidence_only"
PUBLISHABLE = "publishable"
SOURCE_ARTIFACT_DIGEST = "sha256:f6ca49bb1163fb6f50a16a710e3f31ea8a7611dc5b9d95ab57f50809aa0a1cee"
FAMILY = "person-identity-decisions"
TABLE = "person_identity_decisions.parquet"
CT_RELEASE = "679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf"
# The counts the plan measured on the pinned bytes (plans/witness-s1.md "Measured inputs"); the landing refuses others.
EXPECTED = {"events": 3370, "witness_keys": 3288, "lobbyists": 1408, "quarantined": 553}
# spicy-regs identity_review.PERSON_DIGEST_FIELDS (copied; never imported).
DIGEST_FIELDS = ("stated_name", "stated_org", "body_sha256", "page_or_offset", "quoted_span", "external_native_id",
                 "rule_version")
# The published columns: (column, where event_to_row reads it in the event JSON).
_EVENT_COLUMNS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("event_id", ("event_id",)), ("previous_event_id", ("previous_event_id",)),
    ("policy_version", ("policy_version",)), ("rule", ("rule",)), ("decision", ("decision",)),
    ("candidate_id", ("candidate", "candidate_id")), ("candidate_digest", ("candidate_digest",)),
    ("witness_key", ("witness_key",)), ("external_native_id", ("external_native_id",)),
    ("relation", ("scope", "relationship")), ("role", ("scope", "role")),
    ("stated_name", ("candidate", "stated_name")), ("stated_org", ("candidate", "stated_org")),
    ("body_sha256", ("candidate", "body_sha256")), ("page_or_offset", ("candidate", "page_or_offset")),
    ("quoted_span", ("candidate", "quoted_span")), ("release_id", ("candidate", "release_id")),
    ("source_generation_digest", ("candidate", "source_generation_digest")), ("reviewer", ("reviewer",)),
    ("decided_at", ("decided_at",)), ("reason", ("reason",)), ("valid_from", ("scope", "valid_from")),
    ("valid_to", ("scope", "valid_to")), ("validity_basis", ("scope", "validity_basis")),
)
PUBLISHED_COLUMNS = ("event_ordinal", *(name for name, _ in _EVENT_COLUMNS), "evidence_json", "scope_json",
                     "event_json")
STATUSES = ("live", "redirected", "ambiguous", "unresolved", "absent")
IMPORT_CATEGORY = "identity-review-import"
QUARANTINE_CATEGORY = "identity-review-quarantine"
NOT_IN_RELEASE = "witness-key-not-in-pinned-release"


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def digest(value: object) -> str:
    return "sha256:" + sha256(canonical(value)).hexdigest()


def _lookup(event: Mapping[str, Any], path: Sequence[str]) -> Any:
    value: Any = event
    for step in path:
        value = value.get(step) if isinstance(value, Mapping) else None
    return value


def lobbyist_id(external_native_id: str) -> str | None:
    """The LDA lobbyist ID of `lda_lobbyist:<id>`, or None for any other scheme or a misfit."""
    scheme, _, value = external_native_id.partition(":")
    pattern = system_pattern(LOBBYIST)
    return value if scheme == LOBBYIST and pattern is not None and re.fullmatch(pattern, value) else None


def replay_problems(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    """Every way the published table fails its own hash chain, digests, columns and grammars (empty when clean).

    Rows are read in event_ordinal order; the ordinals must run 0..n-1 (a swapped pair breaks the chain)."""
    problems: list[str] = []
    previous: str | None = None
    for position, row in enumerate(sorted(rows, key=lambda r: r["event_ordinal"])):
        where = f"event_ordinal {row['event_ordinal']}"
        if row["event_ordinal"] != position:
            problems.append(f"{where}: ordinal gap or repeat (expected {position})")
        try:
            event = json.loads(row["event_json"])
        except (TypeError, ValueError):
            problems.append(f"{where}: event_json is not JSON")
            continue
        body = {k: v for k, v in event.items() if k != "event_id"}
        if digest(body) != event.get("event_id"):
            problems.append(f"{where}: event_id does not recompute")
        if event.get("previous_event_id") != previous:
            problems.append(f"{where}: chain break (previous_event_id is not the prior event_id)")
        previous = event.get("event_id")
        candidate = event.get("candidate") or {}
        if digest({name: candidate.get(name) for name in DIGEST_FIELDS}) != event.get("candidate_digest"):
            problems.append(f"{where}: candidate_digest does not recompute")
        for column, path in _EVENT_COLUMNS:
            if row[column] != _lookup(event, path):
                problems.append(f"{where}: column {column} differs from event_json")
        for column, value in (("evidence_json", event.get("evidence")), ("scope_json", event.get("scope"))):
            if row[column] != canonical(value).decode("utf-8"):
                problems.append(f"{where}: column {column} differs from event_json")
        if row["rule"] != RULE or row["policy_version"] != RULE or candidate.get("rule_version") != RULE:
            problems.append(f"{where}: rule is not {RULE}")
        if candidate.get("subject_kind") != SYSTEM:
            problems.append(f"{where}: subject_kind is not {SYSTEM}")
        if not isinstance(row["witness_key"], str) or not re.fullmatch(WITNESS_KEY_PATTERN, row["witness_key"]):
            problems.append(f"{where}: witness_key misfits the RefSpec ct-witness-appearance-key grammar")
        if not isinstance(row["external_native_id"], str) or lobbyist_id(row["external_native_id"]) is None:
            problems.append(f"{where}: external ID is not lda_lobbyist:<lda-lobbyist-id grammar>")
        if row["decision"] not in ("accepted", "rejected", "revoked"):
            problems.append(f"{where}: unknown decision {row['decision']!r}")
    return problems


def quarantine_problems(rows: Sequence[Mapping[str, Any]], accepted: Iterable[tuple[str, str]]) -> list[str]:
    """Every way the quarantined partition fails its rule, grammars and content digests, or overlaps the accepted."""
    problems: list[str] = []
    accepted_pairs = set(accepted)
    seen: set[str] = set()
    for row in rows:
        where = f"quarantined {row.get('candidate_id')}"
        if row.get("rule_version") != RULE or row.get("subject_kind") != SYSTEM:
            problems.append(f"{where}: not a {RULE} {SYSTEM} candidate")
        if row.get("auto_publish_disposition") != "manual_review_quarantine" or not row.get("quarantine_reasons"):
            problems.append(f"{where}: not a manual_review_quarantine row with reasons")
        if digest({name: row.get(name) for name in DIGEST_FIELDS}) != row.get("content_digest"):
            problems.append(f"{where}: content_digest does not recompute")
        key, external = row.get("witness_key"), row.get("external_native_id")
        if not isinstance(key, str) or not re.fullmatch(WITNESS_KEY_PATTERN, key):
            problems.append(f"{where}: witness_key misfits the RefSpec grammar")
        if not isinstance(external, str) or lobbyist_id(external) is None:
            problems.append(f"{where}: external ID is not lda_lobbyist:<id>")
        if row.get("candidate_id") != f"lda_witness:{key}:{external}":
            problems.append(f"{where}: candidate_id is not lda_witness:<witness_key>:<external id>")
        if (key, external) in accepted_pairs:
            problems.append(f"{where}: also an accepted decision")
        if row.get("candidate_id") in seen:
            problems.append(f"{where}: repeated")
        seen.add(row.get("candidate_id"))
    return problems


def publication_problems(index: Mapping[str, Any], file_sha256: str, byte_size: int) -> list[str]:
    """The publication index names this exact file under the pinned family generation."""
    entry = index.get("families", {}).get(FAMILY, {})
    table = entry.get("tables", {}).get(TABLE, {})
    problems = []
    if entry.get("artifactDigest") != SOURCE_ARTIFACT_DIGEST:
        problems.append(f"publication index names {entry.get('artifactDigest')} for {FAMILY}, not the pin")
    if table.get("sha256") != f"sha256:{file_sha256}" or table.get("byteSize") != byte_size:
        problems.append("publication index digest or size differs from the pinned decisions file")
    return problems


@dataclass(slots=True)
class CtRelease:
    """The pinned CT release's appearances and key map, as the classification reads them."""

    live: dict[str, Mapping[str, Any]]  # current witness_key -> its appearance row (superseded_by null)
    superseded: dict[str, str | None]  # witness_key -> superseded_by, for rows CT still lists but superseded
    key_map: dict[str, Mapping[str, Any]]  # old_key -> its witness_key_map row
    person_keys: frozenset[str]
    chambers: dict[int, str]  # meeting event_id -> chamber


def ct_release(pins: Pins) -> CtRelease:
    manifest = json.loads(pins.bytes("wit-ct-manifest"))
    if manifest.get("release_id") != CT_RELEASE:
        raise ValueError(f"wit-ct-manifest is release {manifest.get('release_id')}, not the pinned {CT_RELEASE}")
    entries = {row["name"]: row for row in manifest["files"]}
    for pin, name in (("wit-ct-witnesses", "witnesses.parquet"), ("wit-ct-witness-key-map", "witness_key_map.parquet"),
                      ("wit-ct-meetings", "meetings.parquet")):
        if (entries[name]["sha256"], entries[name]["size"]) != (pins[pin].sha256, pins[pin].byte_size):
            raise ValueError(f"{pin} is not the {name} the CT release manifest names")
    witnesses = pq.read_table(io.BytesIO(pins.bytes("wit-ct-witnesses")),
                              columns=["witness_key", "person_key", "superseded_by", "occasion", "source", "event_id"])
    live: dict[str, Mapping[str, Any]] = {}
    superseded: dict[str, str | None] = {}
    for row in witnesses.to_pylist():
        if row["superseded_by"] is None:
            live[row["witness_key"]] = row
        else:
            superseded[row["witness_key"]] = row["superseded_by"]
    key_map = {row["old_key"]: row for row in pq.read_table(io.BytesIO(pins.bytes("wit-ct-witness-key-map"))).to_pylist()}
    meetings = pq.read_table(io.BytesIO(pins.bytes("wit-ct-meetings")), columns=["event_id", "chamber"]).to_pylist()
    chambers: dict[int, str] = {}
    for row in meetings:
        if chambers.setdefault(row["event_id"], row["chamber"]) != row["chamber"]:
            raise ValueError(f"CT meeting event_id {row['event_id']} names two chambers")
    person_keys = frozenset(p for p in witnesses.column("person_key").to_pylist() if p)
    return CtRelease(live, superseded, key_map, person_keys, chambers)


def classify(key: str, ct: CtRelease) -> tuple[str, str | None]:
    """A witness_key's status in the pinned release and its current key (one hop; None unless live or redirected).

    CT publishes two one-hop redirects: a row it still lists but superseded within the release (`superseded_by`, the
    same occasion read from another source; 38,311 rows of 679a3112) and a key of an earlier release
    (`witness_key_map`, unambiguous). Either lands `redirected` when its target is live; nothing walks a second hop."""
    if key in ct.live:
        return "live", key
    if key in ct.superseded:
        target = ct.superseded[key]
        return ("redirected", target) if target in ct.live else ("unresolved", None)
    mapped = ct.key_map.get(key)
    if mapped is None:
        return "absent", None
    if mapped["status"] == "unambiguous" and mapped["witness_key"] in ct.live:
        return "redirected", mapped["witness_key"]
    if mapped["status"] == "ambiguous":
        return "ambiguous", None
    return "unresolved", None


@dataclass(slots=True)
class WitnessLanding:
    events: list[dict[str, Any]] = field(default_factory=list)
    appearances: list[dict[str, Any]] = field(default_factory=list)
    meetings: list[dict[str, Any]] = field(default_factory=list)
    queue: list[dict[str, Any]] = field(default_factory=list)
    decided: dict[str, str] = field(default_factory=dict)
    reconcile: dict[str, Any] = field(default_factory=dict)
    # Mint on demand: one person spec per ratified component, its positives, and its identifiers' L1 claims.
    specs: list[dict[str, Any]] = field(default_factory=list)
    judgements: list[dict[str, Any]] = field(default_factory=list)
    claims: list[dict[str, Any]] = field(default_factory=list)


def _queue_id(category: str, left: tuple[str, str], right: tuple[str, str], locator: str) -> str:
    """landing._Lander.queue's id recipe: category, kind, both sides, method, locator."""
    return f"rq-{_sha16(category, 'person', *left, *right, METHOD, locator)}"


def _queue_row(category: str, reason: str, key: str, external: str, locator: str, detail: str, source_sha256: str,
               ) -> dict[str, Any]:
    left, right = sorted(((SYSTEM, key), (LOBBYIST, lobbyist_id(external) or external)))
    return {
        "queue_id": _queue_id(category, left, right, locator), "category": category, "reason": reason,
        "entity_kind": "person", "left_source_system": left[0], "left_source_identifier": left[1],
        "right_source_system": right[0], "right_source_identifier": right[1], "proposed": "positive",
        "evidence_grade": None, "method_version": METHOD, "locator": locator, "detail": detail,
        "source_sha256": source_sha256,
    }


def components(pairs: Iterable[tuple[str, str]]) -> list[tuple[list[str], list[str]]]:
    """Connected components of the bipartite graph the ratified pairs (witness_key, lobbyist ID) draw, each as
    (sorted witness_keys, lobbyist IDs in numeric order), ordered by lowest lobbyist ID. Union-find, near-linear."""
    parent: dict[tuple[str, str], tuple[str, str]] = {}

    def find(node: tuple[str, str]) -> tuple[str, str]:
        while (up := parent.setdefault(node, node)) != node:
            parent[node] = parent[up]
            node = parent[node]
        return node

    for key, lobbyist in pairs:
        parent[find((SYSTEM, key))] = find((LOBBYIST, lobbyist))
    groups: dict[tuple[str, str], list[tuple[str, str]]] = {}
    for node in parent:
        groups.setdefault(find(node), []).append(node)
    out = [(sorted(v for s, v in nodes if s == SYSTEM), sorted((v for s, v in nodes if s == LOBBYIST), key=int))
           for nodes in groups.values()]
    return sorted(out, key=lambda c: int(c[1][0]))


def mint(accepted: Sequence[Mapping[str, Any]], status: Mapping[str, tuple[str, str | None]], source_sha256: str,
         withheld: frozenset[tuple[str, str]] = frozenset(),
         ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Owner ruling 3: one person per ratified component, its positives, its identifiers' L1 claims, and (ruling 6)
    one held flag row per component over OVERSIZE_FLAG_NODES.

    Owner ruling 4 (2026-12-06): each positive lands twice, append-only: the E4 row of ruling 3, retracted at
    REGRADED_AT, and its E5 successor. The owner's publication rule (rulings.WITNESS_PUBLICATION) makes a component's
    person and its E5 positives publishable unless any of its nodes is `withheld` (a value an unratified, quarantined
    pair names): those stay internal_evidence_only, so a judgement is never more public than its person.

    Refuses a component over MAX_COMPONENT_NODES, a redirected key whose live key sits in another component (that
    would merge through CT's redirect, not a ratified pair), a blank stated name, and a positive whose two sides
    are not on one spec (they always are by construction; the check keeps it so)."""
    comps = components((row["witness_key"], lobbyist_id(row["external_native_id"])) for row in accepted)
    owner = {(SYSTEM, k): i for i, (keys, ids) in enumerate(comps) for k in keys}
    owner.update({(LOBBYIST, v): i for i, (_, ids) in enumerate(comps) for v in ids})
    held: dict[int, set[str]] = {i: set(keys) for i, (keys, _) in enumerate(comps)}
    for key in sorted({row["witness_key"] for row in accepted}):
        state, current = status[key]
        if state == "redirected" and current is not None:
            here, there = owner[(SYSTEM, key)], owner.get((SYSTEM, current))
            if there is not None and there != here:
                raise ValueError(f"Redirected witness_key {key} -> {current} would join two ratified components")
            held[here].add(current)
            owner[(SYSTEM, current)] = here
    if big := [(len(keys) + len(ids), ids[0]) for keys, ids in comps if len(keys) + len(ids) > MAX_COMPONENT_NODES]:
        raise ValueError(f"Ratified witness components over {MAX_COMPONENT_NODES} nodes (nodes, lowest lobbyist ID): "
                         f"{sorted(big, reverse=True)[:5]}; the inputs changed, refusing to mint")
    flags = [{
        "queue_id": f"rq-{_sha16(OVERSIZE_CATEGORY, 'person', LOBBYIST, ids[0], None, None, METHOD, None)}",
        "category": OVERSIZE_CATEGORY,
        "reason": f"ratified witness component over {OVERSIZE_FLAG_NODES} nodes (owner ruling 6, 2026-12-06): minted, "
                  "held for an owner read of its size",
        "entity_kind": "person", "left_source_system": LOBBYIST, "left_source_identifier": ids[0],
        "right_source_system": None, "right_source_identifier": None, "proposed": "positive", "evidence_grade": None,
        "method_version": METHOD, "locator": None,
        "detail": json.dumps({"anchor": f"{LOBBYIST}:{ids[0]}", "nodes": len(keys) + len(ids),
                              "witness_keys": len(keys), "lobbyist_ids": len(ids)}, sort_keys=True),
        "source_sha256": source_sha256,
    } for keys, ids in comps if len(keys) + len(ids) > OVERSIZE_FLAG_NODES]
    names: dict[int, Counter[str]] = {i: Counter() for i in range(len(comps))}
    for row in accepted:
        names[owner[(SYSTEM, row["witness_key"])]][(row["stated_name"] or "").strip()] += 1
    audience = {i: INTERNAL if ({(SYSTEM, k) for k in held[i]} | {(LOBBYIST, v) for v in ids}) & withheld
                else PUBLISHABLE for i, (_, ids) in enumerate(comps)}
    specs = []
    for i, (_, ids) in enumerate(comps):
        name = min(names[i].items(), key=lambda item: (-item[1], item[0]))[0]
        if not name:
            raise ValueError(f"Ratified witness component of lda_lobbyist {ids[0]} has a blank stated name")
        anchor = (LOBBYIST, ids[0])
        specs.append({
            "kind": "person", "anchor": anchor,
            "row": {"canonical_name": name, "normalized_name": _normalized_name(name), "birth_year": None,
                    "primary_role": "hearing_witness", "status": "active", "audience": audience[i]},
            "identifiers": [(LOBBYIST, v, (LOBBYIST, v) == anchor, None, None) for v in ids]
                           + [(SYSTEM, k, False, None, None) for k in sorted(held[i])],
            "labels": [("canonical", name, None, None)],
        })
    judgements, claims = [], []
    for row in accepted:
        key, external = row["witness_key"], row["external_native_id"]
        lobbyist = lobbyist_id(external)
        if owner[(SYSTEM, key)] != owner[(LOBBYIST, lobbyist)]:
            raise ValueError(f"Ratified pair {key} ~ {external} does not land on one minted person")
        locator = f"spicy-regs:person_identity_decisions#{row['event_id']}"
        ratified = {
            "kind": "person", "left": (SYSTEM, key), "right": (LOBBYIST, lobbyist), "judgement": "positive",
            "grade": RATIFIED_GRADE, "method": METHOD, "created_at": RATIFIED_AT, "actor": RATIFIED_ACTOR,
            "audience": INTERNAL,
            "rationale": f"{row['reason']} Evidence: {row['evidence_json']} Decided {row['decided_at']} by "
                         f"{row['reviewer']} ({locator}); {RULE} ratified by the owner 2026-12-05 (AUDIT-20, 20/20 same).",
        }
        tier = audience[owner[(SYSTEM, key)]]
        judgements += [{**ratified, "retracted_at": REGRADED_AT}, {
            **ratified, "grade": REGRADED_GRADE, "created_at": REGRADED_AT, "audience": tier,
            "rationale": f"{ratified['rationale']} Re-graded E4 -> E5 by owner ruling 4 (2026-12-06); "
                         + (f"publishable under {WITNESS_PUBLICATION}." if tier == PUBLISHABLE else
                            f"held internal under {WITNESS_PUBLICATION}: a quarantined pair names this person."),
        }]
        for system, raw, value in ((SYSTEM, key, key), (LOBBYIST, external, lobbyist)):
            claims.append({
                "claim_id": f"clm-{_sha16('wit-decisions', locator, system, raw, None, None, None)}",
                "source_system": system, "source_identifier": value, "raw_value": raw, "entity_kind": "person",
                "holder_system": None, "holder_identifier": None, "claim_source": METHOD, "upstream_status": None,
                "valid_from": None, "valid_through": None, "locator": locator, "source_sha256": source_sha256,
            })
    return specs, judgements, claims, flags


def landed_witnesses(pins: Pins | None = None, *, ledger: Any = None) -> WitnessLanding:
    """The S1 rows (and S2 `person-identity-review/2` quarantined-pair recovery when `wit-ct-people` and
    `wit-audit-v2` are pinned); refuses any replay, publication, grammar or count mismatch."""
    pins = load_pins() if pins is None else pins
    decisions = pins["wit-decisions"]
    rows = pq.read_table(io.BytesIO(pins.bytes("wit-decisions"))).to_pylist()
    if not rows or tuple(rows[0]) != PUBLISHED_COLUMNS:
        raise ValueError("wit-decisions does not carry the 28 published columns in order")
    problems = replay_problems(rows)
    problems += publication_problems(json.loads(pins.bytes("wit-publication-index")), decisions.sha256,
                                     decisions.byte_size)
    quarantined = json.loads(pins.bytes("wit-quarantine"))
    problems += quarantine_problems(quarantined, ((r["witness_key"], r["external_native_id"]) for r in rows))
    ct = ct_release(pins)
    keys = {r["witness_key"] for r in rows} | {r["witness_key"] for r in quarantined}
    if clash := sorted(keys & ct.person_keys):
        problems.append(f"{len(clash)} witness_keys equal a CT person_key in the pinned release, e.g. {clash[:3]}")
    counts = {"events": len(rows), "witness_keys": len({r["witness_key"] for r in rows}),
              "lobbyists": len({r["external_native_id"] for r in rows}), "quarantined": len(quarantined)}
    if counts != EXPECTED:
        problems.append(f"counts {counts} differ from the plan's measured {EXPECTED}")
    if problems:
        raise ValueError(f"Witness S1 import refused ({len(problems)} problems): " + "; ".join(problems[:10]))

    status = {key: classify(key, ct) for key in keys}
    out = WitnessLanding()
    reason_accepted = (f"the owner ratified {RULE} (AUDIT-20, 20/20 same, 2026-12-05): this accepted decision landed "
                       f"as a positive judgement by {RATIFIED_ACTOR} on the person minted for its ratified component "
                       "(mint on demand, owner 2026-12-06)")
    for row in sorted(rows, key=lambda r: r["event_ordinal"]):
        state, current = status[row["witness_key"]]
        out.events.append({**row, "source_artifact_digest": SOURCE_ARTIFACT_DIGEST, "ct_release_pinned": CT_RELEASE,
                           "witness_key_status": state, "witness_key_current": current, "audience": INTERNAL,
                           "source_sha256": decisions.sha256})
        if row["decision"] != "accepted":
            continue
        locator = f"spicy-regs:person_identity_decisions#{row['event_id']}"
        detail = json.dumps({"reviewer": row["reviewer"], "candidate_digest": row["candidate_digest"],
                             "validity_basis": row["validity_basis"], "witness_key_status": state,
                             **({"hold": NOT_IN_RELEASE} if current is None else {})}, sort_keys=True)
        queued = _queue_row(IMPORT_CATEGORY, reason_accepted if current else f"{NOT_IN_RELEASE}; {reason_accepted}",
                            row["witness_key"], row["external_native_id"], locator, detail, decisions.sha256)
        out.queue.append(queued)
        out.decided[queued["queue_id"]] = MINTED_RULING

    v2_reconcile: dict[str, Any] | None = None
    has_v2_people = "wit-ct-people" in pins
    has_v2_audit = "wit-audit-v2" in pins
    if has_v2_people != has_v2_audit:
        missing = [key for key in ("wit-ct-people", "wit-audit-v2") if key not in pins]
        raise ValueError(f"Partial Wave 2 witness pin set: missing {missing}")
    if has_v2_people and has_v2_audit:
        from spicyentities.ledger import load_ledger
        from spicyentities.witness_v2 import (
            MINTED_RULING_V2,
            recover_quarantined_witnesses,
            refresh_v1_judgements,
        )

        active_ledger = load_ledger() if ledger is None else ledger
        v2 = recover_quarantined_witnesses(pins, ledger=active_ledger)
        out.queue.extend(v2.queue)
        out.decided.update(v2.decided)
        if len(out.decided) != len(out.queue):
            raise ValueError("Two witness queue rows share an id")
        _, v1_judgements, v1_claims, _ = mint(
            [r for r in rows if r["decision"] == "accepted"], status, decisions.sha256, v2.withheld,
        )
        refreshed_v1 = refresh_v1_judgements(v1_judgements, v2.component_audience)
        for row_j in refreshed_v1:
            if row_j.get("retracted_at") is None and row_j["audience"] == INTERNAL:
                row_j["rationale"] = row_j["rationale"].replace(
                    f"publishable under {WITNESS_PUBLICATION}.",
                    f"held internal under {WITNESS_PUBLICATION}: a remaining quarantined pair names this person.",
                )
        out.specs = v2.specs
        out.judgements = refreshed_v1 + v2.judgements
        out.claims = v1_claims + v2.claims
        if sum(j.get("retracted_at") is None and j["method"] == METHOD for j in out.judgements) != sum(
                q == MINTED_RULING for q in out.decided.values()):
            raise ValueError("Every closed v1 ratified queue row needs its landed positive")
        if sum(j.get("retracted_at") is None and j["method"] != METHOD for j in out.judgements) != sum(
                q == MINTED_RULING_V2 for q in out.decided.values()):
            raise ValueError("Every closed v2 ratified queue row needs its landed positive")
        v2_reconcile = v2.reconcile
    else:
        quarantine_sha = pins["wit-quarantine"].sha256
        for cand in sorted(quarantined, key=lambda c: c["candidate_id"]):
            state, _ = status[cand["witness_key"]]
            reasons = ", ".join(cand["quarantine_reasons"])
            detail = json.dumps({"quarantine_reasons": cand["quarantine_reasons"], "content_digest": cand["content_digest"],
                                 "hearing_date": cand.get("hearing_date"), "temporal_gap_years": cand.get("temporal_gap_years"),
                                 "lda_filing_years": cand.get("lda_filing_years"), "witness_key_status": state},
                                sort_keys=True)
            queued = _queue_row(QUARANTINE_CATEGORY, f"the rule quarantined this pair for manual review ({reasons}); never "
                                "decided, so held for an individual read (owner 2026-12-05)", cand["witness_key"],
                                cand["external_native_id"], f"spicy-regs:ss-39zl-quarantined-v2#{cand['candidate_id']}",
                                detail, quarantine_sha)
            out.queue.append(queued)
            out.decided[queued["queue_id"]] = "owner-witness-quarantine-held"
        if len(out.decided) != len(out.queue):
            raise ValueError("Two witness queue rows share an id")
        # Owner publication rule: a value an unratified (quarantined) pair names, as published or as its current key,
        # keeps the person holding it internal.
        withheld = frozenset(node for cand in quarantined for node in (
            (SYSTEM, cand["witness_key"]), (SYSTEM, status[cand["witness_key"]][1]),
            (LOBBYIST, lobbyist_id(cand["external_native_id"]))) if node[1] is not None)
        out.specs, out.judgements, out.claims, flags = mint([r for r in rows if r["decision"] == "accepted"], status,
                                                            decisions.sha256, withheld)
        out.queue += flags
        out.decided.update(dict.fromkeys((flag["queue_id"] for flag in flags), OVERSIZE_RULING))
        if sum(j["grade"] == REGRADED_GRADE for j in out.judgements) != sum(q == MINTED_RULING for q in out.decided.values()):
            raise ValueError("Every closed ratified queue row needs its landed positive")

    # The join surface: the pinned CT rows of every current key, and the chamber of each meeting they name.
    current = sorted({c for _, c in status.values() if c is not None})
    for key in current:
        row = ct.live[key]
        out.appearances.append({"witness_key": key, "person_key": row["person_key"], "occasion": row["occasion"],
                                "source": row["source"], "event_id": row["event_id"], "audience": INTERNAL,
                                "source_sha256": pins["wit-ct-witnesses"].sha256})
    for event_id in sorted({a["event_id"] for a in out.appearances if a["event_id"] is not None}):
        if event_id in ct.chambers:
            out.meetings.append({"event_id": event_id, "chamber": ct.chambers[event_id],
                                 "source_sha256": pins["wit-ct-meetings"].sha256})

    accepted_keys = {r["witness_key"] for r in rows}
    by_status = Counter(status[k][0] for k in accepted_keys)
    out.reconcile = {
        "source": {"artifactDigest": SOURCE_ARTIFACT_DIGEST, "fileSha256": decisions.sha256, "bytes": decisions.byte_size},
        "ctRelease": CT_RELEASE,
        "rows": counts["events"], "decisions": dict(Counter(r["decision"] for r in rows)),
        "witness_keys": counts["witness_keys"], "lobbyist_ids": counts["lobbyists"],
        "witness_key_status": {s: by_status.get(s, 0) for s in STATUSES},
        "ct_person_keys_reached": len({ct.live[status[k][1]]["person_key"] for k in accepted_keys
                                       if status[k][1] is not None and ct.live[status[k][1]]["person_key"]}),
        "quarantined": {"pairs": counts["quarantined"],
                        "witness_keys": len({c["witness_key"] for c in quarantined}),
                        "witness_key_status": dict(Counter(status[c["witness_key"]][0] for c in quarantined)),
                        "reasons": dict(Counter(", ".join(c["quarantine_reasons"]) for c in quarantined))},
        "replay_mismatches": {"event_id": 0, "candidate_digest": 0, "chain": 0, "column_vs_event": 0},
        "join_surface": {"appearances": len(out.appearances), "meetings": len(out.meetings),
                         "meetings_by_chamber": dict(Counter(m["chamber"] for m in out.meetings))},
        "queue": dict(Counter(q["category"] for q in out.queue)),
        "minted": {"people": len(out.specs), "positives": sum(j.get("retracted_at") is None for j in out.judgements),
                   "judgement_rows": len(out.judgements), "claims": len(out.claims),
                   "audience": dict(Counter(spec["row"]["audience"] for spec in out.specs)),
                   "identifiers": dict(Counter(i[0] for spec in out.specs for i in spec["identifiers"])),
                   "largest_person_identifiers": max((len(spec["identifiers"]) for spec in out.specs), default=0)},
        **({"v2": v2_reconcile} if v2_reconcile is not None else {}),
    }
    if sum(out.reconcile["witness_key_status"].values()) != EXPECTED["witness_keys"]:
        raise ValueError("The witness_key status partition does not sum to the distinct keys")
    return out


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    rec = sub.add_parser("reconcile", help="replay the pinned import and write reconcile.json (T2)")
    rec.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    landing = landed_witnesses()
    args.out.write_text(json.dumps(landing.reconcile, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(landing.reconcile, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
