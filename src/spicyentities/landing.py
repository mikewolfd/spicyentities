"""Land the Phase 2 acquisition bundles (ss-kssi) as catalog entities, identifiers and judgements.

The owner-approved ADJUDICATION sheet (2026-12-04) rules every choice here:
systems and multiplicity (A), evidence grades (B: E4 maintained community
crosswalks, E3 Wikidata, E2 a publisher mapping its own IDs), holds (C: nothing
flagged lands as a guess) and modeling (D). The bundles are read through their
digest pins (`bundles.py`); nothing here fetches.

Admission is one rule applied to every source: an identifier lands on an entity
only if no other entity owns the value and, for a once_per_entity system, the
entity holds no other current value; a judgement lands only when both its sides
landed on one entity. Everything a bundle asserted that fails the rule, and
every bundle's own hold, goes to `linked/review-queue` with its reason, except
the assertions the sheet already rejected or that name nothing in the spine,
which the coverage report counts.

The landing is a pure function of the pinned bytes: entity specs in the seed's
shape (`_seed_data._entity_specs`), judgement specs, L1 claims and queue rows.
"""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from functools import cache
from hashlib import sha256
from typing import Any
from urllib.parse import unquote


import pyarrow as pa

from spicyentities.bundles import OneSlot, Pins, load_pins
from spicyentities.guards import judgement_id, system_multiplicity, system_pattern
from spicyentities.label_hygiene import is_poison_org_label
from spicyentities.ledger import Ledger, load_ledger
from spicyentities.names import normalize_name
from spicyentities.relationships import RL4_METHOD, landed_insiders
from spicyentities.rulings import S8_CONFIRMED_PERSONS, S8_REKIND_SINCE, S8_REKINDED, SHEET, TRUST_MARKERS

# REF-035 tiers per source (ADJUDICATION B); a lower tier is the stronger claim.
GRADE_P1 = "E4"  # congress-legislators: maintained community crosswalk
GRADE_P2 = "E4"  # Voteview and DIME: maintained crosswalks
GRADE_WIKIDATA = "E3"
GRADE_PUBLISHER = "E2"
ACTOR = "reconciler:ss-kssi"
# Verified wrong-person pairs land as negatives (PHASE2-DECISIONS section 4, plan D6), so the
# merge guard refuses any later merge of their sides and a re-assertion goes to the queue.
NEGATIVE_ACTOR = "reconciler:ss-kssi-cc"
P2_NEGATIVE_METHOD = "p2-voteview-crosscheck@2026-12-04"
VOTEVIEW_R2_METHOD = "voteview@2026-12-06"
VOTEVIEW_R2_PINS = ("voteview-r2-receipts", "voteview-r2-members", "voteview-r2-diff")
TRUST_TITLE = re.compile(TRUST_MARKERS)
OTHER_ROLE_RULINGS = {"A": "e3-s5-other-role-landed", "C": "e3-s5-former-role-landed"}
PUBLIC = "publishable"
INTERNAL = "internal_evidence_only"
# P1 upstream keys that land under another system (sheet A).
P1_SYSTEM_ALIASES = {"house_history_alternate": "house_history"}
# P5 scheme spellings: Wikidata QIDs on organizations are wikidata_org (guard:system-single-kind).
P5_SCHEMES = {"ipeds_unitid": "ipeds_unitid", "opeid": "opeid", "ror": "ror", "wikidata_qid": "wikidata_org",
              "ein": "ein"}
P5_RECORD_SYSTEMS = {"ipeds": "ipeds_unitid", "ipeds_system": "ipeds_system", "ror": "ror",
                     "wikidata": "wikidata_org"}
# P4 (GLEIF): a publisher (GLEIF) mapping its own LEIs onto the registration authority's IDs is E2.
GLEIF_METHOD = "gleif-edgar@2026-12-04"
FDIC_METHOD = "gleif-fdic@2026-12-04"
FDIC_CREATED = datetime(2026, 12, 4, 8, 0, tzinfo=UTC)  # the GLEIF golden copy the FDIC pages were read from
HD_LATEST_YEAR = 2024  # HD2024 is the latest published IPEDS directory (HD2025 404s)
# A re-issued UnitID split by era (sheet D4): the earlier holder is its own entity,
# keyed by its Wikidata item, holding the value as ipeds_unitid_previous.
UNITID_ERA_SPLITS: Mapping[str, tuple[int, str, str]] = {
    "118888": (2022, "Q638859", "Mills College"),
}
# R5: organization markers the RL4 issuance rule (relationships.ORG_TOKENS) does not settle; a person owner whose
# name carries one is reviewed before minting (corporate suffixes in several languages, "Holding", "Securities").
# The closing boundary accepts both closures (G2): `\b` or "no word character follows". For a marker ending in a
# letter the two agree. After a dotted suffix's final period `\b` needs a letter next (an acronym continuing: "Acme
# S.A.B. de C.V.", "S.a.r.l."), and `(?!\w)` needs anything else ("Acme S.A." at the end or before a space; F1); a
# match under either is a hit, so the set is a superset of both. SARL undotted is its own marker.
REVIEW_ORG_MARKERS = re.compile(
    r"(?i)\b(trust|trustee|fund|funds|l\.?l\.?c\.?|l\.?p\.?|inc\.?|corp|corporation|company|co\.|partners|"
    r"partnership|capital|holdings?|group|bank|associates|foundation|estate|plc|limited|ltd|n\.v\.|s\.a\.|"
    r"s\.?a\.?r\.?l\.?|gmbh|ag|"
    r"llp|advisors?|advisers?|management|ventures?|investments?|securities|financial|equity|insurance|assets?)"
    r"(?:\b|(?!\w))")
# R14: owner adjudications of Category A (2026-12-05, after the re-verification in EST/A-REVERIFY.md, pinned as
# est-a-reverify). Owner-grade rows: each replaces the bundle's own judgement on the pair, which is kept and
# retracted (append-only history). (kind, left, right, judgement, section of the evidence file, rationale)
OWNER_ACTOR = "owner:adjudication"
OWNER_METHOD = "owner-adjudication@2026-12-05"
OWNER_AT = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)
OWNER_EVIDENCE = "est-a-reverify"
OWNER_VERDICTS: tuple[tuple[str, Node, Node, str, str, str], ...] = (
    ("organization", ("ipeds_unitid", "241377"), ("wikidata_org", "Q5039438"), "positive", "section 1",
     "Caribbean University is one FSA institution (OPEID6 012525): its main location 01252500, the OPEID IPEDS "
     "gives 241377, is named Caribbean University, with three additional locations; IPEDS has no whole-institution "
     "UNITID and no F1SYSCOD system (-2), so the main-location UNITID is the university's IPEDS record."),
    ("person", ("bonica_rid", "cand181237"), ("icpsr", "14100"), "positive", "section 2",
     "The rid's only federal row (fd1980) carries FEC S8OK00019, Dewey F. Bartlett's 1978 Senate candidacy with his "
     "senator's office account, and supplies ICPSR 14100: the link is scoped to that record. Its 2004-2016 rows "
     "are Dewey F. Bartlett Jr. (queued as mixed-upstream-record)."),
    ("organization", ("ipeds_unitid", "251242"), ("opeid", "02608500"), "positive", "section 3",
     "IPEDS HD2002 251242 and FSA PEPS 02608500 share DUNS 859183113, president Ken (Kenneth A.) Webb and phone "
     "409-833-6161: one institution (Delta Career Institute, Beaumont TX, closed 2000-05-31). The Poway CA address "
     "in HD2002 is an upstream IPEDS error."),
    ("organization", ("ipeds_unitid", "157465"), ("wikidata_org", "Q5243247"), "positive", "section 4",
     "IPEDS named 157465 plain DAYMAR COLLEGE in 2002-2006 and FSA names its main location 00931300 the same; every "
     "identifier on Q5243247 (P1771, ROR 006hpkx89, GRID, ISNI) is the Owensboro institution."),
    ("organization", ("ror", "https://ror.org/036554539"), ("wikidata_org", "Q7895038"), "negative", "section 5",
     "ROR 036554539 is UAB Medicine, the health system (type healthcare, parent University of Alabama System, no "
     "Wikidata id); ROR withdrew the School of Medicine's own record 012d2pf35 into UAB 008s83205. The Wikidata "
     "P6782 on the school item is one-directional."),
    # ss-scgs: the owner's Heffernan ruling (owner questions round 2026-12-05, after web research).
    ("person", ("bioguide", "H000443"), ("icpsr", "4279"), "positive", "Owner rulings item 1",
     "James J. Heffernan: every biographical source gives 1888-11-08 to 1967-01-27, NY-5 then NY-11, matching "
     "ICPSR 4279's seats exactly; no source supports an 1879-born congressman Heffernan. Voteview's 1879 birth year "
     "for ICPSR 4279 is a corrupted-year data error (queued as upstream-data-error)."),
)
# The evidence file each verdict cites (default: EST/A-REVERIFY.md, the R14 memo) and the pin that carries it.
OWNER_VERDICT_EVIDENCE: Mapping[tuple[str, Node, Node], tuple[str, str]] = {
    ("person", ("bioguide", "H000443"), ("icpsr", "4279")): ("EST/ESTIMATE.md (v3) and EST/topup-b2", "est-estimate-md"),
}
def capture_digest(a: Assertion, *, source_sha256: str | None = None) -> str:
    """Content digest of one capture beyond its pair, method and locator: capture time, grade, rationale and
    source identity (pinned file name and, when supplied, its bytes digest)."""
    return _sha16(a.created_at.astimezone(UTC).isoformat(), a.grade, a.rationale, a.source, source_sha256)


def capture_detail(a: Assertion) -> str:
    """Review-queue detail carrying capture time beside the rationale, so two captures differing only in capture
    time are cleanly distinguishable in row detail (not identical in every column except `queue_id`)."""
    captured = a.created_at.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return f"captured_at={captured}; {a.rationale}" if a.rationale else f"captured_at={captured}"

# R14 attribute corrections the owner adjudicated (append-safe: the entity keeps its ID).
OWNER_CORRECTIONS: Mapping[str, dict[str, Any]] = {
    "251242": {"state": "TX", "status": "inactive", "closed": date(2000, 5, 31),
               "evidence": "owner adjudication 2026-12-05 (EST/A-REVERIFY.md section 3): FSA PEPS OPEID 02608500 "
                           "closed 2000-05-31, Beaumont TX; the IPEDS HD2002 address (Poway, CA) is an upstream "
                           "IPEDS error, not a campus location"},
}
# R14: ROR records the owner split from the item they were attached to, minted as their own organization.
OWNER_SPLIT_RORS: Mapping[str, tuple[str, str, str]] = {
    "https://ror.org/036554539": ("UAB Medicine", "healthcare_organization", "https://ror.org/051fvmk98"),
}
# The constructed seed fixture's CIK (_seed_data): not real, never joined to a bundle (ACQ-RL4 BUNDLE.md).
SEED_FIXTURE_CIKS = frozenset({"9999999901"})
# GOV-B (plans/gov-bodies.md GB3): the pins its committee and court rows rest on.
CT_COMMIT = "f623d36af2ac"  # CT's House committee-code normalizer (meeting_records blob 4de7b7950a65)
CONGRESS_GOV_PIN = "f58afaf8d388"  # spicy-regs committee-rosters generation of congress.gov's committees
COMMITTEE_METHOD = f"congress-gov-committees@{CONGRESS_GOV_PIN}"
COURTS_METHOD = "courtlistener-bulk@2026-06-30"
COURT_LABEL_METHOD = "courts-db-and-fjc-seat-prefix@0.10.28+152dd09f55a9"
# Committees congress.gov publishes under more than one code (GOV-B BUNDLE.md GA4 decision 5).
DUPLICATE_COMMITTEE_CODES = (("jjec00", "jsec00"), ("jhje00", "jsec00"), ("htde00", "jtdr00"))


def _sha16(*parts: object) -> str:
    return sha256("|".join("" if p is None else str(p) for p in parts).encode("utf-8")).hexdigest()[:16]


def person_issuance(name: str, *, org_holds_cik: bool, issued: bool) -> tuple[list[str], bool]:
    """R5/F1: the one issuance decision for an SEC reporting owner the token rule made a person: (doubts, mint).

    A person needs affirmative evidence. A CIK a landed organization already holds, a blank name, or an
    organization marker the issuance rule missed is a doubt, and a doubted owner is held for review. One the
    ledger already issued stays (the ledger is append-only; review decides by judgement); an unseen one is not
    minted.
    """
    doubts = [why for why, hit in (("a landed sec organization holds the CIK", org_holds_cik),
                                    ("blank name", not name.strip()),
                                    ("organization marker in the name", REVIEW_ORG_MARKERS.search(name) is not None))
              if hit]
    return doubts, issued or not doubts


def rl4_org_owner_classification(name: str) -> tuple[str, str]:
    """ss-q1o3 / ss-szz0: classify an unminted RL4 organization reporting owner into ``(org_kind, audience)``.

    Delegates to ``sec_owner_kind.rl4_owner_org_classification`` so verified institutional corporate SEC EDGAR
    filers mint as ``sec_registrant`` with ``audience="publishable"`` under ``rulings.PUBLIC_FEDERAL_RECORDS``,
    while trusts, GRATs, dated trust instruments, estates, and family private vehicles (family foundations,
    family LPs, family LLCs, family holdings/offices) ALWAYS mint as ``sec_reporting_trust`` with
    ``audience="internal_evidence_only"`` (fail-closed privacy).
    """
    from spicyentities.sec_owner_kind import rl4_owner_org_classification

    return rl4_owner_org_classification(name)


def dime_surname(rationale: str) -> str:
    """The surname DIME gives a rid, from P2's rationale ("... under bonica.rid cand1 (surname, first ...")."""
    match = re.search(r"under bonica\.rid [a-z0-9]+ \(([^,]+), ", rationale)
    if match is None:
        raise ValueError(f"E3 s9: no DIME surname in {rationale!r}")
    return match[1]


def gleif_flag_ruling(status: str, entity_status: str | None, flags: set[str]) -> str | None:
    """E3 section 1: the ruling that lands a flagged GLEIF record, or None (it stays held under no ruling, which
    refuses the build: a new flag shape needs its own ruling). The unpadded CIK is normalized on read."""
    if status == "LAPSED" and entity_status == "ACTIVE" and not flags - {"lei_registration_lapsed"}:
        return "e3-s1-lapsed-landed"
    if status == "RETIRED" and not flags - {"lei_registration_retired", "entity_status_inactive",
                                            "cik_unpadded_in_source"}:
        return "e3-s1-retired-landed"
    if status == "ISSUED" and entity_status in (None, "NULL") and not flags - {"entity_status_null"}:
        return "e3-s1-issued-landed"
    return None


def _timestamp(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)


def _year_start(year: str | int | None) -> date | None:
    return date(int(year), 1, 1) if year not in (None, "") else None


def _year_end(year: str | int | None) -> date | None:
    """The last day a directory year shows a value; None while the latest directory still shows it."""
    if year in (None, "") or int(year) >= HD_LATEST_YEAR:
        return None
    return date(int(year), 12, 31)


@cache
def _pattern(system: str) -> re.Pattern[str] | None:
    pattern = system_pattern(system)
    return re.compile(pattern) if pattern else None


@cache
def once_per_entity(system: str) -> bool:
    return system_multiplicity(system) == "once_per_entity"


def normalize(system: str, raw: str) -> str:
    """A value in its system's canonical form (ADJUDICATION D5: Ballotpedia titles take spaces)."""
    value = raw.strip()
    if system in ("ballotpedia", "wikipedia"):
        value = unquote(value).replace("_", " ").strip()
    elif system == "ror" and not value.startswith("https://"):
        value = f"https://ror.org/{value}"
    elif system == "opeid" and value.isdigit():
        value = value.zfill(8)
    elif system == "sec" and value.isdigit():
        value = value.zfill(10)  # a CIK is canonical 10-digit zero-padded (sec-cik); GLEIF carries 5 unpadded
    return value


def grammar_ok(system: str, value: str) -> bool:
    pattern = _pattern(system)
    return pattern is None or pattern.fullmatch(value) is not None


def _normalized_name(name: str) -> str:
    return normalize_name(name)


Node = tuple[str, str]  # (source_system, source_identifier)


@dataclass(slots=True)
class Assertion:
    """One bundle's claim that two identifiers denote one entity."""

    kind: str
    left: Node
    right: Node
    grade: str
    method: str
    created_at: datetime
    rationale: str
    locator: str | None
    source: str  # pinned bundle file name
    corroborated_by: list[str] = field(default_factory=list)

    @property
    def pair(self) -> tuple[str, Node, Node]:
        left, right = sorted((self.left, self.right))
        return self.kind, left, right


@dataclass(slots=True)
class Landing:
    specs: list[dict[str, Any]] = field(default_factory=list)
    judgements: list[dict[str, Any]] = field(default_factory=list)
    corroborations: list[dict[str, Any]] = field(default_factory=list)
    queue: list[dict[str, Any]] = field(default_factory=list)
    claims: list[dict[str, Any]] = field(default_factory=list)
    stats: dict[str, Counter[str]] = field(default_factory=lambda: defaultdict(Counter))
    # E3 (rulings.py): queue_id -> the ruling the landing applied to that row, and the identifier attributes it set.
    decided: dict[str, str] = field(default_factory=dict)
    attributes: list[dict[str, Any]] = field(default_factory=list)
    # Wave 2 (ss-szz0): CourtListener + SCDB judicial landing (non-A3 bulk people & claims consumed by _seed_data).
    cl_scdb: Any = None
    # Wave 3A (ss-uwj0): Civilian Senate Presidential Nominations landing (exec bulk people, edges, mentions, claims).
    nominations: Any = None


def _intervals_overlap(
    vf1: date | None,
    vt1: date | None,
    vf2: date | None,
    vt2: date | None,
) -> bool:
    """Inclusive date-interval overlap where None means unbounded."""
    return (vt1 is None or vf2 is None or vt1 >= vf2) and (vt2 is None or vf1 is None or vt2 >= vf1)


class Index:
    """Entities under construction: each value has one owner, each once_per_entity system disjoint intervals."""

    def __init__(self, landing: Landing, queue: Callable[..., None]) -> None:
        self.landing = landing
        self.queue = queue
        self.specs: dict[Node, dict[str, Any]] = {}
        self.owner: dict[tuple[str, Node], Node] = {}  # (kind, node) -> entity anchor
        self.once_intervals: dict[tuple[Node, str], list[tuple[str, date | None, date | None]]] = {}
        # E3 section 6: values that are attributes, never identifiers or merge keys (shared OPEIDs). attach refuses them.
        self.never_keys: set[Node] = set()

    def add_entity(self, spec: dict[str, Any]) -> None:
        anchor = spec["anchor"]
        if not grammar_ok(*anchor):
            raise ValueError(f"Anchor {anchor} fails its system's pattern; check grammar before minting")
        self.specs[anchor] = spec
        self.landing.specs.append(spec)
        for system, value, _, valid_from, valid_through in list(spec["identifiers"]):
            self.owner[(spec["kind"], (system, value))] = anchor
            if once_per_entity(system):
                self.once_intervals.setdefault((anchor, system), []).append((value, valid_from, valid_through))

    def entity_of(self, kind: str, node: Node) -> Node | None:
        return self.owner.get((kind, node))

    def attach(self, kind: str, anchor: Node, node: Node, *, source: str, method: str, locator: str | None,
               valid_from: date | None = None, valid_through: date | None = None, category: str = "identifier-conflict",
               quiet: bool = False) -> bool:
        """Land `node` on the entity, or queue it; True when it is (now) the entity's."""
        system, value = node
        if node in self.never_keys:
            self.landing.stats["never-merge keys refused"][system] += 1
            return False
        held = self.owner.get((kind, node))
        if held == anchor:
            return True
        if not grammar_ok(system, value):
            if not quiet:
                self.queue("grammar-misfit", f"value fails the {system} definition's pattern", kind, node, None,
                           "identifier", None, method, locator, f"proposed holder {anchor[0]}:{anchor[1]}", source)
            return False
        if held is not None:
            if not quiet:
                self.queue(category, f"{system} {value} already belongs to the entity anchored at {held[0]}:{held[1]}",
                           kind, node, None, "identifier", None, method, locator, f"proposed holder {anchor[0]}:{anchor[1]}",
                           source)
            return False
        if once_per_entity(system):
            existing = self.once_intervals.get((anchor, system), ())
            for other, ovf, ovt in existing:
                if other != value and _intervals_overlap(valid_from, valid_through, ovf, ovt):
                    if not quiet:
                        self.queue(category, f"the entity already holds {system} {other}; {system} is once_per_entity",
                                   kind, node, None, "identifier", None, method, locator,
                                   f"entity anchored at {anchor[0]}:{anchor[1]}", source)
                    return False
            self.once_intervals.setdefault((anchor, system), []).append((value, valid_from, valid_through))
        self.owner[(kind, node)] = anchor
        self.specs[anchor]["identifiers"].append((system, value, False, valid_from, valid_through))
        return True


class _Lander:
    def __init__(self, issued: Collection[tuple[str, str, str]], pins: Pins) -> None:
        # The anchors the caller's verified ledger issued: the one ledger every issuance decision consults (F2).
        self.issued = issued
        self.landing = Landing()
        self.pins = pins  # I1: the one snapshot every bundle read goes through (required by signature)
        self.index = Index(self.landing, self.queue)
        self.assertions: dict[tuple[str, Node, Node], Assertion] = {}
        self.frozen: set[tuple[str, Node, Node]] = set()
        self.seen_corroborations: set[tuple[tuple[str, Node, Node], str, str | None, str]] = set()
        self.claim_ids: set[str] = set()
        self._p2_voteview_counts: dict[tuple[str, str], int] = {}
        self.queued: set[str] = set()
        self.negated: set[tuple[str, Node, Node]] = set()
        self.owner = {(kind, *sorted((left, right))): (verdict, section, rationale)
                      for kind, left, right, verdict, section, rationale in OWNER_VERDICTS}
        # ss-8pyl: owner-ruled pairs key semantically by (kind, left, right) and OWNER_AT rather than hand-pinned
        # capture SHA-256 tables; pre-ruling assertions collect here to emit the retracted history row.
        self.superseded: dict[tuple[str, Node, Node], Assertion] = {}

    # -- shared plumbing -------------------------------------------------
    def sha(self, source: str) -> str:
        return self.pins[source].sha256

    def queue(self, category: str, reason: str, kind: str, left: Node, right: Node | None, proposed: str,
              grade: str | None, method: str, locator: str | None, detail: str | None, source: str, *,
              capture: str | None = None, ruling: str | None = None) -> str:
        """One review row, deduplicated by its id. `capture` (I3) adds a capture's content to the id, so two distinct
        captures of one pair, method and locator are two rows; without it the id (and every shipped id) is as before.
        `ruling` (E3) records the class ruling the landing applied to the row (rulings.py)."""
        if right is not None:
            left, right = sorted((left, right))
        queue_id = f"rq-{_sha16(category, kind, *left, *(right or (None, None)), method, locator, *filter(None, (capture,)))}"
        if ruling is not None:
            self.landing.decided[queue_id] = ruling
        if queue_id in self.queued:
            return queue_id
        self.queued.add(queue_id)
        self.landing.stats[f"queue:{category}"][source] += 1
        self.landing.queue.append({
            "queue_id": queue_id, "category": category, "reason": reason, "entity_kind": kind,
            "left_source_system": left[0], "left_source_identifier": left[1],
            "right_source_system": right[0] if right else None, "right_source_identifier": right[1] if right else None,
            "proposed": proposed, "evidence_grade": grade, "method_version": method, "locator": locator,
            "detail": detail, "source_sha256": self.sha(source),
        })
        return queue_id

    def attribute(self, kind: str, node: Node, attribute: str, value: str, method: str, locator: str | None,
                  source: str, ruling: str, *, valid_from: date | None = None, valid_through: date | None = None) -> None:
        """E3: an attribute on an indexed identifier (linked/identifier-attributes); never an identity key."""
        self.landing.attributes.append({
            "entity_kind": kind, "source_system": node[0], "source_identifier": node[1], "attribute": attribute,
            "value": value, "valid_from": valid_from, "valid_through": valid_through, "method_version": method,
            "locator": locator, "ruling": ruling, "source_sha256": self.sha(source)})

    def claim(self, source: str, system: str, raw: str, kind: str, method: str, locator: str, *,
              holder: Node | None = None, status: str | None = None, valid_from: date | None = None,
              valid_through: date | None = None) -> None:
        value = normalize(system, raw)
        if not grammar_ok(system, value):
            status = "; ".join(filter(None, (status, "grammar misfit")))
        claim_id = f"clm-{_sha16(source, locator, system, raw, *(holder or (None, None)), valid_from)}"
        if claim_id in self.claim_ids:
            return
        self.claim_ids.add(claim_id)
        self.landing.claims.append({
            "claim_id": claim_id,
            "source_system": system, "source_identifier": value, "raw_value": raw, "entity_kind": kind,
            "holder_system": holder[0] if holder else None, "holder_identifier": holder[1] if holder else None,
            "claim_source": method, "upstream_status": status, "valid_from": valid_from,
            "valid_through": valid_through, "locator": locator, "source_sha256": self.sha(source),
        })

    def freeze_assertions(self) -> None:
        """ss-96tv: lock every non-owner positive pair already settled on one entity so later waves corroborate
        without mutating its recorded rationale or displacing its judgement row (guard:judgement-history-preserved)."""
        for key in self.assertions:
            if key in self.negated:
                continue
            kind, left, right = key
            owners = {self.index.entity_of(kind, left), self.index.entity_of(kind, right)}
            if len(owners) == 1 and None not in owners:
                self.frozen.add(key)

    def assert_pair(self, assertion: Assertion) -> None:
        """Collect one assertion.

        Within one landing wave, a pair asserted twice keeps the stronger tier and cites the other. Once a pair is
        frozen (already recorded by an earlier wave/release, `freeze_assertions`), a later assertion never mutates
        the recorded row's rationale or displaces it (`corroborate_frozen`, ss-96tv).

        G1: an owner-ruled pair never enters that collector, where a later assertion could vanish, rewrite the
        superseded row's rationale or displace it. It is recognized here, at intake (`intake_owned`)."""
        key = assertion.pair
        if key in self.owner:
            self.intake_owned(key, assertion)
            return
        if key in self.frozen:
            self.corroborate_frozen(key, assertion)
            return
        held = self.assertions.get(key)
        if held is None:
            self.assertions[key] = assertion
            return
        if (assertion.grade, assertion.method) < (held.grade, held.method):
            assertion.corroborated_by = [*held.corroborated_by, held.method]
            self.assertions[key] = assertion
        elif assertion.method != held.method and assertion.method not in held.corroborated_by:
            held.corroborated_by.append(assertion.method)

    def corroborate_frozen(self, key: tuple[str, Node, Node], a: Assertion) -> None:
        """ss-96tv: record a later assertion of an already-recorded non-owner pair as appended evidence (never
        mutating the landed judgement row's rationale or displacing it on a stronger grade). A negated pair still
        queues `contradicts-negative`."""
        kind, left, right = key
        digest = capture_digest(a, source_sha256=self.sha(a.source))
        if key in self.negated:
            self.queue("contradicts-negative", "a current negative judgement says these are different entities",
                       kind, left, right, "positive", a.grade, a.method, a.locator, capture_detail(a), a.source,
                       capture=digest)
            return
        held = self.assertions[key]
        token = (key, a.method, a.locator, digest)
        if token in self.seen_corroborations:
            return
        self.seen_corroborations.add(token)
        self.landing.corroborations.append({
            "entity_kind": kind,
            "left_source_system": left[0], "left_source_identifier": left[1],
            "right_source_system": right[0], "right_source_identifier": right[1],
            "evidence_grade": a.grade, "method_version": a.method, "created_at": a.created_at,
            "rationale": a.rationale, "locator": a.locator, "source": a.source, "capture": digest,
            "recorded_judgement_id": judgement_id(held.kind, held.left, held.right, held.created_at),
            "recorded_method_version": held.method,
        })
        self.landing.stats["judgements:corroborated"][a.method] += 1
        self.claim(a.source, right[0], right[1], kind, a.method, a.locator or f"{a.method}:{digest}",
                   holder=left, status="corroborates recorded judgement")

    def intake_owned(self, key: tuple[str, Node, Node], a: Assertion) -> None:
        """ss-8pyl: route assertions for an owner-ruled pair semantically by pair identity and OWNER_AT.

        Assertions captured strictly before OWNER_AT belong to the pre-ruling bundle record that the owner's verdict
        superseded (collected deterministically by (grade, method, created_at), independent of arrival order, with no
        hand-pinned capture SHA-256 boilerplate). Any assertion at or after OWNER_AT (created_at >= OWNER_AT) goes to
        review at once, one row per distinct capture (contradicts-negative against an owner negative,
        owner-adjudicated-pair beside an owner positive), never colliding with OWNER_AT and never displacing the
        pre-ruling row."""
        kind, left, right = key
        if a.created_at < OWNER_AT:
            held = self.superseded.get(key)
            if held is None:
                self.superseded[key] = a
            elif (a.grade, a.method, a.created_at) < (held.grade, held.method, held.created_at):
                corrobs = [m for m in held.corroborated_by if m != a.method]
                if held.method != a.method and held.method not in corrobs:
                    corrobs.append(held.method)
                a.corroborated_by = corrobs
                self.superseded[key] = a
            elif a.method != held.method and a.method not in held.corroborated_by:
                held.corroborated_by.append(a.method)
        elif self.owner[key][0] == "negative":
            self.queue("contradicts-negative", "a current negative judgement says these are different entities",
                       kind, left, right, "positive", a.grade, a.method, a.locator, capture_detail(a), a.source,
                       capture=capture_digest(a, source_sha256=self.sha(a.source)))
        else:
            self.queue("owner-adjudicated-pair", "the owner already ruled this pair; a later assertion waits for "
                       "review beside the owner's positive", kind, left, right, "positive", a.grade, a.method,
                       a.locator, capture_detail(a), a.source,
                       capture=capture_digest(a, source_sha256=self.sha(a.source)))

    def superseded_rows_asserted(self) -> None:
        """Each owner-ruled pair received a pre-ruling assertion during landing, so its retracted history row is
        still emitted (semantic pair check, no hand-pinned capture digests)."""
        missing = sorted(key for key in self.owner if key not in self.superseded)
        if missing:
            raise ValueError(f"Owner-ruled pairs {missing} have no superseded pre-ruling assertion")

    def negative(self, kind: str, left: Node, right: Node, grade: str, method: str, created_at: datetime,
                 rationale: str) -> None:
        """Record a verified different-entity pair; it stays internal (judgements default to internal)."""
        left, right = sorted((left, right))
        self.negated.add((kind, left, right))
        self.landing.judgements.append({
            "kind": kind, "left": left, "right": right, "judgement": "negative", "grade": grade, "method": method,
            "created_at": created_at, "rationale": rationale, "audience": INTERNAL, "actor": NEGATIVE_ACTOR,
        })
        self.landing.stats["judgements:negative"][method] += 1

    def owner_negatives(self) -> None:
        """R14: the owner's negatives, recorded before any landing so no later attachment merges their sides."""
        for (kind, left, right), (verdict, section, rationale) in sorted(self.owner.items()):
            if verdict == "negative":
                self.negated.add((kind, left, right))
                self.landing.judgements.append({
                    "kind": kind, "left": left, "right": right, "judgement": "negative", "grade": "E4",
                    "method": OWNER_METHOD, "created_at": OWNER_AT, "audience": INTERNAL, "actor": OWNER_ACTOR,
                    "rationale": f"{rationale} Owner adjudication; evidence {self.evidence_of((kind, left, right))} {section}.",
                })

    def settle_judgements(self, audience_of: Callable[[Node], str], *, quiet_methods: Iterable[str] = (),
                          aggregate_methods: Iterable[str] = ()) -> None:
        """Admit each collected assertion whose sides landed on one entity; queue the rest.

        A quiet method's pair with a side outside the spine is counted, not queued; an
        aggregate method (Scorecard maps a branch campus's OPEID to its main UnitID) is
        never a conflict, since it does not assert identity of two landed entities.
        """
        quiet, aggregate = set(quiet_methods), set(aggregate_methods)
        for key in sorted({*self.assertions, *self.superseded}, key=lambda k: (k[0], k[1], k[2])):
            kind, left, right = key
            if key in self.superseded:
                self.settle_owned(key, audience_of)
                continue
            a = self.assertions[key]
            if key in self.negated:
                self.queue("contradicts-negative", "a current negative judgement says these are different entities",
                           kind, left, right, "positive", a.grade, a.method, a.locator, a.rationale, a.source)
                continue
            owners = {self.index.entity_of(kind, left), self.index.entity_of(kind, right)}
            if len(owners) == 1 and None not in owners:
                anchor = owners.pop()
                rationale = a.rationale + (f" Also asserted by {', '.join(sorted(set(a.corroborated_by)))}."
                                           if a.corroborated_by else "")
                self.landing.judgements.append({
                    "kind": kind, "left": left, "right": right, "judgement": "positive", "grade": a.grade,
                    "method": a.method, "created_at": a.created_at, "rationale": rationale,
                    "audience": audience_of(anchor), "actor": ACTOR,
                })
                self.landing.stats["judgements:landed"][a.method] += 1
            elif a.method in quiet and None in owners:
                self.landing.stats["judgements:not-in-spine"][a.method] += 1
            elif a.method in aggregate:
                self.landing.stats["judgements:aggregate-pairing"][a.method] += 1
            else:
                where = "; ".join(f"{s}:{v} -> {self.index.entity_of(kind, (s, v)) or 'not landed'}"
                                  for s, v in (left, right))
                self.queue("judgement-unapplied", "its two sides did not land on one entity", kind, left, right,
                           "positive", a.grade, a.method, a.locator, where, a.source)

    def settle_owned(self, key: tuple[str, Node, Node], audience_of: Callable[[Node], str]) -> None:
        """R14/ss-8pyl: the pre-ruling bundle judgement superseded by an owner verdict is kept, retracted at OWNER_AT;
        the owner's positive appends beside it (both sides must sit on one entity, or the landing refuses)."""
        kind, left, right = key
        verdict, section, rationale = self.owner[key]
        a = self.superseded[key]
        also = sorted(set(a.corroborated_by))
        owners = {self.index.entity_of(kind, left), self.index.entity_of(kind, right)}
        one = owners.pop() if len(owners) == 1 and None not in owners else None
        self.landing.judgements.append({
            "kind": kind, "left": left, "right": right, "judgement": "positive", "grade": a.grade,
            "method": a.method, "created_at": a.created_at,
            "rationale": a.rationale + (f" Also asserted by {', '.join(also)}." if also else ""),
            "audience": audience_of(one) if one is not None else INTERNAL, "actor": ACTOR, "retracted_at": OWNER_AT,
        })
        if verdict == "positive":
            if one is None:
                raise ValueError(f"Owner positive {key} does not land on one entity")
            self.landing.judgements.append({
                "kind": kind, "left": left, "right": right, "judgement": "positive", "grade": "E4",
                "method": OWNER_METHOD, "created_at": OWNER_AT, "audience": audience_of(one), "actor": OWNER_ACTOR,
                "rationale": f"{rationale} Owner adjudication; evidence {self.evidence_of((kind, left, right))} {section}.",
            })
        self.landing.stats["judgements:owner"][verdict] += 1

    @staticmethod
    def evidence_of(key: tuple[str, Node, Node]) -> str:
        """The evidence file an owner verdict cites (R14's memo unless OWNER_VERDICT_EVIDENCE names another)."""
        return OWNER_VERDICT_EVIDENCE.get(key, ("EST/A-REVERIFY.md", OWNER_EVIDENCE))[0]

    def owner_notes(self) -> None:
        """R14 queue rows: the DIME record that mixes two Bartletts, and Wikidata merge artifacts on Daymar."""
        for row, seat, name in (("OK2004", "state:upper OK-33", "bartlett jr, dewey f"),
                                ("OK2008", "state:upper", "bartlett, dewey f jr"),
                                ("OK2012", "local:mayor", "bartlett, dewey follett"),
                                ("OK2014", "local:mayor", "bartlett, dewey follett"),
                                ("OK2016", "local:mayor", "bartlett, dewey follett")):
            self.queue("mixed-upstream-record", "the DIME rid mixes two people: this row is Dewey F. Bartlett Jr., not "
                       "the senator the rid's ICPSR and FEC rows name; merges through this rid stay guarded",
                       "person", ("bonica_rid", "cand181237"), None, "identifier", None, OWNER_METHOD,
                       f"P2 raw-dime/dime_recipients_all_1979_2024.csv.gz bonica.rid=cand181237 row {row}",
                       f"{row}: {seat}, {name!r} (EST/A-REVERIFY.md section 2); rid-level CFscore and totals are "
                       "mostly this person's", OWNER_EVIDENCE)
        self.queue("wikidata-merge-artifact", "Wikidata attributes on the item belong to another school; never "
                   "import them as attributes", "organization", ("wikidata_org", "Q5243247"), None, "identifier", None,
                   OWNER_METHOD, "Q5243247 EntityData lastrevid 2534669369",
                   "the Nashville address and ZIP 37214, the 1879 inception and the Clarksville TN description are "
                   "IPEDS 220002 / Q5243248 (Tennessee) values merged into the Owensboro item (EST/A-REVERIFY.md "
                   "section 4)", OWNER_EVIDENCE)
        # ss-scgs: the upstream data error behind the Heffernan ruling, recorded as the merge-artifact note is.
        self.queue("upstream-data-error", "Voteview's birth year for this ICPSR contradicts every biographical "
                   "source; never import it", "person", ("icpsr", "4279"), None, "identifier", None, OWNER_METHOD,
                   "P2 Voteview HSall_members.csv icpsr=4279 born=1879 (record 27721)",
                   "Voteview gives James J. Heffernan (ICPSR 4279) born 1879; congress-legislators, the Biographical "
                   "Directory and every other source give 1888-11-08 (to 1967-01-27). A corrupted-year artifact "
                   "(owner ruling 2026-12-05, EST/ESTIMATE.md v3 Owner rulings item 1); to be reported upstream.",
                   "est-estimate-md", ruling="owner-upstream-data-error")

    # -- people (P1, P2, P3) ---------------------------------------------
    def people(self) -> None:
        idx = self.index
        p1_method = "congress-legislators@feb08e19f01fbdb257645874b700e6f5ed24ccec"

        def person(anchor: Node, name: str, role: str, birth_year: int | None) -> None:
            idx.add_entity({
                "kind": "person", "anchor": anchor,
                "row": {"canonical_name": name, "normalized_name": _normalized_name(name), "birth_year": birth_year,
                        "primary_role": role, "status": "active", "audience": PUBLIC},
                "identifiers": [(*anchor, True, None, None)],
                "labels": [("canonical", name, None, None)],
            })

        # P1: one person per bioguide; Members of Congress are public officials.
        for row in self.pins.rows("p1-people"):
            name = row["name_official_full"] or " ".join(filter(None, (
                row["name_first"], row["name_middle"], row["name_last"], row["name_suffix"])))
            birth = int(row["birth_date"][:4]) if row["birth_date"] else None
            person(("bioguide", row["source_identifier"]), name, "legislator", birth)
        self.landing.stats["entities:person"]["congress-legislators"] = len(idx.specs)

        # P3 Wikidata: the withdrawn bioguide claims congress-legislators still asserts (sheet C).
        p3_ids = self.pins.rows("p3-identifiers")
        # (bioguide, QID) pairs P3's crosscheck found deprecated on Wikidata as withdrawn values.
        withdrawn = {("B000552", "Q7104081"), ("S000446", "Q2423319")}

        # P3-only bioguides (Continental Congress delegates and others congress-legislators lacks).
        before = len(idx.specs)
        for row in p3_ids:
            if row["source_system"] == "bioguide" and ("bioguide", row["source_identifier"]) not in idx.specs:
                person(("bioguide", row["source_identifier"]), row["label_en"] or row["source_identifier"],
                       "legislator", None)
        self.landing.stats["entities:person"]["wikidata-only-bioguide"] = len(idx.specs) - before
        # Judges: FJC items without a bioguide are their own people, anchored on the FJC nid.
        before = len(idx.specs)
        for row in p3_ids:
            if row["source_system"] == "fjc" and row["hub_bioguide"] is None:
                if not grammar_ok("fjc", row["source_identifier"]):
                    self.queue("grammar-misfit", "value fails the fjc definition's pattern (RefSpec fjc-nid wants "
                               "5-10 digits; Wikidata P12000 allows any)", "person", ("fjc", row["source_identifier"]),
                               None, "identifier", None, "wikidata@2026-12-04", row["source_locator"],
                               f"judge {row['qid']} {row['label_en']}", "p3-identifiers")
                    continue
                person(("fjc", row["source_identifier"]), row["label_en"] or f"FJC judge {row['source_identifier']}",
                       "judge", None)
        self.landing.stats["entities:person"]["fjc-judge"] = len(idx.specs) - before
        judge_by_qid = {row["qid"]: ("fjc", row["source_identifier"]) for row in p3_ids
                        if row["source_system"] == "fjc" and ("fjc", row["source_identifier"]) in idx.specs}

        # P1 identifiers and judgements.
        for row in self.pins.rows("p1-identifiers"):
            system = P1_SYSTEM_ALIASES.get(row["source_system"], row["source_system"])
            hub = ("bioguide", row["hub_bioguide"])
            self.claim("p1-identifiers", system, row["source_identifier"], "person", p1_method, row["source_locator"],
                       holder=None if (system, row["source_identifier"]) == hub else hub)
            node = (system, normalize(system, row["source_identifier"]))
            if node == hub:
                continue
            if system == "wikidata" and (hub[1], node[1]) in withdrawn:
                self.queue("wikidata-withdrawn", "Wikidata deprecated this bioguide claim as a withdrawn identifier "
                           "value; congress-legislators still asserts it", "person", hub, node, "positive", GRADE_P1,
                           p1_method, row["source_locator"], "sheet C: Wikidata is probably right; do not guess",
                           "p1-identifiers")
                continue
            if not grammar_ok(*node):
                self.queue("grammar-misfit", f"value fails the {system} definition's pattern", "person", node, None,
                           "identifier", None, p1_method, row["source_locator"], None, "p1-identifiers")
                continue
            idx.attach("person", hub, node, source="p1-identifiers", method=p1_method, locator=row["source_locator"])
        for name, held in (("p1-judgements", False), ("p1-judgements-held", True)):
            for row in self.pins.rows(name):
                left = (P1_SYSTEM_ALIASES.get(row["left_source_system"], row["left_source_system"]),
                        normalize(row["left_source_system"], row["left_source_identifier"]))
                right = (P1_SYSTEM_ALIASES.get(row["right_source_system"], row["right_source_system"]),
                         normalize(row["right_source_system"], row["right_source_identifier"]))
                if held:
                    self.queue("upstream-hold", row["hold_reason"], "person", left, right, "positive", GRADE_P1,
                               row["method_version"], row["source_locator"], row["rationale"], name)
                    continue
                if (left[1], right[1]) in withdrawn:
                    continue  # queued above as wikidata-withdrawn
                self.assert_pair(Assertion("person", left, right, GRADE_P1, row["method_version"],
                                           _timestamp(row["fetched_at"]), row["rationale"], row["source_locator"], name))

        # P2 Voteview: icpsr is many per person (party switches, re-entry; sheet A).
        p2 = self.pins.rows("p2-judgements")
        p2_ids = self.pins.rows("p2-identifiers")
        for row in p2_ids:
            holder = ((row["anchor_source_system"], row["anchor_source_identifier"])
                      if row["anchor_source_identifier"] else None)
            if holder == (row["source_system"], row["source_identifier"]):
                holder = None
            self.claim("p2-identifiers", row["source_system"], row["source_identifier"], "person",
                       row["method_version"], row["source_locator"], holder=holder,
                       status=None if row["grammar_ok"] else "grammar misfit")
        for row in p2:
            if row["method_version"].startswith("voteview@"):
                bio = ("bioguide", row["left_source_identifier"])
                icpsr = ("icpsr", row["right_source_identifier"])
                match = re.search(r", (\d+) rows; first at record \d+\)$", row["rationale"])
                if match is None:
                    raise ValueError(f"Unexpected P2 Voteview rationale shape: {row['rationale']!r}")
                self._p2_voteview_counts[(row["left_source_identifier"], row["right_source_identifier"])] = int(match[1])
                if bio not in idx.specs:
                    self.landing.stats["not-in-spine"]["voteview bioguide outside the spine"] += 1
                    continue
                if not grammar_ok(*icpsr):
                    self.queue("grammar-misfit", "value fails the icpsr definition's pattern", "person", icpsr, None,
                               "identifier", None, row["method_version"], row["source_locator"], None, "p2-judgements")
                    continue
                if idx.attach("person", bio, icpsr, source="p2-judgements", method=row["method_version"],
                              locator=row["source_locator"]):
                    self.assert_pair(Assertion("person", bio, icpsr, GRADE_P2, row["method_version"],
                                               _timestamp(row["created_at"]), row["rationale"], row["source_locator"],
                                               "p2-judgements"))

        # P2 DIME: a rid reaches the spine only through an ICPSR that Voteview (or P1) placed there.
        rid_rows = [r for r in p2 if r["method_version"].startswith("dime-")]
        # P2's hand check against Voteview, keyed by the DIME (rid, icpsr) it judged.
        flags = {(f["rid"], f["dime_icpsr"]): (line, f)
                 for line, f in enumerate(self.pins.csv_rows("p2-voteview-dime-flags"), start=2)}
        flags_at = _timestamp(self.pins["p2-voteview-dime-flags"].fetched_at)
        reach: dict[str, set[Node]] = defaultdict(set)
        for row in rid_rows:
            if row["right_source_system"] != "icpsr":
                continue
            flag = row["p2_flag"] or ""
            rid, icpsr = ("bonica_rid", row["left_source_identifier"]), ("icpsr", row["right_source_identifier"])
            if flag.startswith("conflicts_with_voteview:different_person"):
                # Sheet C: never lands as a positive; the hand-verified pair lands as a negative.
                line, f = flags[(rid[1], icpsr[1])]
                self.negative(
                    "person", rid, ("icpsr", f["vv_icpsr"]), GRADE_P2, P2_NEGATIVE_METHOD, flags_at,
                    f"Voteview, the ICPSR issuer, gives ICPSR {f['vv_icpsr']} to {f['vv_name']} ({f['vv_states']}, "
                    f"congresses {f['first_congress']}-{f['last_congress']}, bioguide {f['bioguide_id']}); DIME rid "
                    f"{rid[1]} is {f['dime_name']} ({f['dime_states']}, cycles {f['first_cycle']}-{f['last_cycle']}) "
                    f"and carries it in {f['columns']}. Checked by hand: {f['p2_label']} ({f['verdict']}). Evidence: "
                    f"P2/out/flag_voteview_vs_dime_icpsr.csv line {line}; DIME {row['source_dataset']} "
                    f"{row['source_locator']}.")
                continue
            if flag == "icpsr_under_multiple_rids":
                self.queue("dime-shared-icpsr", "DIME puts this ICPSR under several rids", "person", rid, icpsr,
                           "positive", GRADE_P2, row["method_version"], row["source_locator"], row["rationale"],
                           "p2-judgements")
                continue
            owner = idx.entity_of("person", icpsr)
            if owner is None:
                self.landing.stats["not-in-spine"]["DIME icpsr with no spine owner"] += 1
                continue
            reach[rid[1]].add(owner)
        by_person: dict[Node, set[str]] = defaultdict(set)
        for rid, owners in reach.items():
            if len(owners) == 1:
                by_person[next(iter(owners))].add(rid)
        landed_rids: set[str] = set()
        shared_fec: list[tuple[Node, Node, Mapping[str, Any]]] = []  # E3 section 9, ruled once every row is seen
        for row in rid_rows:
            rid = ("bonica_rid", row["left_source_identifier"])
            owners = reach.get(rid[1])
            if not owners:
                continue
            other = (row["right_source_system"], row["right_source_identifier"])
            target = next(iter(owners))
            if len(owners) > 1 or len(by_person[target]) > 1:
                self.queue("dime-rid-conflict", "the rid reaches several people, or its person has several rids "
                           "(bonica_rid is once_per_entity)", "person", rid, other, "positive", GRADE_P2,
                           row["method_version"], row["source_locator"],
                           f"people {sorted(f'{s}:{v}' for s, v in owners)}; rids of {target[1]}: "
                           f"{sorted(by_person[target])}", "p2-judgements")
                continue
            flag = row["p2_flag"] or ""
            if flag == "fec_id_under_multiple_rids":
                shared_fec.append((rid, other, row))
                continue
            if flag.startswith("conflicts_with_voteview:different_person"):
                continue
            if not idx.attach("person", target, rid, source="p2-judgements", method=row["method_version"],
                              locator=row["source_locator"]):
                continue
            landed_rids.add(rid[1])
            if other[0] == "fec_candidate" and not idx.attach(
                    "person", target, other, source="p2-judgements", method=row["method_version"],
                    locator=row["source_locator"]):
                continue
            self.assert_pair(Assertion("person", rid, other, GRADE_P2, row["method_version"],
                                       _timestamp(row["created_at"]), row["rationale"], row["source_locator"],
                                       "p2-judgements"))
        # DIME rows that name nobody in the spine (never-elected candidates) and the sheet's own rejections.
        for row in rid_rows:
            flag = row["p2_flag"] or ""
            if row["left_source_identifier"] in reach:
                continue
            if flag == "fec_id_under_multiple_rids":
                shared_fec.append((("bonica_rid", row["left_source_identifier"]),
                                   (row["right_source_system"], row["right_source_identifier"]), row))
            elif row["right_source_system"] == "fec_candidate":
                self.landing.stats["not-in-spine"]["DIME rid-fec pairs outside the spine"] += 1
        self.landing.stats["dime"]["rids landed"] = len(landed_rids)
        self.dime_shared_fec(shared_fec)

        # P3 Wikidata identifiers and judgements (hub bioguide, or the judge's own entity by its QID).
        for name, held in (("p3-identifiers", False), ("p3-identifiers-held", True)):
            for row in self.pins.rows(name):
                system = row["source_system"]
                hub = (("bioguide", row["hub_bioguide"]) if row["hub_bioguide"]
                       else judge_by_qid.get(row["qid"]))
                self.claim(name, system, row["source_identifier"], "person", "wikidata@2026-12-04",
                           row["source_locator"], holder=None if hub == (system, row["source_identifier"]) else hub,
                           status=row["hold_reason"] or (None if row["wikidata_rank"] == "normal" else
                                                         f"rank {row['wikidata_rank']}"))
                node = (system, normalize(system, row["source_identifier"]))
                if held:
                    self.queue("upstream-hold", row["hold_reason"], "person", node, None, "identifier", None,
                               "wikidata@2026-12-04", row["source_locator"], f"on {row['qid']} {row['label_en']}",
                               name)
                    continue
                if hub is None or node == hub:
                    continue
                if system == "wikidata" and (hub[1], node[1]) in withdrawn:
                    continue
                if not grammar_ok(*node):
                    self.queue("grammar-misfit", f"value fails the {system} definition's pattern", "person", node,
                               None, "identifier", None, "wikidata@2026-12-04", row["source_locator"], None, name)
                    continue
                idx.attach("person", hub, node, source=name, method="wikidata@2026-12-04",
                           locator=row["source_locator"])
        for name, held in (("p3-judgements", False), ("p3-judgements-held", True)):
            for row in self.pins.rows(name):
                left = (row["left_source_system"], normalize(row["left_source_system"], row["left_source_identifier"]))
                right = (row["right_source_system"],
                         normalize(row["right_source_system"], row["right_source_identifier"]))
                if held:
                    self.queue("upstream-hold", row["hold_reason"], "person", left, right, "positive", GRADE_WIKIDATA,
                               row["method_version"], row["source_locator"], row["rationale"], name)
                    continue
                self.assert_pair(Assertion("person", left, right, GRADE_WIKIDATA, row["method_version"],
                                           _timestamp(row["fetched_at"]), row["rationale"], row["source_locator"],
                                           name))


    def voteview_r2(self) -> None:
        """ss-djo9: additive Voteview re-acquisition (voteview@2026-12-06) landed after baseline freeze.

        Refuses any dropped or shrunk P2 (bioguide, icpsr) pair. New pairs (Tedford T000493 <-> icpsr 22573) attach
        to their spine entity and land as new judgements; existing pairs with newly added rows (Hern H001082
        119th Senate) go through `assert_pair` against frozen assertions so prior judgements stay byte-identical
        and the new row records as appended corroboration evidence (ss-96tv)."""
        import json

        present = [name for name in VOTEVIEW_R2_PINS if name in self.pins]
        if not present:
            return
        if len(present) != len(VOTEVIEW_R2_PINS):
            missing_pins = sorted(set(VOTEVIEW_R2_PINS) - set(present))
            raise ValueError(f"VOTEVIEW-R2 pins incomplete; missing {missing_pins}")
        receipts = json.loads(self.pins.bytes("voteview-r2-receipts"))
        members_pin = self.pins["voteview-r2-members"]
        if not any(r.get("sha256") == members_pin.sha256 and r.get("bytes") == members_pin.byte_size
                   and r.get("release_label") == VOTEVIEW_R2_METHOD for r in receipts if isinstance(r, Mapping)):
            raise ValueError("voteview-r2-receipts does not match voteview-r2-members digest, size and release_label")
        r2_rows: dict[tuple[str, str], list[tuple[int, dict[str, str]]]] = defaultdict(list)
        for rec_no, row in enumerate(self.pins.csv_rows("voteview-r2-members"), start=1):
            bio_id, icpsr_val = (row["bioguide_id"] or "").strip(), (row["icpsr"] or "").strip()
            if bio_id and icpsr_val:
                r2_rows[(bio_id, icpsr_val)].append((rec_no, row))
        if dropped := sorted(set(self._p2_voteview_counts) - set(r2_rows)):
            raise ValueError(f"VOTEVIEW-R2 dropped {len(dropped)} P2 (bioguide, icpsr) pairs, e.g. {dropped[:5]}")
        if shrunk := sorted(pair for pair, old_n in self._p2_voteview_counts.items() if len(r2_rows[pair]) < old_n):
            raise ValueError(f"VOTEVIEW-R2 shrank {len(shrunk)} P2 (bioguide, icpsr) pairs, e.g. {shrunk[:5]}")
        fetched_at = _timestamp(members_pin.fetched_at)
        for (bio_id, icpsr_val), rows in sorted(r2_rows.items()):
            old_n = self._p2_voteview_counts.get((bio_id, icpsr_val), 0)
            if len(rows) == old_n:
                continue
            bio, icpsr = ("bioguide", bio_id), ("icpsr", icpsr_val)
            if old_n == 0:
                first_rec, first_row = rows[0]
                locator = f"record {first_rec}"
                congresses = sorted({int(r["congress"]) for _, r in rows})
                rationale = (f"Voteview HSall_members.csv pairs icpsr {icpsr_val} with bioguide {bio_id} "
                             f"({first_row['bioname']}, congresses {congresses[0]}-{congresses[-1]}, "
                             f"{len(rows)} rows; first at {locator})")
                self.claim("voteview-r2-members", "icpsr", icpsr_val, "person", VOTEVIEW_R2_METHOD, locator, holder=bio)
                if bio not in self.index.specs:
                    self.landing.stats["not-in-spine"]["voteview-r2 bioguide outside the spine"] += 1
                    continue
                if not grammar_ok(*icpsr):
                    self.queue("grammar-misfit", "value fails the icpsr definition's pattern", "person", icpsr, None,
                               "identifier", None, VOTEVIEW_R2_METHOD, locator, None, "voteview-r2-members")
                    continue
                if self.index.attach("person", bio, icpsr, source="voteview-r2-members", method=VOTEVIEW_R2_METHOD,
                                     locator=locator):
                    self.assert_pair(Assertion("person", bio, icpsr, GRADE_P2, VOTEVIEW_R2_METHOD, fetched_at,
                                               rationale, locator, "voteview-r2-members"))
            else:
                if bio not in self.index.specs:
                    self.landing.stats["not-in-spine"]["voteview-r2 bioguide outside the spine"] += 1
                    continue
                for rec_no, row in rows[old_n:]:
                    locator = f"record {rec_no}"
                    rationale = (f"Voteview HSall_members.csv ({VOTEVIEW_R2_METHOD}) adds {row['congress']}th "
                                 f"{row['chamber']} row for icpsr {icpsr_val} / bioguide {bio_id} "
                                 f"({row['bioname']}; {locator})")
                    self.assert_pair(Assertion("person", bio, icpsr, GRADE_P2, VOTEVIEW_R2_METHOD, fetched_at,
                                               rationale, locator, "voteview-r2-members"))

    def dime_shared_fec(self, rows: list[tuple[Node, Node, Mapping[str, Any]]]) -> None:
        """E3 section 9: DIME groups one FEC candidate id under several rids. Same surnames wait for a first-name and
        cycle check (the Bartlett Sr./Jr. precedent). Different surnames (a shared ticket id) are held too, not landed
        as the sheet's negatives (LAND-3 STOP): one rid in each such group is the candidate (the merge guard refused
        cand219231 ~ H4NH02399, both Goodlander G000604), so a negative on every rid would be wrong for that one."""
        surnames: defaultdict[Node, set[str]] = defaultdict(set)
        for rid, fec, row in rows:
            surnames[fec].add(dime_surname(row["rationale"]))
        for rid, fec, row in rows:
            self.queue("dime-shared-fec", "DIME puts this FEC id under several rids (split person or a shared "
                       "ticket id)", "person", rid, fec, "positive", GRADE_P2, row["method_version"],
                       row["source_locator"], row["rationale"], "p2-judgements",
                       ruling="e3-s9-different-surname-stopped" if len(surnames[fec]) > 1 else "e3-s9-same-surname-held")

    def rekind_owners(self, owners: list[dict[str, Any]], method: str) -> None:
        """E3 section 8 (contract change): each owner the owner ruled an organization that RL4 had minted as a person.
        The person keeps its ledger ID and its record: retired as `rekinded`, its sec_person identifier end-dated, a
        `rekinded` lifecycle event and a one-hop redirect to the organization, which is minted on the sec CIK anchor
        (or is the landed sec organization that already holds it). Nothing is re-issued; the ledger only appends."""
        idx, stats = self.index, self.landing.stats["E3 s8"]
        since = date.fromisoformat(S8_REKIND_SINCE)
        kinds = {row["cik"]: row for row in owners}
        if missing := sorted(set(S8_REKINDED) - kinds.keys()):
            raise ValueError(f"E3 s8: re-kinded owners {missing} are not RL4 owners")
        for cik, ruled_name in sorted(S8_REKINDED.items()):
            row = kinds[cik]
            if row["kind"] != "organization" or (row["name"] or "").strip() != ruled_name:
                raise ValueError(f"E3 s8: owner {cik} is {row['kind']} {row['name']!r}, not the ruled {ruled_name!r}")
            person, org = ("sec_person", cik), ("sec", cik)
            evidence = (f"E3 section 8 ({SHEET}, owner-approved 2026-12-05): {ruled_name!r} is an organization the "
                        f"RL4 token rule minted as a person; re-kinded to the sec organization {cik}")
            if idx.entity_of("organization", org) is None:
                self.claim("rl4-standing-edges", "sec", cik, "organization", method,
                           f"rl4_standing_role_edges.parquet owner_cik={cik}")
                idx.add_entity({"kind": "organization", "anchor": org,
                                "row": {"canonical_name": ruled_name, "org_kind": "sec_registrant", "state": None,
                                        "country": None, "status": "active", "audience": PUBLIC},
                                "identifiers": [(*org, True, None, None)],
                                "labels": [("canonical", ruled_name, None, None)], "parent": None, "events": []})
                stats["organizations minted"] += 1
            target = idx.entity_of("organization", org)
            self.queue("sec-person-review", "an SEC reporting owner the token rule made a person, without "
                       "affirmative person evidence", "person", person, None, "identifier", None, method,
                       f"rl4_standing_role_edges.parquet owner_cik={cik}",
                       f"{ruled_name!r}: organization marker in the name; re-kinded to an organization (E3 s8)",
                       "rl4-standing-edges", ruling="e3-s8-rekinded")
            stats["people re-kinded"] += 1
            if ("person", *person) not in self.issued:
                continue  # a ledger that never issued the person: the organization alone, nothing to retire
            self.claim("rl4-standing-edges", "sec_person", cik, "person", method,
                       f"rl4_standing_role_edges.parquet owner_cik={cik}", status="re-kinded to organization (E3 s8)",
                       valid_through=since)
            idx.add_entity({"kind": "person", "anchor": person,
                            "row": {"canonical_name": ruled_name, "normalized_name": _normalized_name(ruled_name),
                                    "birth_year": None, "primary_role": "sec_insider", "status": "rekinded",
                                    "audience": INTERNAL},
                            "identifiers": [(*person, True, None, since)],
                            "labels": [("canonical", ruled_name, None, None)],
                            "redirect": (target, "rekinded", since),
                            "events": [("rekinded", since, target, evidence)]})

    # -- organizations (P4: GLEIF filers and banks) ------------------------
    def gleif(self) -> None:  # noqa: C901 - one pass per GLEIF registration authority
        """SEC filers (CIK) and FDIC banks (cert) GLEIF maps LEIs onto, under sheet C.

        A CIK or cert becomes an entity when at least one credible GLEIF record
        registers it (not ANNULLED or DUPLICATE, not a sole proprietor, no
        validatedAs disagreement). Its LEI attaches and the E2 judgement lands
        only for a record with no flag, or one RETIRED (end-dated at GLEIF's last
        update); a value two live LEIs share, after GLEIF duplicates follow their
        successor link, and every other flag (lapsed, null entity status, ...)
        goes to the queue. Fund series stay held (D1).
        """
        import pyarrow.compute as pc

        idx, stats, kind = self.index, self.landing.stats["gleif"], "organization"
        records = {r["lei"]: r for r in self.pins.rows("p4-gleif")}
        cand = self.pins.table("p4-identifiers")
        lei_rows = cand.filter(pc.is_in(cand["source_system"], pa.array(["lei", "sec"]))).to_pylist()
        name_of = {(r["source_system"], r["source_identifier"]): r["name"] for r in lei_rows}
        for r in lei_rows:
            if r["source_system"] == "lei":
                self.claim("p4-identifiers", "lei", r["source_identifier_raw"], kind, GLEIF_METHOD, r["locator"],
                           status=r["flags"] or None)

        def end_of(record: Mapping[str, Any]) -> date | None:
            retired = record["registration_status"] == "RETIRED"
            return date.fromisoformat(record["last_update"][:10]) if retired else None

        # (registration authority, system, method, pairs as (lei, value, locator, created_at, rationale, flags))
        edgar = [(r["left_source_identifier"], r["right_source_identifier"], r["rationale"].rsplit("; ", 1)[-1],
                  _timestamp(r["created_at"]), r["rationale"], set(filter(None, (r["flags"] or "").split(";"))))
                 for r in self.pins.rows("p4-judgements") if r["right_source_system"] == "sec"]
        stats["sec_series proposals held (D1: fund series are attributes of the trust)"] = sum(
            1 for r in self.pins.rows("p4-judgements") if r["right_source_system"] == "sec_series")
        for r in self.pins.rows("p4-judgements"):
            if r["right_source_system"] == "sec_series":
                self.claim("p4-judgements", "sec_series", r["right_source_identifier"], kind, GLEIF_METHOD,
                           r["rationale"].rsplit("; ", 1)[-1], holder=("lei", r["left_source_identifier"]),
                           status="held: ADJUDICATION D1 (fund series are attributes of the trust)")
        fdic = [(lei, r["registered_as_norm"], f"{r['page_file']}:lei={lei}", FDIC_CREATED,
                 f"GLEIF LEI record {lei} ({r['legal_name']}) states registeredAt RA000744 (FDIC) registeredAs "
                 f"{r['registered_as_raw']}; {r['page_file']}:lei={lei}", set())
                for lei, r in records.items() if r["registered_at"] == "RA000744" and r["registered_as_norm"]]
        stats["fdic_cert: GLEIF records with no registeredAs (not landed)"] = sum(
            1 for r in records.values() if r["registered_at"] == "RA000744" and not r["registered_as_norm"])
        stats["805- private-fund registrations (no system; not landed)"] = sum(
            1 for r in records.values() if r["registered_as_kind"] == "sec_private_fund_id")

        for system, method, pairs, org_kind in (("sec", GLEIF_METHOD, edgar, "sec_registrant"),
                                                ("fdic_cert", FDIC_METHOD, fdic, "fdic_insured_institution")):
            source = "p4-judgements" if system == "sec" else "p4-gleif"
            live: dict[str, list[str]] = defaultdict(list)
            credible: dict[str, list[str]] = defaultdict(list)
            duplicates: dict[str, list[str]] = defaultdict(list)
            for lei, value, locator, _, _, flags in pairs:
                record = records[lei]
                self.claim(source, system, record["registered_as_raw"], kind, method, locator, holder=("lei", lei),
                           status=record["registration_status"] if record["registration_status"] != "ISSUED" else None)
                status = record["registration_status"]
                if status in ("ANNULLED", "DUPLICATE"):
                    stats[f"{system}: {status.lower()} LEI excluded (sheet C)"] += 1
                    if status == "DUPLICATE":
                        duplicates[value].append(lei)
                    continue
                if record["category"] == "SOLE_PROPRIETOR":
                    stats[f"{system}: sole-proprietor LEI excluded (a natural person; P4 item 5)"] += 1
                    continue
                if "validated_as_disagrees" in flags:
                    self.queue("gleif-flagged", "GLEIF's validatedAs disagrees with its registeredAs", kind,
                               ("lei", lei), (system, value), "positive", GRADE_PUBLISHER, method, locator,
                               f"validatedAs {record['validated_as']}", source, ruling="e3-s1-validated-as-held")
                    continue
                credible[value].append(lei)
                live[value].append(lei)
            for value, leis in sorted(credible.items()):
                if not grammar_ok(system, value):
                    for lei in leis:
                        self.queue("grammar-misfit", f"value fails the {system} definition's pattern", kind,
                                   (system, value), ("lei", lei), "identifier", None, method, None,
                                   f"registeredAs {records[lei]['registered_as_raw']}", source)
                    continue
                statuses = {records[lei]["entity_status"] for lei in leis}
                name = name_of.get((system, value)) or records[leis[0]]["legal_name"]
                idx.add_entity({"kind": kind, "anchor": (system, value),
                                "row": {"canonical_name": name, "org_kind": org_kind, "state": None,
                                        "country": records[leis[0]]["jurisdiction"] or None,
                                        "status": "inactive" if statuses == {"INACTIVE"} else "active",
                                        "audience": PUBLIC},
                                "identifiers": [(system, value, True, None, None)],
                                "labels": [("canonical", name, None, None)], "parent": None, "events": []})
                stats[f"{system}: entities minted"] += 1
            for lei, value, locator, created_at, rationale, flags in pairs:
                if lei not in live.get(value, ()) or not grammar_ok(system, value):
                    continue
                record = records[lei]
                others = [o for o in live[value] if o != lei]
                if others:
                    self.queue("gleif-shared-value", f"{len(live[value])} live LEIs register this {system}",
                               kind, ("lei", lei), (system, value), "positive", GRADE_PUBLISHER, method, locator,
                               f"other LEIs {others}", source)
                    continue
                if duplicates.get(value) and all(records[d]["successor_lei"] == lei for d in duplicates[value]):
                    flags = flags - {"registered_as_shared_by_2_leis"}  # the other is this LEI's GLEIF duplicate
                    stats[f"{system}: shared with a GLEIF duplicate whose successor is this LEI"] += 1
                status, ruling = record["registration_status"], None
                if status == "LAPSED" or (flags - {"lei_registration_retired", "entity_status_inactive"}) or (
                        record["entity_status"] is None):
                    # E3 section 1: the record stays on the queue as settled, under the ruling that lands it.
                    ruling = gleif_flag_ruling(status, record["entity_status"], flags)
                    self.queue("gleif-flagged", "sheet C lands only unflagged (or retired) lei records",
                               kind, ("lei", lei), (system, value), "positive", GRADE_PUBLISHER, method, locator,
                               f"registration {status}; entity {record['entity_status']}; flags "
                               f"{sorted(flags) or '-'}", source, ruling=ruling)
                    if ruling is None:
                        continue
                    stats[f"{system}: E3 {ruling}"] += 1
                ended = end_of(record)
                if idx.attach(kind, (system, value), ("lei", lei), source=source, method=method, locator=locator,
                              valid_through=ended):
                    self.assert_pair(Assertion(kind, ("lei", lei), (system, value), GRADE_PUBLISHER, method,
                                               created_at, rationale + (f" Retired; end-dated at GLEIF's last "
                                                                        f"update {ended}." if ended else "") + (
                                                   " GLEIF registration LAPSED: the LEI is current, its reference "
                                                   "data not re-certified (E3 section 1)." if status == "LAPSED" else ""),
                                               locator, source))
                    stats[f"{system}: lei attached ({'end-dated, retired' if ended else 'current'})"] += 1
                    if status == "LAPSED":  # E3 s1: a lapsed LEI is current, its registration not re-certified
                        self.attribute(kind, ("lei", lei), "lei_registration_status", status, method, locator, source,
                                       "e3-s1-lapsed-landed")
                elif ruling is not None:
                    raise ValueError(f"E3 ruled LEI {lei} to land, but it did not attach to {system} {value}")

    # -- schools (P5) -----------------------------------------------------
    def schools(self) -> None:  # noqa: C901 - one pass per P5 table, in dependency order
        idx, stats = self.index, self.landing.stats["schools"]
        kind = "organization"
        methods = {"ipeds": "ipeds-hd@2002-2024", "ipeds_system": "ipeds-hd@2024", "ror": "ror@v2.16",
                   "wikidata": "wikidata@2026-12-04"}
        inst = self.pins.rows("p5-institutions")
        record = {(r["source_system"], r["source_identifier"]): r for r in inst}
        ror_status = {r["source_identifier"]: r["status"] for r in inst if r["source_system"] == "ror"}
        school_level = {r["child_id"] for r in self.pins.rows("p5-edges") if r["sub_unit_class"] == "school_level"}
        other_subunits = {r["source_identifier"] for r in inst
                          if r["source_system"] == "wikidata" and r["record_kind"] == "sub_unit"} - school_level

        # Claims: every registered identifier P5 carries, on its record.
        ids = self.pins.rows("p5-identifiers")
        for r in ids:
            system = P5_SCHEMES.get(r["id_scheme"])
            if system is None:
                stats[f"claims skipped: unregistered scheme {r['id_scheme']}"] += 1
                continue
            holder = (P5_RECORD_SYSTEMS[r["source_system"]], r["source_identifier"])
            own = holder == (system, normalize(system, r["id_value"]))
            self.claim("p5-identifiers", system, r["id_value"], kind, methods[r["source_system"]], r["locator"] or
                       r["source_file"], holder=None if own else holder,
                       status=ror_status.get(r["id_value"]) if system == "ror" and ror_status.get(r["id_value"])
                       not in (None, "active") else None,
                       valid_from=_year_start(r["valid_from"]), valid_through=_year_end(r["valid_to"]))
        for r in inst:
            if r["source_system"] == "ipeds_system":
                self.claim("p5-institutions", "ipeds_system", r["source_identifier"], kind, methods["ipeds_system"],
                           r["locator"] or f"F1SYSCOD {r['source_identifier']}")

        def org(anchor: Node, name: str, org_kind: str, *, status: str = "active", audience: str = PUBLIC,
                state: str | None = None, country: str | None = "US",
                identifier: tuple[date | None, date | None] = (None, None)) -> dict[str, Any]:
            spec = {"kind": kind, "anchor": anchor,
                    "row": {"canonical_name": name, "org_kind": org_kind, "state": state or None,
                            "country": country or None, "status": status, "audience": audience},
                    "identifiers": [(*anchor, True, *identifier)], "labels": [("canonical", name, None, None)],
                    "parent": None, "events": []}
            idx.add_entity(spec)
            return spec

        # IPEDS institutions: one entity per UnitID; re-issued UnitIDs split by era (D4).
        life = self.pins.rows("p5-lifecycle")
        merged_into: dict[str, tuple[str, date, str]] = {}
        closed_on: dict[str, tuple[date, str]] = {}
        for r in life:
            if r["source_system"] != "ipeds":
                stats[f"lifecycle notes kept in the bundle: {r['source_system']} {r['event']}"] += 1
                continue
            when = _event_date(r["date"], r["year"])
            evidence = f"{r['source_version']} {r['locator']} ({r['detail']})"
            if r["event"] == "combined" and r["target_id"]:
                merged_into[r["source_identifier"]] = (r["target_id"], when, evidence)
            elif r["event"] in ("closed_this_year", "deleted_out_of_business"):
                closed_on.setdefault(r["source_identifier"], (when, evidence))
        for r in inst:
            if r["source_system"] != "ipeds":
                continue
            unitid, split = r["source_identifier"], UNITID_ERA_SPLITS.get(r["source_identifier"])
            # Closed, or marked merged with no NEWID to follow: no longer operating as itself.
            status = "inactive" if r["status"] in ("closed", "merged") else "active"
            spec = org(("ipeds_unitid", unitid), r["display_name"], "postsecondary_institution", status=status,
                       state=r["state"], identifier=(_year_start(split[0]) if split else None, None))
            if (fix := OWNER_CORRECTIONS.get(unitid)) is not None:
                spec["row"].update(state=fix["state"], status=fix["status"])
                status = fix["status"]
                spec["events"].append(("deactivated", fix["closed"], None, fix["evidence"]))
            elif status == "inactive" and unitid in closed_on:
                when, evidence = closed_on[unitid]
                spec["events"].append(("deactivated", when, None, evidence))
            if split:
                year, qid, name = split
                mills = org(("wikidata_org", qid), name, "postsecondary_institution", state=r["state"])
                self.claim("p5-institutions", "ipeds_unitid_previous", unitid, kind, methods["ipeds"], r["locator"],
                           holder=mills["anchor"], status=f"UnitID re-issued in {year} (ADJUDICATION D4)",
                           valid_from=_year_start(r["first_seen"]), valid_through=date(year - 1, 12, 31))
                idx.attach(kind, mills["anchor"], ("ipeds_unitid_previous", unitid), source="p5-identifiers",
                           method=methods["ipeds"], locator=r["locator"], valid_from=_year_start(r["first_seen"]),
                           valid_through=date(year - 1, 12, 31))
        self.landing.stats["entities:organization"]["ipeds-unitid"] = sum(
            1 for a in idx.specs if a[0] == "ipeds_unitid")

        def era_owner(unitid: str, valid_from: str | None) -> Node:
            """The entity a dated IPEDS value of `unitid` belongs to (the earlier era's for a split UnitID)."""
            split = UNITID_ERA_SPLITS.get(unitid)
            if split and valid_from and int(valid_from) < split[0]:
                return ("wikidata_org", split[1])
            return ("ipeds_unitid", unitid)

        # IPEDS systems (D2): entities, parents of their current member campuses.
        for r in inst:
            if r["source_system"] == "ipeds_system":
                org(("ipeds_system", r["source_identifier"]), r["display_name"] or f"IPEDS system {r['source_identifier']}",
                    "postsecondary_system", state=r["state"])
        # School-level sub-units from Wikidata (D3): provisional, internal until reviewed.
        for qid in sorted(school_level):
            r = record.get(("wikidata", qid))
            if r is None:
                continue
            org(("wikidata_org", qid), r["display_name"] or qid, "school_unit_provisional",
                status="inactive" if r["status"] == "dissolved" else "active", audience=INTERNAL,
                state=r["state"], country=r["country"])
        self.landing.stats["entities:organization"]["ipeds-system"] = sum(1 for a in idx.specs if a[0] == "ipeds_system")
        self.landing.stats["entities:organization"]["wikidata-school-unit"] = len(school_level & {
            a[1] for a in idx.specs if a[0] == "wikidata_org"})

        # OPEID (once_per_entity, dated) and EIN (multiple, never a merge key) from IPEDS HD's own fields.
        holders: dict[tuple[str, str], set[Node]] = defaultdict(set)
        shared_spans: dict[tuple[str, Node], list[Any]] = {}  # (opeid, owner) -> [locator, from, through, open]
        for r in ids:
            if r["source_system"] == "ipeds" and r["id_scheme"] in ("opeid", "ein"):
                holders[(P5_SCHEMES[r["id_scheme"]], normalize(P5_SCHEMES[r["id_scheme"]], r["id_value"]))].add(
                    era_owner(r["source_identifier"], r["valid_from"]))
        for r in ids:
            if r["source_system"] != "ipeds" or r["id_scheme"] not in ("opeid", "ein"):
                continue
            node = (P5_SCHEMES[r["id_scheme"]], normalize(P5_SCHEMES[r["id_scheme"]], r["id_value"]))
            owners = holders[node]
            if len(owners) > 1:
                if node[0] == "opeid":
                    # E3 section 6 (contract change): a shared OPEID is the participation agreement every UnitID that
                    # reports it shares; it is an attribute on each, never an identifier or a merge key.
                    owner = era_owner(r["source_identifier"], r["valid_from"])
                    span = shared_spans.setdefault((node[1], owner), [r["locator"], None, None, False])
                    start, end = _year_start(r["valid_from"]), _year_end(r["valid_to"])
                    span[1] = start if span[1] is None or (start and start < span[1]) else span[1]
                    span[3] = span[3] or end is None
                    span[2] = None if span[3] else max(filter(None, (span[2], end)), default=None)
                    idx.never_keys.add(node)
                    self.queue("opeid-shared", "IPEDS HD gives this OPEID to several UnitIDs (opeid is "
                               "once_per_entity; the index keeps one owner per value)", kind, node, None,
                               "identifier", None, methods["ipeds"], None,
                               f"UnitIDs {sorted(v for _, v in owners)}", "p5-identifiers",
                               ruling="e3-s6-shared-attribute")
                else:
                    stats["EIN shared by several UnitIDs (not landed; EIN never merges)"] += 1
                continue
            if not grammar_ok(*node):
                self.queue("grammar-misfit", f"value fails the {node[0]} definition's pattern", kind, node, None,
                           "identifier", None, methods["ipeds"], r["locator"], None, "p5-identifiers")
                continue
            idx.attach(kind, era_owner(r["source_identifier"], r["valid_from"]), node, source="p5-identifiers",
                       method=methods["ipeds"], locator=r["locator"], valid_from=_year_start(r["valid_from"]),
                       valid_through=_year_end(r["valid_to"]))

        for (opeid, owner), (locator, start, end, _) in sorted(shared_spans.items(), key=lambda kv: (kv[0][0], kv[0][1])):
            self.attribute(kind, owner, "opeid_participation", opeid, methods["ipeds"], locator, "p5-identifiers",
                           "e3-s6-shared-attribute", valid_from=start, valid_through=end)
        stats["E3 s6: shared OPEIDs (attributes, never keys)"] = len({o for o, _ in shared_spans})
        stats["E3 s6: opeid_participation attributes"] = len(shared_spans)

        # Asserted crosswalks. Double-assigned UnitIDs and ROR-vs-Wikidata disagreements go to the queue whole.
        judg = self.pins.rows("p5-judgements")

        def nodes(r: Mapping[str, Any]) -> tuple[Node, Node]:
            ls, rs = P5_SCHEMES[r["left_scheme"]], P5_SCHEMES[r["right_scheme"]]
            return (ls, normalize(ls, r["left_value"])), (rs, normalize(rs, r["right_value"]))

        def grade(method: str) -> str:
            return GRADE_WIKIDATA if "wikidata-sparql" in method else GRADE_PUBLISHER

        p1771 = [(nodes(r), r) for r in judg if r["method"].endswith("-P1771")]
        items_of, units_of = defaultdict(set), defaultdict(set)
        for (qid, unit), _ in p1771:
            items_of[unit].add(qid)
            units_of[qid].add(unit)
        doubtful_units = {u[1] for u, q in items_of.items() if len(q) > 1} | {
            u[1] for q, us in units_of.items() if len(us) > 1 for u in us}
        p6782 = {qid: ror for (qid, ror), r in ((nodes(r), r) for r in judg if r["method"].endswith("-P6782"))}
        ror_ext_conflicts = {(ror, qid) for (ror, qid), r in ((nodes(r), r) for r in judg
                                                              if "ror-v2.16-external_ids" in r["method"])
                             if qid in p6782 and p6782[qid] != ror}

        def held(r: Mapping[str, Any], left: Node, right: Node, category: str, reason: str, detail: str) -> None:
            self.queue(category, reason, kind, left, right, "positive", grade(r["method"]), r["method"],
                       r["locator"], detail, "p5-judgements")

        def link(left: Node, right: Node, r: Mapping[str, Any], *, may_attach_qid: bool) -> None:
            """Collect the assertion; attach an unowned side to the owned one when admissible."""
            self.assert_pair(Assertion(kind, left, right, grade(r["method"]), r["method"],
                                       _timestamp(r["fetched_at"]),
                                       f"{r['asserted_by_system']} record {r['asserted_by_record']} asserts "
                                       f"{left[0]} {left[1]} = {right[0]} {right[1]} ({r['detail'] or r['method']}).",
                                       r["locator"], "p5-judgements"))
            owners = (idx.entity_of(kind, left), idx.entity_of(kind, right))
            if (owners[0] is None) == (owners[1] is None):
                return  # both unowned (maybe later), or both owned (settled as a judgement or a conflict)
            owner, free = (owners[0], right) if owners[0] else (owners[1], left)
            if free[0] == "ror" and ror_status.get(free[1]) == "withdrawn":
                stats["ROR withdrawn: not attached (D6: a ROR lifecycle note)"] += 1
                return
            if free[0] == "wikidata_org" and (not may_attach_qid or free[1] in other_subunits):
                return
            idx.attach(kind, owner, free, source="p5-judgements", method=r["method"], locator=r["locator"])

        for (qid, unit), r in p1771:
            if unit[1] in doubtful_units:
                held(r, qid, unit, "wikidata-double-unitid", "Wikidata gives this UnitID to several items, or this "
                     "item several UnitIDs", f"items of {unit[1]}: {sorted(q for _, q in items_of[unit])}")
                continue
            link(qid, unit, r, may_attach_qid=True)

        def rest(final: bool) -> None:
            for r in judg:
                m = r["method"]
                if m.endswith("-P1771") or "upstream-crosswalk@scorecard" in m or m.endswith("ipeds-hd2002-2024"):
                    continue
                left, right = nodes(r)
                if "ror-v2.16-external_ids" in m and (left, right) in ror_ext_conflicts:
                    if final:
                        held(r, left, right, "ror-wikidata-conflict", "ROR's own Wikidata id names an item whose "
                             "P6782 names another ROR", f"{right[1]} P6782 = {p6782[right][1]}")
                    continue
                if m.endswith("coclaim-P1771-P6782") and right[1] in doubtful_units:
                    continue  # rides on a held P1771 statement
                link(left, right, r, may_attach_qid="ror-v2.16-external_ids" in m)
            for r in self.pins.rows("p5-transitive"):
                ror, unit = ("ror", normalize("ror", r["ror"])), ("ipeds_unitid", r["ipeds_unitid"])
                if r["also_direct_coclaim"] == "True" or unit[1] in doubtful_units or any(
                        a == ror for a, _ in ror_ext_conflicts):
                    continue
                link(ror, unit, {"method": "upstream-crosswalk@ror-wikidata-p1771-transitive",
                                 "fetched_at": "2026-12-04T19:30:25+00:00", "asserted_by_system": "ror+wikidata",
                                 "asserted_by_record": r["via_qid"], "locator": f"ror {r['ror']} via {r['via_qid']}",
                                 "detail": "transitive only: ROR external id -> item -> P1771 (sheet C: E3, flagged)"},
                     may_attach_qid=False)

        # R14: a ROR record the owner split from the item it was attached to is its own organization.
        for ror_id, (name, org_kind_, _) in OWNER_SPLIT_RORS.items():
            r = record[("ror", ror_id)]
            org(("ror", ror_id), r["display_name"] or name, org_kind_, status=r["status"], state=r["state"])
        rest(final=False)
        # ROR-only education records (no UnitID by any route) become entities of their own.
        before = len(idx.specs)
        for r in inst:
            if (r["source_system"] == "ror" and r["status"] in ("active", "inactive") and r["country"] == "US"
                    and "education" in (r["types"] or "") and idx.entity_of(kind, ("ror", r["source_identifier"])) is None):
                org(("ror", r["source_identifier"]), r["display_name"], "education_organization",
                    status=r["status"], state=r["state"])
        self.landing.stats["entities:organization"]["ror-only"] = len(idx.specs) - before
        rest(final=True)
        for ror_id, (_, _, parent_ror) in OWNER_SPLIT_RORS.items():
            if (parent := idx.entity_of(kind, ("ror", parent_ror))) is not None:
                idx.specs[("ror", ror_id)]["parent"] = parent

        # Scorecard and IPEDS OPEID<->UnitID pairs land where the OPEID landed on that UnitID.
        for r in judg:
            m = r["method"]
            if "upstream-crosswalk@scorecard" in m or m.endswith("ipeds-hd2002-2024"):
                opeid, unit = nodes(r)
                self.assert_pair(Assertion(kind, opeid, unit, GRADE_PUBLISHER, m, _timestamp(r["fetched_at"]),
                                           f"{r['asserted_by_system']} pairs OPEID {opeid[1]} with UnitID {unit[1]} "
                                           f"({r['detail'] or m}).", r["locator"], "p5-judgements"))

        # UnitID re-use candidates beyond the one adjudicated split (D4) wait for review.
        reuse = self.pins.rows("p5-reuse")
        strong = [r for r in reuse if "|" in (r["opeid6_values"] or "") and "|" in (r["ein_values"] or "")
                  and (r["n_names"] or 0) > 1 and r["unitid"] not in UNITID_ERA_SPLITS]
        # E3 section 7: not a re-issue (same campus, ownership changed) when the campus kept one city and state in
        # every HD year (the landing gate); a move holds the row for a read. Mills (118888) is the split precedent.
        places: defaultdict[str, set[tuple[str, str]]] = defaultdict(set)
        for loc in self.pins.rows("land3-unitid-locations"):
            places[loc["unitid"]].add(((loc["city"] or "").strip().upper(), loc["state"] or ""))
        for r in strong:
            if not places[r["unitid"]]:
                raise ValueError(f"E3 s7: no HD locations for UnitID reuse candidate {r['unitid']}")
            self.queue("unitid-reuse-candidate", "OPEID6, EIN and name all changed under one UnitID: possibly a "
                       "re-issued UnitID (D4 splits only adjudicated cases)", kind, ("ipeds_unitid", r["unitid"]), None,
                       "identifier", None, methods["ipeds"], None,
                       f"opeid6 {r['opeid6_values']}; ein {r['ein_values']}; {r['name_history']}", "p5-reuse",
                       ruling="e3-s7-ownership-change" if len(places[r["unitid"]]) == 1 else "e3-s7-state-gate-held")
        stats["reuse table rows (UnitIDs with >1 OPEID6 or EIN)"] = len(reuse)
        recount = defaultdict(lambda: (set(), set()))
        for r in ids:
            if r["source_system"] == "ipeds" and r["id_scheme"] in ("opeid6", "ein"):
                recount[r["source_identifier"]][r["id_scheme"] == "ein"].add(r["id_value"])
        stats["reuse recount from identifiers (>1 OPEID6 or >1 EIN)"] = sum(
            1 for o6, ein in recount.values() if len(o6) > 1 or len(ein) > 1)

        # Merges (IPEDS NEWID): the merged entity redirects to the live end of its chain; its identifiers end.
        latest = {r["source_identifier"]: r["status"] for r in inst if r["source_system"] == "ipeds"}
        for unitid, (target, since, evidence) in sorted(merged_into.items()):
            spec = idx.specs.get(("ipeds_unitid", unitid))
            if spec is None or latest.get(unitid) != "merged":
                # A combine event on a UnitID the latest directory still lists as operating (118888) is not a merge.
                stats["IPEDS combine events on UnitIDs still operating (not merged)"] += spec is not None
                continue
            seen, end = {unitid}, target
            while end in merged_into and end not in seen:
                seen.add(end)
                end = merged_into[end][0]
            target_spec = idx.specs.get(("ipeds_unitid", end))
            if target_spec is None or end in seen:
                self.queue("merge-target-missing", "IPEDS marks the UnitID combined into a UnitID the directory "
                           "does not carry (or a cycle)", kind, ("ipeds_unitid", unitid), ("ipeds_unitid", target),
                           "merged", None, methods["ipeds"], None, evidence, "p5-lifecycle")
                continue
            spec["row"]["status"] = "merged"
            spec["redirect"] = (target_spec["anchor"], "merged", since)
            spec["events"] = [e for e in spec["events"] if e[0] != "deactivated"]
            spec["events"].append(("merged", since, target_spec["anchor"], evidence))
        for spec in idx.specs.values():
            if spec["row"]["status"] == "merged":
                since = spec["redirect"][2]
                spec["identifiers"] = [
                    (s, v, p, vf if vf is None or vf <= since else None, vt if vt is not None and vt <= since else since)
                    for s, v, p, vf, vt in spec["identifiers"]]
        self.landing.stats["entities:organization"]["merged (redirected)"] = sum(
            1 for s in idx.specs.values() if s["row"]["status"] == "merged")

        # Parents: a campus's current IPEDS system; a school unit's institution.
        edges = self.pins.rows("p5-edges")
        system_of: dict[str, tuple[str, str]] = {}
        for r in edges:
            if r["relation"] == "member_of_system" and r["valid_to"] == str(HD_LATEST_YEAR):
                best = system_of.get(r["child_id"])
                if best is None or (r["valid_from"], r["parent_id"]) > best:
                    system_of[r["child_id"]] = (r["valid_from"], r["parent_id"])
        for unitid, (_, code) in system_of.items():
            spec = idx.specs.get(("ipeds_unitid", unitid))
            if spec is not None and spec["row"]["status"] != "merged" and ("ipeds_system", code) in idx.specs:
                spec["parent"] = ("ipeds_system", code)
        rank = {"wikidata:P749": 0, "wikidata:P361": 1, "wikidata:P355_rev": 2, "wikidata:P527_rev": 3}
        candidates: dict[str, list[tuple[int, Node]]] = defaultdict(list)
        for r in edges:
            if r["child_system"] == "wikidata" and r["child_id"] in school_level and r["parent_system"] == "wikidata":
                owner = idx.entity_of(kind, ("wikidata_org", r["parent_id"]))
                if owner is not None and owner != ("wikidata_org", r["child_id"]):
                    candidates[r["child_id"]].append((rank.get(r["asserted_by"], 9), owner))
        for qid, options in candidates.items():
            spec = idx.specs.get(("wikidata_org", qid))
            if spec is not None:
                spec["parent"] = min(options)[1]
        stats["sub-unit parents set"] = sum(1 for q in candidates if ("wikidata_org", q) in idx.specs)

        # Labels: former IPEDS names (dated), aliases, matching-only alias tokens (D6), ROR acronyms.
        label_kinds = {"former_name": "former", "ialias_raw": "alias", "ialias_token": "matching_alias",
                       "label": "alias", "alias": "alias", "official_name": "alias", "ror_display": "alias",
                       "acronym": "short"}
        seen_labels = {(a, "canonical", s["row"]["canonical_name"]) for a, s in idx.specs.items()}
        split_owners = {("wikidata_org", qid) for _, qid, _ in UNITID_ERA_SPLITS.values()}
        later_era_names = {r["name"].strip() for r in self.pins.rows("p5-aliases")
                           if r["source_identifier"] in UNITID_ERA_SPLITS and r["source_system"] == "ipeds"
                           and r["valid_from"] and int(r["valid_from"]) >= UNITID_ERA_SPLITS[r["source_identifier"]][0]}
        for r in self.pins.rows("p5-aliases"):
            label_kind = label_kinds.get(r["kind"])
            system = P5_RECORD_SYSTEMS.get(r["source_system"])
            if label_kind is None or system is None or not (r["name"] or "").strip():
                continue
            owner = (era_owner(r["source_identifier"], r["valid_from"]) if system == "ipeds_unitid"
                     else idx.entity_of(kind, (system, normalize(system, r["source_identifier"]))))
            if owner is None or owner not in idx.specs:
                continue
            name = r["name"].strip()
            spec = idx.specs[owner]
            if owner in split_owners and name in later_era_names:
                continue  # Wikidata and ROR label the earlier holder with the later holder's names
            if name == spec["row"]["canonical_name"] and label_kind != "former":
                continue
            if label_kind in {"alias", "matching_alias", "short"} and is_poison_org_label(
                name, label_kind=label_kind
            ):
                continue
            if (owner, label_kind, name) in seen_labels:
                continue
            seen_labels.add((owner, label_kind, name))
            dated = label_kind == "former"
            spec["labels"].append((label_kind, name, _year_start(r["valid_from"]) if dated else None,
                                   _year_end(r["valid_to"]) if dated else None))

    # -- government bodies (GOV-B: committees and courts; plans/gov-bodies.md GB3) -----------------
    def committees(self) -> None:  # noqa: C901 - one pass per GOV-B committee table
        """One organization per congress.gov systemCode (G1 D9), era-dated labels, THOMAS ids and LCNAF.

        Committees are public bodies, published as agencies are. The THOMAS and LCNAF pairs land as the
        bundle's E4 judgements once both sides are on the code's entity; the four LCNAF ids congress.gov
        puts on several codes, the codes carrying several LCNAF ids, the parent and era disagreements, the
        Wikidata P244 disagreements and the two D9 split candidates go to the queue. The ten derivation
        exceptions stay evidence: the pinned file is an original of the release.
        """
        idx, kind, stats = self.index, "organization", self.landing.stats["committees"]
        source = "gb-committee-entities"
        fetched = _timestamp(self.pins[source].fetched_at)
        entities = self.pins.rows(source)
        codes = {r["source_identifier"] for r in entities}
        multi = {r["system_code"] for r in self.pins.rows("gb-committee-lcnaf-multi")}
        # E3 section 10: each heading's era, the union of the congress.gov history entries that carry it (open when
        # any entry is open).
        spans: dict[tuple[str, str], list[tuple[date | None, date | None]]] = defaultdict(list)
        for r in self.pins.rows("gb-committee-lcnaf-multi"):
            spans[(r["system_code"], r["lcnaf_id"])].append((_iso_date(r["start_date"]), _iso_date(r["end_date"])))
        multi_eras = {key: (min((b for b, _ in v), default=None) if all(b for b, _ in v) else None,
                            None if any(e is None for _, e in v) else max(e for _, e in v))
                      for key, v in spans.items()}
        held_parent = {r["system_code"]: r for r in self.pins.rows("gb-committee-parents")}
        for r in entities:
            code = r["source_identifier"]
            if r["source_system"] != "house-committee-code":
                raise ValueError(f"Committee {code} is keyed on {r['source_system']}, not house-committee-code")
            name = (r["current_name"] or "").strip()
            if not name:
                raise ValueError(f"Committee {code} has no name")
            anchor = ("house_committee", code)
            self.claim(source, "house_committee", code, kind, COMMITTEE_METHOD, f"committees.parquet system_code={code}")
            parent = r["parent_system_code"]
            idx.add_entity({
                "kind": kind, "anchor": anchor,
                "row": {"canonical_name": name, "org_kind": "congressional_committee", "state": None, "country": "US",
                        # A historical committee answers as inactive: its records still resolve to it.
                        "status": "active" if r["is_current"] else "inactive", "audience": PUBLIC},
                "identifiers": [(*anchor, True, None, None)], "labels": [("canonical", name, None, None)],
                # The three parent disagreements are held (queued below), not set either way.
                "parent": ("house_committee", parent) if parent and parent in codes and code not in held_parent else None,
                "events": [],
            })
        stats["entities"] = len(entities)
        # Per-tenure labels (R2): every history entry keeps its own interval, so a name used in two
        # tenures (A -> B -> A) is two rows, never one widened span. The publisher's current name is the
        # canonical label from the last tenure's start; earlier tenures' names are former labels; the last
        # tenure's official and Library of Congress names are aliases over that tenure. A tenure ends the
        # day before the next begins when congress.gov stamps both on one date.
        eras: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in self.pins.rows("gb-committee-labels"):
            eras[r["system_code"]].append(r)
        rows_added = 0
        for code, rows in sorted(eras.items()):
            spec = idx.specs[("house_committee", code)]
            rows.sort(key=lambda r: (r["start_date"], r["era_index"]))
            starts = {_iso_date(r["start_date"]) for r in rows}
            spans: dict[tuple[str, str], list[list[date | None]]] = defaultdict(list)
            for position, r in enumerate(rows):
                begin, finish = _iso_date(r["start_date"]), _iso_date(r["end_date"])
                if finish is not None and finish in starts and finish > begin:
                    finish -= timedelta(days=1)
                last = position == len(rows) - 1
                for label in sorted({(r["official_name"] or "").strip(), (r["loc_name"] or "").strip()} - {""}):
                    kind_ = "alias" if last else "former"
                    if last and finish is None and label == spec["row"]["canonical_name"]:
                        continue  # the open canonical row below carries it over this open tenure
                    # F6: an ended final tenure keeps its dated row beside the canonical display label, which
                    # guard:canonical-label-agrees keeps current for every entity, inactive ones included.
                    spans[(kind_, label)].append([begin, finish])
            # Overlapping history entries of one name (congress.gov sometimes overlaps eras: ssaf14) are one
            # tenure; separated ones stay separate rows.
            for (kind_, label), intervals in sorted(spans.items()):
                intervals.sort(key=lambda iv: iv[0])
                merged: list[list[date | None]] = []
                for begin, finish in intervals:
                    if merged and (merged[-1][1] is None or merged[-1][1] >= begin):
                        merged[-1][1] = None if merged[-1][1] is None or finish is None else max(merged[-1][1], finish)
                    else:
                        merged.append([begin, finish])
                for begin, finish in merged:
                    spec["labels"].append((kind_, label, begin, finish))
                    rows_added += 1
            last_start = _iso_date(rows[-1]["start_date"])
            spec["labels"] = [("canonical", label, last_start, None) if kind_ == "canonical" else (kind_, label, vf, vt)
                              for kind_, label, vf, vt in spec["labels"]]
        stats["tenure labels"] = rows_added
        stats["committees with a dated canonical"] = len(eras)

        # THOMAS ids and LCNAF ids attach through the bundle's code pairs, then land as its judgements.
        held_ids = {r["key"] for r in self.pins.rows("gb-committee-queue") if r["kind"] == "lcnaf-id-on-two-codes"}
        method_of = {"thomas-committee-id": f"ct-normalize@{CT_COMMIT}", "lcnaf-id": f"congress-gov-history@{CONGRESS_GOV_PIN}"}
        system_of = {"thomas-committee-id": "thomas_committee", "lcnaf-id": "lcnaf"}
        for r in self.pins.rows("gb-committee-judgements"):
            if r["left_source_system"] != "house-committee-code" or r["judgement"] != "positive":
                raise ValueError(f"Unexpected committee judgement {r['left_source_system']} {r['judgement']}")
            code, system, value = r["left_source_identifier"], system_of[r["right_source_system"]], r["right_source_identifier"]
            anchor, node, method = ("house_committee", code), (system, value), method_of[r["right_source_system"]]
            locator = r["source_locator"] or f"committees.parquet system_code={code}"
            self.claim("gb-committee-judgements", system, value, kind, method, locator, holder=anchor)
            if value in held_ids:
                continue  # queued below as lcnaf-id-on-two-codes
            era: tuple[date | None, date | None] = (None, None)
            if system == "lcnaf" and code in multi:
                # E3 section 10: an era heading lands on the one committee entity, dated where congress.gov dates it.
                era = multi_eras[(code, value)]
                landed = idx.attach(kind, anchor, node, source="gb-committee-judgements", method=method,
                                    locator=locator, valid_from=era[0], valid_through=era[1])
                self.queue("committee-lcnaf-multi-id", "congress.gov gives this committee code several LCNAF ids "
                           "(eras or renames); held for review per the bundle", kind, anchor, node, "positive",
                           r["evidence_grade_proposed"], method, locator, r["rationale"], "gb-committee-judgements",
                           ruling="e3-s10-era-heading" if landed else "e3-s10-gov-b-held")
                if landed:
                    self.assert_pair(Assertion(kind, anchor, node, r["evidence_grade_proposed"], method, fetched,
                                               f"{r['rationale']} ({r['method_version']}); era heading "
                                               f"{era[0] or '..'}..{era[1] or '..'} (E3 section 10)", locator,
                                               "gb-committee-judgements"))
                continue
            if idx.attach(kind, anchor, node, source="gb-committee-judgements", method=method, locator=locator):
                self.assert_pair(Assertion(kind, anchor, node, r["evidence_grade_proposed"], method, fetched,
                                           f"{r['rationale']} ({r['method_version']})", locator,
                                           "gb-committee-judgements"))
        for r in self.pins.rows("gb-committee-queue"):
            category = f"committee-{r['kind']}"
            if r["kind"] == "lcnaf-id-on-two-codes":
                left, right = ("lcnaf", r["key"]), None
            else:
                left, right = ("house_committee", r["key"]), None
            self.queue(category, r["kind"].replace("-", " "), kind, left, right,
                       "identifier" if right is None else "positive", None, f"gov-b-review@{CONGRESS_GOV_PIN}",
                       f"review_queue.parquet key={r['key']}", r["detail"], "gb-committee-queue")
        # congress.gov publishes some committees under several codes (BUNDLE.md decision 5): all keep their
        # entity (one per systemCode, D9); the possible duplicates wait for the owner.
        for code, other in DUPLICATE_COMMITTEE_CODES:
            if ("house_committee", code) in idx.specs and ("house_committee", other) in idx.specs:
                self.queue("committee-possible-duplicate", "congress.gov publishes this committee under another "
                           "code too; both keep their entity until the owner rules", kind, ("house_committee", code),
                           ("house_committee", other), "positive", None, f"gov-b-review@{CONGRESS_GOV_PIN}",
                           "BUNDLE.md GA4 decision 5", None, "gb-committee-entities")

    def courts(self) -> None:
        """Federal courts as organizations anchored on the CourtListener id (G1 D8: the mapping lives here).

        PACER PCL ids and the 112 FJC court labels both methods agree on attach as the bundle's E4
        judgements; the FJC court name rides as an alias label. The bundle's queue (47 labels, 7 PCL
        irregulars) goes to the queue; courts-db's fjc_court_id stays an attribute (district and
        bankruptcy courts share it) and is not landed.
        """
        idx, kind = self.index, "organization"
        source = "gb-court-entities"
        fetched = _timestamp(self.pins[source].fetched_at)
        courts = self.pins.rows(source)
        ids = {r["id"] for r in courts}
        for r in courts:
            name = (r["full_name"] or "").strip()
            if not name:
                raise ValueError(f"Court {r['id']} has no name")
            anchor = ("courtlistener_court", r["id"])
            self.claim(source, "courtlistener_court", r["id"], kind, COURTS_METHOD, f"courts-2026-06-30.csv id={r['id']}")
            labels = [("canonical", name, None, None)]
            if r["short_name"] and r["short_name"].strip() not in ("", name):
                labels.append(("short", r["short_name"].strip(), None, None))
            idx.add_entity({
                "kind": kind, "anchor": anchor,
                "row": {"canonical_name": name, "org_kind": "court", "state": None, "country": "US",
                        "status": "active" if r["in_use"] == "t" else "inactive", "audience": PUBLIC},
                "identifiers": [(*anchor, True, None, None)], "labels": labels,
                "parent": ("courtlistener_court", r["parent_court_id"]) if r["parent_court_id"] in ids else None,
                "events": [],
            })
        self.landing.stats["courts"]["entities"] = len(courts)
        fjc_names = {r["court_label_id"].rsplit("fjc-court-label:", 1)[1]: r["court_name_raw"]
                     for r in self.pins.rows("gb-court-fjc-labels")}
        for r in self.pins.rows("gb-court-judgements"):
            if r["left_source_system"] != "courtlistener-court-id" or r["judgement"] != "positive":
                raise ValueError(f"Unexpected court judgement {r['left_source_system']} {r['judgement']}")
            anchor = ("courtlistener_court", r["left_source_identifier"])
            raw = r["right_source_identifier"]
            if r["right_source_system"] == "pacer-pcl-court-id":
                node, method = ("pacer_pcl_court", raw), "pcl-derive@v1"
            elif r["right_source_system"] == "fjc-court-label":
                node, method = ("fjc_court_label", raw.rsplit("fjc-court-label:", 1)[1]), COURT_LABEL_METHOD
            else:
                raise ValueError(f"Unexpected court system {r['right_source_system']}")
            self.claim("gb-court-judgements", node[0], node[1], kind, method, r["source_locator"], holder=anchor)
            if idx.attach(kind, anchor, node, source="gb-court-judgements", method=method, locator=r["source_locator"]):
                self.assert_pair(Assertion(kind, anchor, node, r["evidence_grade_proposed"], method, fetched,
                                           f"{r['rationale']} ({r['method_version']})", r["source_locator"],
                                           "gb-court-judgements"))
                if node[0] == "fjc_court_label" and (label := (fjc_names.get(node[1]) or "").strip()):
                    spec = idx.specs[anchor]
                    if label != spec["row"]["canonical_name"] and ("alias", label) not in {
                            (k, v) for k, v, *_ in spec["labels"]}:
                        spec["labels"].append(("alias", label, None, None))
        label_of_name: dict[str, str] = {}
        for r in self.pins.rows("gb-court-fjc-labels"):
            if label_of_name.setdefault(r["court_name_raw"], r["court_label_id"]) != r["court_label_id"]:
                raise ValueError(f"Two FJC court labels share the name {r['court_name_raw']!r}")
        for r in self.pins.rows("gb-court-queue"):
            ruling = None
            if r["kind"] == "fjc-label-seat-prefix-only":
                # E3 section 12: accepted on the seat prefix, the one method that answers.
                left = ("fjc_court_label", label_of_name[r["key"]].rsplit("fjc-court-label:", 1)[1])
                court = ("courtlistener_court", re.fullmatch(r".*; seat prefix gives ([a-z0-9]+)", r["detail"])[1])
                if court not in idx.specs:
                    raise ValueError(f"E3 s12: the seat prefix names court {court[1]}, which did not land")
                locator = f"review_queue.parquet key={r['key']}"
                self.claim("gb-court-queue", "fjc_court_label", left[1], kind, COURT_LABEL_METHOD, locator, holder=court)
                if idx.attach(kind, court, left, source="gb-court-queue", method=COURT_LABEL_METHOD, locator=locator):
                    self.assert_pair(Assertion(kind, court, left, "E4", COURT_LABEL_METHOD, fetched,
                                               f"The FJC court label {r['key']!r} maps to {court[1]} by the seat "
                                               f"prefix; courts-db's answer is ambiguous ({r['detail']}). Accepted "
                                               "on the seat prefix (E3 section 12).", locator, "gb-court-queue"))
                    ruling = "e3-s12-seat-prefix-landed"
                    spec = idx.specs[court]
                    if r["key"] != spec["row"]["canonical_name"] and ("alias", r["key"]) not in {
                            (k, v) for k, v, *_ in spec["labels"]}:
                        spec["labels"].append(("alias", r["key"], None, None))
                else:
                    ruling = "e3-s12-court-held"
            elif r["kind"].startswith("fjc-label"):
                left = ("fjc_court_label", label_of_name[r["key"]].rsplit("fjc-court-label:", 1)[1])
            elif r["kind"] == "pcl-listed-not-derived":
                left = ("pacer_pcl_court", r["key"])
            else:
                left = ("courtlistener_court", r["key"])
            self.queue(f"court-{r['kind']}", r["kind"].replace("-", " "), kind, left, None, "identifier", None,
                       COURT_LABEL_METHOD if r["kind"].startswith("fjc-label") else "pcl-derive@v1",
                       f"review_queue.parquet key={r['key']}", r["detail"], "gb-court-queue", ruling=ruling)

    # -- SEC insiders (RL4: plans/relationships.md; ss-wjng 2026-12-05 dispositions; ss-q1o3) -------
    def sec_insiders(self) -> None:
        """Mint RL4 issuers and organization reporting owners as sec organizations, and person owners as sec_person.

        Issuers: every issuer CIK no landed sec organization holds, with its latest SEC name (once_per_entity
        anchor plus a non-blank name; disposition a). Organization owners (ss-q1o3): every organization reporting
        owner CIK no landed sec organization already holds (GLEIF, issuer, or E3 s8 re-kind) mints on its
        once_per_entity sec CIK anchor — verified institutional corporate filers as publishable ``sec_registrant``
        (rulings.PUBLIC_FEDERAL_RECORDS) and trust/GRAT reporting owners (rulings.TRUST_MARKERS) as internal
        ``sec_reporting_trust``. People: owners the name-token rule makes people stay internal ``sec_person``
        (D4). Ambiguous owners, 'other'-flag edges and edges without a usable period go to the queue (b, c).
        """
        insiders = landed_insiders(self.pins)
        if insiders is None:
            return
        idx, stats = self.index, self.landing.stats["sec-insiders"]
        source, method = "rl4-issuer-ciks", RL4_METHOD
        landed_before = minted = 0
        for cik, name in zip(insiders.issuers["cik"].to_pylist(), insiders.issuers["issuer_name"].to_pylist(),
                             strict=True):
            if cik in SEED_FIXTURE_CIKS:
                raise ValueError(f"RL4 names the constructed fixture CIK {cik}")
            anchor = ("sec", cik)
            if idx.entity_of("organization", anchor) is not None:
                landed_before += 1
                continue
            name = (name or "").strip()
            if not name or not grammar_ok(*anchor):
                self.queue("sec-issuer-unmintable", "an issuer needs a sec-cik anchor and a non-blank name",
                           "organization", anchor, None, "identifier", None, method,
                           f"rl4_issuer_ciks.parquet cik={cik}", name or None, source)
                continue
            self.claim(source, "sec", cik, "organization", method, f"rl4_issuer_ciks.parquet cik={cik}")
            idx.add_entity({"kind": "organization", "anchor": anchor,
                            "row": {"canonical_name": name, "org_kind": "sec_registrant", "state": None,
                                    "country": None, "status": "active", "audience": PUBLIC},
                            "identifiers": [(*anchor, True, None, None)], "labels": [("canonical", name, None, None)],
                            "parent": None, "events": []})
            minted += 1
        stats["issuers already landed"], stats["issuers minted"] = landed_before, minted
        owners = insiders.owners.to_pylist()
        sec_ok = getattr(insiders, "sec_owner_kind", None)
        sec_ok_by_cik = sec_ok.by_cik if sec_ok is not None else {}
        sec_ok_org_class = sec_ok.org_classification_by_cik if sec_ok is not None else {}
        self.rekind_owners(owners, method)
        for row in owners:
            cik = row["cik"]
            sec_ok_res = sec_ok_by_cik.get(cik)
            if sec_ok_res is not None:
                if sec_ok_res.disposition == "closed":
                    detail = (
                        f"{row['name']!r}; {row['edges']} standing edges; "
                        f"classified as {sec_ok_res.classification} ({sec_ok_res.reason})"
                    )
                else:
                    detail = f"{row['name']!r}; {row['edges']} standing edges held"
                self.queue("sec-owner-kind", "the owner-kind rule cannot tell a person from an organization (a "
                           "weak organization marker, several names, or a CIK that is also an issuer)", "person",
                           ("sec_person", cik), None, "identifier", None, method,
                           f"rl4_standing_role_edges.parquet owner_cik={cik}",
                           detail, "rl4-standing-edges", ruling=sec_ok_res.ruling)
            if row["kind"] == "person" and TRUST_TITLE.search(row["name"] or ""):
                # E3 s8 class rule: a trust or GRAT is an organization, never linked to individuals its title names.
                raise ValueError(f"E3 s8: SEC owner {cik} {row['name']!r} is a trust or GRAT, not a person")
            if row["kind"] == "person":
                anchor = ("sec_person", cik)
                name = (row["name"] or "").strip()
                doubts, mint = person_issuance(
                    name, org_holds_cik=idx.entity_of("organization", ("sec", cik)) is not None,
                    issued=("person", *anchor) in self.issued)
                if doubts:
                    self.queue("sec-person-review", "an SEC reporting owner the token rule made a person, without "
                               "affirmative person evidence", "person", anchor, None, "identifier", None, method,
                               f"rl4_standing_role_edges.parquet owner_cik={cik}",
                               f"{row['name']!r}: {'; '.join(doubts)}; "
                               f"{'already issued, kept pending review' if mint else 'not minted'}",
                               "rl4-standing-edges",
                               ruling="e3-s8-person-confirmed" if cik in S8_CONFIRMED_PERSONS else None)
                    stats["people held for review"] += 1
                if not mint:
                    continue
                name = name or f"SEC reporting owner {cik}"
                self.claim("rl4-standing-edges", "sec_person", cik, "person", method,
                           f"rl4_standing_role_edges.parquet owner_cik={cik}")
                idx.add_entity({"kind": "person", "anchor": anchor,
                                "row": {"canonical_name": name, "normalized_name": _normalized_name(name),
                                        "birth_year": None, "primary_role": "sec_insider", "status": "active",
                                        "audience": INTERNAL},
                                "identifiers": [(*anchor, True, None, None)],
                                "labels": [("canonical", name, None, None)]})
                stats["people minted"] += 1
            elif row["kind"] == "organization":
                if cik in SEED_FIXTURE_CIKS:
                    raise ValueError(f"RL4 names the constructed fixture CIK {cik}")
                anchor = ("sec", cik)
                if idx.entity_of("organization", anchor) is not None:
                    stats["org owners already landed"] += 1
                    continue
                name = (row["name"] or "").strip()
                if not name or not grammar_ok(*anchor):
                    category = "grammar-misfit" if not grammar_ok(*anchor) else "upstream-hold"
                    reason = ("value fails the sec definition's pattern" if category == "grammar-misfit"
                              else "the record has a blank name; an entity needs a canonical name")
                    self.queue(category, reason, "organization", anchor, None, "identifier", None, method,
                               f"rl4_standing_role_edges.parquet owner_cik={cik}", name or None, "rl4-standing-edges")
                    stats["org owners unmintable"] += 1
                    continue
                org_kind, audience = rl4_org_owner_classification(name)
                if cik in sec_ok_org_class and sec_ok_org_class[cik] != (org_kind, audience):
                    raise ValueError(
                        f"sec-owner-kind lockstep violation for {cik} {name!r}: "
                        f"{(org_kind, audience)} != {sec_ok_org_class[cik]}"
                    )
                self.claim("rl4-standing-edges", "sec", cik, "organization", method,
                           f"rl4_standing_role_edges.parquet owner_cik={cik}")
                idx.add_entity({"kind": "organization", "anchor": anchor,
                                "row": {"canonical_name": name, "org_kind": org_kind, "state": None,
                                        "country": None, "status": "active", "audience": audience},
                                "identifiers": [(*anchor, True, None, None)],
                                "labels": [("canonical", name, None, None)], "parent": None, "events": []})
                stats["org owners minted"] += 1
                stats[f"org owners minted ({audience})"] += 1
            elif row["kind"] == "ambiguous" and sec_ok_res is None:
                self.queue("sec-owner-kind", "the owner-kind rule cannot tell a person from an organization (a "
                           "weak organization marker, several names, or a CIK that is also an issuer)", "person",
                           ("sec_person", cik), None, "identifier", None, method,
                           f"rl4_standing_role_edges.parquet owner_cik={cik}",
                           f"{row['name']!r}; {row['edges']} standing edges held", "rl4-standing-edges")
        kind_of = {row["cik"]: row["kind"] for row in owners}
        for row in insiders.held.to_pylist():
            other = row["relationship_type"] == "other"
            if row["hold"] == "self-edge" or not (other or row["hold"] == "no-usable-period"):
                continue  # self-edges are dropped and counted; ambiguous owners are queued once above
            ruling = None
            if other:  # E3 section 5: every 'other' role keeps its row, under the ruling that settled or holds it
                ruling = (OTHER_ROLE_RULINGS[row["other_bucket"]] if row["hold"] is None
                          else "e3-s5-pointer-held" if row["hold"] == "other-flag"
                          else "e3-s8-owner-kind-held" if row["hold"] == "owner-kind" else "e3-s5-no-period-held")
            self.queue("sec-role-other" if other else "sec-role-no-period",
                       "Forms 3/4/5 'other' relationship: semantics unclear, abstain (disposition c)"
                       if other else "no usable period of report for the role",
                       "organization", ("sec", row["object_identifier"]),
                       ("sec" if kind_of.get(row["subject_identifier"]) == "organization" else "sec_person",
                        row["subject_identifier"]),
                       "relationship", None, method,
                       f"rl4_standing_role_edges.parquet owner_cik={row['subject_identifier']} "
                       f"issuer_cik={row['object_identifier']} type={row['relationship_type']}",
                       f"{row['owner_name']} -> {row['issuer_name']}; role {row['role_details']}; "
                       f"seen {row['first_seen']}..{row['last_seen']}", "rl4-standing-edges", ruling=ruling)
        stats.update({f"edges {k}": v for k, v in insiders.counts.items()})

    # -- CourtListener + SCDB judicial bridges & non-Article-III federal judges (Wave 2, ss-szz0) ---
    def courtlistener_scdb(self) -> None:
        """Attach CourtListener and SCDB identifiers onto existing FJC spine entities (including former
        Members of Congress anchored on ``bioguide``), emit E1 bridge judgements and L1 claims, hold
        elevated/duplicate candidates under ``owner-cl-elevated-judge-held``, and prepare the
        ``non_article_iii_judge`` BulkRows landing."""
        from spicyentities.acquisitions.courtlistener_scdb import (
            CL_SCDB_PIN_KEYS,
            build_courtlistener_scdb_landing,
            load_courtlistener_scdb_bundle,
        )

        required_pins = tuple(CL_SCDB_PIN_KEYS.values())
        present = [k for k in required_pins if k in self.pins]
        if not present:
            return
        if len(present) != len(required_pins):
            missing = sorted(set(required_pins) - set(present))
            raise ValueError(f"CL-SCDB bundle pins incomplete; missing {missing}")

        bundle = load_courtlistener_scdb_bundle(self.pins, verify_receipts=True)
        idx = self.index
        existing_fjc_nids: set[str] = set()
        existing_spine_people: list[tuple[str, str, str, int | None]] = []
        fjc_audience_by_nid: dict[str, str] = {}
        reserved_identifiers: set[tuple[str, str]] = set()
        for spec in idx.specs.values():
            if spec["kind"] != "person":
                continue
            cname = spec["row"]["canonical_name"]
            by = spec["row"]["birth_year"]
            aud = spec["row"]["audience"]
            for sys_name, val, _, _, vt in spec["identifiers"]:
                reserved_identifiers.add((sys_name, val))
                if sys_name in ("fjc", "bioguide") and vt is None:
                    existing_spine_people.append((sys_name, val, cname, by))
                if sys_name == "fjc":
                    existing_fjc_nids.add(val)
                    fjc_audience_by_nid[val] = aud

        cl = build_courtlistener_scdb_landing(
            bundle,
            existing_fjc_nids=existing_fjc_nids,
            reserved_identifiers=reserved_identifiers,
            existing_spine_people=existing_spine_people,
            fjc_audience_by_nid=fjc_audience_by_nid,
        )
        self.landing.cl_scdb = cl

        for claim in cl.bridge_claims:
            cid = claim["claim_id"]
            if cid not in self.claim_ids:
                self.claim_ids.add(cid)
                self.landing.claims.append(claim)

        for id_row in (*cl.fjc_cl_identifiers, *cl.fjc_scdb_identifiers):
            anchor = idx.entity_of("person", (id_row["target_system"], id_row["target_identifier"]))
            if anchor is None:
                raise ValueError(
                    f"CL-SCDB bridge target {id_row['target_system']}:{id_row['target_identifier']} "
                    "not found in landed spine"
                )
            ok = idx.attach(
                "person",
                anchor,
                (id_row["source_system"], id_row["source_identifier"]),
                source=id_row["source_name"],
                method=id_row["method_version"],
                locator=id_row["locator"],
                valid_from=id_row["valid_from"],
                valid_through=id_row["valid_through"],
            )
            if not ok:
                raise ValueError(
                    f"CL-SCDB bridge identifier {id_row['source_system']}:{id_row['source_identifier']} "
                    f"failed to attach to {anchor}"
                )

        for j in (*cl.fjc_cl_judgements, *cl.fjc_scdb_judgements):
            left_anchor = idx.entity_of("person", j["left"])
            right_anchor = idx.entity_of("person", j["right"])
            if left_anchor is None or left_anchor != right_anchor:
                raise ValueError(f"CL-SCDB bridge judgement {j['left']} ~ {j['right']} did not land on one entity")
            target_aud = idx.specs[left_anchor]["row"]["audience"]
            self.landing.judgements.append({
                "kind": "person",
                "left": j["left"],
                "right": j["right"],
                "judgement": j["judgement"],
                "grade": j["grade"],
                "method": j["method"],
                "created_at": j["created_at"],
                "rationale": j["rationale"],
                "audience": target_aud,
                "actor": j["actor"],
            })
            self.landing.stats["judgements:landed"][j["method"]] += 1

        for qrow in cl.held_queue:
            qid = qrow["queue_id"]
            if qid in cl.held_decided:
                self.landing.decided[qid] = cl.held_decided[qid]
            if qid in self.queued:
                continue
            self.queued.add(qid)
            self.landing.queue.append(qrow)
            self.landing.stats[f"queue:{qrow['category']}"]["cl-scdb"] += 1

        self.landing.stats["cl-scdb"].update(cl.stats)

    # -- Civilian U.S. Senate Presidential Nominations (Wave 3A, ss-uwj0) -------------------------------
    def nominations(self) -> None:
        """Attach verified ``senate_nomination`` identifiers onto existing ``fjc``, ``bioguide``, and
        ``courtlistener_person`` (non-Article-III) judges, emit bridge and intra-nomination judgements,
        queue held name-only witness/spine overlaps, and prepare the net-new ``executive_official``
        ``BulkRows`` landing plus confirmed ``appointed_to`` relationships."""
        from spicyentities.acquisitions.nominations import (
            NOMINATIONS_PIN_KEYS,
            build_nominations_landing,
            load_nominations_bundle,
        )

        required_pins = tuple(NOMINATIONS_PIN_KEYS.values())
        present = [k for k in required_pins if k in self.pins]
        if not present:
            return
        if len(present) != len(required_pins):
            missing = sorted(set(required_pins) - set(present))
            raise ValueError(f"NOMINATIONS bundle pins incomplete; missing {missing}")

        bundle = load_nominations_bundle(self.pins, verify_receipts=True)
        idx = self.index
        existing_fjc_nids: set[str] = set()
        existing_bioguide_ids: set[str] = set()
        existing_non_a3_ids: set[str] = set()
        person_audience_by_key: dict[tuple[str, str], str] = {}
        reserved_identifiers: set[tuple[str, str]] = set()

        for spec in idx.specs.values():
            if spec["kind"] != "person":
                continue
            aud = spec["row"]["audience"]
            for sys_name, val, _, _, _ in spec["identifiers"]:
                reserved_identifiers.add((sys_name, val))
                if sys_name == "fjc":
                    existing_fjc_nids.add(val)
                    person_audience_by_key[(sys_name, val)] = aud
                elif sys_name == "bioguide":
                    existing_bioguide_ids.add(val)
                    person_audience_by_key[(sys_name, val)] = aud

        cl_scdb = self.landing.cl_scdb
        if cl_scdb is not None and cl_scdb.non_a3_people_landing.entities.num_rows > 0:
            ent_tbl = cl_scdb.non_a3_people_landing.entities
            for anc_sys, anc_id, aud in zip(
                ent_tbl["anchor_system"].to_pylist(),
                ent_tbl["anchor_identifier"].to_pylist(),
                ent_tbl["audience"].to_pylist(),
                strict=True,
            ):
                reserved_identifiers.add((anc_sys, anc_id))
                if anc_sys == "courtlistener_person":
                    existing_non_a3_ids.add(anc_id)
                    person_audience_by_key[(anc_sys, anc_id)] = aud

        # Leave `existing_org_identifiers=None`; `_seed_data.py` computes live `audience` for every
        # `appointed_to` edge via `apply_relationship_audience_policy()` without reloading agency_view.
        from spicyentities.acquisitions.official_tenures import PIN as TENURE_PIN

        judge_services = [
            (r["subject_identifier"], r["object_identifier"], r["valid_from"], r["valid_through"])
            for r in (self.pins.rows(TENURE_PIN) if TENURE_PIN in self.pins else ())
            if r["relationship_type"] == "judge_of"
        ]
        nom = build_nominations_landing(
            bundle,
            existing_fjc_nids=existing_fjc_nids,
            existing_bioguide_ids=existing_bioguide_ids,
            existing_non_a3_ids=existing_non_a3_ids,
            existing_org_identifiers=None,
            reserved_identifiers=reserved_identifiers,
            person_audience_by_key=person_audience_by_key,
            judge_services=judge_services,
        )
        self.landing.nominations = nom

        # Partition bridge L1 claims strictly between Python `landing.claims` (spine FJC/Bioguide attachments)
        # and Arrow `claims_bulk` in `_seed_data.py` (bulk non-A3 courtlistener_person attachments).
        for claim in nom.bridge_claims:
            if claim["holder_system"] == "courtlistener_person":
                continue
            cid = claim["claim_id"]
            if cid not in self.claim_ids:
                self.claim_ids.add(cid)
                self.landing.claims.append(claim)

        for id_row in (*nom.fjc_identifiers, *nom.bio_identifiers):
            anchor = idx.entity_of("person", (id_row["target_system"], id_row["target_identifier"]))
            if anchor is None:
                raise ValueError(
                    f"NOMINATIONS spine target {id_row['target_system']}:{id_row['target_identifier']} "
                    "not found in landed spine"
                )
            ok = idx.attach(
                "person",
                anchor,
                (id_row["source_system"], id_row["source_identifier"]),
                source=id_row["source_name"],
                method=id_row["method_version"],
                locator=id_row["locator"],
                valid_from=id_row["valid_from"],
                valid_through=id_row["valid_through"],
            )
            if not ok:
                raise ValueError(
                    f"NOMINATIONS identifier {id_row['source_system']}:{id_row['source_identifier']} "
                    f"failed to attach to {anchor}"
                )

        for j in (*nom.fjc_judgements, *nom.bio_judgements):
            left_anchor = idx.entity_of("person", j["left"])
            right_anchor = idx.entity_of("person", j["right"])
            if left_anchor is None or left_anchor != right_anchor:
                raise ValueError(f"NOMINATIONS spine judgement {j['left']} ~ {j['right']} did not land on one entity")
            target_aud = idx.specs[left_anchor]["row"]["audience"]
            self.landing.judgements.append({
                "kind": "person",
                "left": j["left"],
                "right": j["right"],
                "judgement": j["judgement"],
                "grade": j["grade"],
                "method": j["method"],
                "created_at": j["created_at"],
                "rationale": j["rationale"],
                "audience": target_aud,
                "actor": j["actor"],
            })
            self.landing.stats["judgements:landed"][j["method"]] += 1

        # Non-A3 judgements live on `non_a3_people_landing` (bulk); verify target landed and inherit audience.
        non_a3_noms = {row["source_identifier"]: row["target_identifier"] for row in nom.non_a3_identifiers}
        for j in nom.non_a3_judgements:
            left_sys, left_id = j["left"]
            right_sys, right_id = j["right"]
            if left_sys == "courtlistener_person" and right_sys == "senate_nomination":
                cl_id, nom_id = left_id, right_id
            elif right_sys == "courtlistener_person" and left_sys == "senate_nomination":
                cl_id, nom_id = right_id, left_id
            else:
                raise ValueError(f"Unexpected NOMINATIONS non-A3 judgement pair {j['left']} ~ {j['right']}")
            if cl_id not in existing_non_a3_ids or non_a3_noms.get(nom_id) != cl_id:
                raise ValueError(f"NOMINATIONS non-A3 judgement {j['left']} ~ {j['right']} target not landed")
            self.landing.judgements.append({
                "kind": "person",
                "left": j["left"],
                "right": j["right"],
                "judgement": j["judgement"],
                "grade": j["grade"],
                "method": j["method"],
                "created_at": j["created_at"],
                "rationale": j["rationale"],
                "audience": person_audience_by_key[("courtlistener_person", cl_id)],
                "actor": j["actor"],
            })
            self.landing.stats["judgements:landed"][j["method"]] += 1

        # Intra-nomination judgements live on `exec_people_landing` (bulk); verify both IDs share an anchor.
        exec_id_to_anchor = dict(zip(
            nom.exec_people_landing.identifiers["source_identifier"].to_pylist(),
            nom.exec_people_landing.identifiers["anchor_identifier"].to_pylist(),
            strict=True,
        ))
        exec_aud_by_anchor = dict(zip(
            nom.exec_people_landing.entities["anchor_identifier"].to_pylist(),
            nom.exec_people_landing.entities["audience"].to_pylist(),
            strict=True,
        ))
        for j in nom.intra_judgements:
            l_anc = exec_id_to_anchor.get(j["left"][1])
            r_anc = exec_id_to_anchor.get(j["right"][1])
            if l_anc is None or l_anc != r_anc:
                raise ValueError(f"NOMINATIONS intra judgement {j['left']} ~ {j['right']} did not land on one entity")
            self.landing.judgements.append({
                "kind": "person",
                "left": j["left"],
                "right": j["right"],
                "judgement": j["judgement"],
                "grade": j["grade"],
                "method": j["method"],
                "created_at": j["created_at"],
                "rationale": j["rationale"],
                "audience": exec_aud_by_anchor[l_anc],
                "actor": j["actor"],
            })
            self.landing.stats["judgements:landed"][j["method"]] += 1

        for qrow in nom.held_queue:
            qid = qrow["queue_id"]
            if qid in nom.held_decided:
                self.landing.decided[qid] = nom.held_decided[qid]
            if qid in self.queued:
                continue
            self.queued.add(qid)
            self.landing.queue.append(qrow)
            self.landing.stats[f"queue:{qrow['category']}"]["nominations"] += 1

        self.landing.stats["nominations"].update(nom.stats)


def _iso_date(text: str | None) -> date | None:
    """The UTC calendar date of a congress.gov history timestamp."""
    return date.fromisoformat(text[:10]) if text else None


def _event_date(text: str | None, year: str | None) -> date:
    """An IPEDS event date: CLOSEDAT as mm/dd/yyyy when whole, else January 1 of the directory year."""
    match = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", (text or "").strip())
    if match:
        month, day, yyyy = (int(g) for g in match.groups())
        try:
            return date(yyyy, month, day)
        except ValueError:
            pass
    return date(int(year), 1, 1)


def land(ledger: Ledger, pins: Pins) -> Landing:
    """Land every bundle `pins` names; deterministic for fixed pins and a fixed ledger (its issued anchors decide
    whether a doubted insider person stays)."""
    lander = _Lander(ledger.by_anchor.keys(), pins)
    lander.owner_negatives()
    lander.owner_notes()
    lander.people()
    lander.schools()
    lander.gleif()
    lander.committees()
    lander.courts()
    lander.sec_insiders()
    lander.freeze_assertions()
    lander.voteview_r2()
    lander.freeze_assertions()
    lander.courtlistener_scdb()
    lander.freeze_assertions()
    lander.nominations()
    lander.freeze_assertions()
    audience = {anchor: spec["row"]["audience"] for anchor, spec in lander.index.specs.items()}
    # A P5 pair with a side outside the spine (a branch OPEID, a department's ROR) is counted, not queued.
    p5_methods = {a.method for a in lander.assertions.values() if a.source.startswith("p5-")}
    lander.settle_judgements(lambda anchor: audience[anchor], quiet_methods=p5_methods,
                             aggregate_methods={m for m in p5_methods if "@scorecard-" in m})
    lander.superseded_rows_asserted()
    lander.landing.corroborations.sort(key=lambda row: (
        row["entity_kind"], row["left_source_system"], row["left_source_identifier"],
        row["right_source_system"], row["right_source_identifier"],
        row["method_version"], row["locator"] or "", row["capture"]))
    lander.landing.queue.sort(key=lambda row: row["queue_id"])
    lander.landing.claims.sort(key=lambda row: row["claim_id"])
    return lander.landing


@cache
def _repository_ledger() -> Ledger:
    """The repository ledger, verified once per process."""
    return load_ledger()


# G6/H3/H5: one slot, the landing of the latest verified ledger head under the pins in force; a new head or a
# re-pin replaces it, so a process that builds successive heads holds one landing, not one per generation. The
# slot's lock makes check-compute-insert atomic (one landing in flight).
_LANDING = OneSlot()


def landed(ledger: Ledger | None = None, pins: Pins | None = None) -> Landing:
    """The landing decided against `ledger` (default: the repository ledger), cached for the latest verified head.

    F2: a caller resolves IDs against the same ledger the landing's issuance decisions read, so pass the one
    ledger it verified; a landing never consults a second ledger of its own.
    """
    if ledger is None:
        ledger = _repository_ledger()
    snapshot = load_pins() if pins is None else pins  # I1: key and landing from one manifest read
    return _LANDING.get((str(ledger.path), ledger.head_sha256, snapshot.key), lambda: land(ledger, snapshot))
