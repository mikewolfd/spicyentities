"""Agencies from RefSpec Agency Registry View 1.9 (REF-089), vendored by digest pin.

The Federal Register roster retains its numeric IDs and slugs. Components
that appear only in Federal Hierarchy use their own anchors and cite the
parent Federal Register agency. View 1.7 remains pinned for historical ledger
recovery. The manifest and consumed members must agree with their pins.

Successions follow the view's events, never its derived current-successor walk:
a one-to-one event with no partial functions is a rename (one entity, the
predecessor's records end-dated on it), unless the owner ruled it an absorption
(ABSORBED_EVENTS); an event with several originals is a merge (each original
redirects to the result); one with several results is a split; a one-to-one
transfer of named functions retires the original as inactive. OPEN_SUCCESSIONS
are applied without retiring their originals: dated merged events only, the
originals stay active with open identifiers. RefSpec's dated agency-history
termination facts (`fixtures/agency-history-2026-12-05.json`, pinned the same
way) retire an agency with no successor as inactive.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any

from spicyentities.paths import FIXTURES_DIR
from spicyentities.rulings import DUAL_CODE_CATEGORY, DUAL_CODE_REASON, settled_pairs

if TYPE_CHECKING:
    from spicyentities.bundles import Pins

AGENCY_VIEW_DIR = FIXTURES_DIR / "agency-registry-view-1.9"
AGENCY_VIEW_PIN_PATH = FIXTURES_DIR / "agency-registry-view-1.9.pin.json"
AGENCY_HISTORY_PATH = FIXTURES_DIR / "agency-history-2026-12-05.json"
AGENCY_HISTORY_PIN_PATH = FIXTURES_DIR / "agency-history-2026-12-05.pin.json"
ORGANIZATIONS_MEMBER = "tables/agency-registry-organizations.parquet"
EVENTS_MEMBER = "tables/agency-registry-events.parquet"
BRIDGES_MEMBER = "tables/agency-registry-bridges.parquet"
FISCAL_CODES_MEMBER = "tables/agency-registry-fiscal-codes.parquet"
LCNAF_MEMBER = "tables/agency-registry-lcnaf-links.parquet"
CURRENT_SUCCESSORS_MEMBER = "tables/agency-registry-current-successors.parquet"
COMPONENTS_MEMBER = "tables/agency-registry-components.parquet"
MEMBERS = (ORGANIZATIONS_MEMBER, EVENTS_MEMBER, BRIDGES_MEMBER, FISCAL_CODES_MEMBER, LCNAF_MEMBER,
           CURRENT_SUCCESSORS_MEMBER)
FR_AGENCY_IRI_PREFIX = "urn:ref:federal-register-agency:"
# Bridge object namespaces -> the identifier system the value lands under.
BRIDGE_SYSTEMS = {
    "urn:ref:federal-hierarchy-org:": "federal_hierarchy_org",
    "urn:ref:ecfr-agency:": "ecfr_agency",
    "urn:ref:opm-ehri-agency-subelement:": "opm_subelement",
    "urn:ref:regulations-gov-agency:": "regulations_gov_agency",
}
FPDS_URN_PREFIX = "urn:ref:fpds-agency-code:"
# REF-083's closed fiscal namespace list as Views 1.6 and 1.7 carry it.
FISCAL_NAMESPACES = ("cgac", "frec", "fpds-agency-code")
# Merges applied without retiring their originals (owner decision D, 2026-12-05: walk the events). SO 3451 merges
# BOEM (575) and BSEE (576) into MMA (627) on 2026-07-10, but the Federal Register still issues both: each keeps
# active status and open identifiers and takes a dated merged event, so answers/entity-resolution's
# current_successor_entity_ids answers MMA for them. When the roster retires 575 or 576, a later view end-dates them
# and the event retires them normally. guard:open-succession-listed refuses any other merged event on a current entity.
OPEN_SUCCESSIONS: dict[str, str] = {
    "event:fr575+fr576": "SO 3451 sec. 5 transition: the Federal Register still issues 575/576 (owner D, 2026-12-05)",
}
# One-to-one events the sealed view carries with no functions_taken, which the owner ruled absorptions into a body
# that already existed, not renames (G2-Q1, OWNER-BATCH 2026-12-05): NBS -> USGS (61 FR 57890), ACTION -> CNCS
# (Proclamation 6662), FHFB -> FHFA (FHFA existed from 2008-07-30, FR Doc 2018-16972). Each original keeps its own
# entity and ends inactive, as a transfer; RefSpec's sealed decisions are not reopened.
ABSORBED_EVENTS = frozenset({"event:fr306", "event:fr557", "event:fr175"})
# Each judgement must keep its original citation (guard:judgement-history-preserved).
# REF-089 adds a dated batch to the same Parquet file. Pin each batch's complete
# rows independently of file layout, including the date used to separate them.
JUDGEMENT_METHOD = "agency-registry-view@1.6"
JUDGEMENT_VIEW_ID = "urn:ref:agency-registry-view:f0e62157e6380f2f46e1635a62c4f90bc87a7ca43a2de3b8eedae68f64ffb09b"
REF089_METHOD = "agency-registry-view@1.9"
REF089_VIEW_ID = "urn:ref:agency-registry-view:818fe1b85ae8cc1d2e73245f0847b23bbd0f78091556358ff0a80f256896e2e9"
REF089_DECIDED_ON = "2026-12-20"
REF089_DIGEST = "10581934286f9d99716fcacac08b9b9d3708a24ed28b68c3af55eed4b5889cc1"
JUDGED_ROWS = {
    BRIDGES_MEMBER: "c77450499a237e62b7498b431d256a31409159486615e1c73c83f0937f87c099",
    LCNAF_MEMBER: "8d918179b3284a60ae20f0695bb5afc599478d0500b6aa732830b732edef8b00",
    # sha256 of the sorted "fr_id|slug" lines of the organizations member.
    ORGANIZATIONS_MEMBER: "713e133d4eb86a7aa03c55f100165118e8ca88cdd193d6b6e223a2242db66910",
}


@dataclass(frozen=True, slots=True)
class AgencyView:
    """The pinned members of the view, as bytes and rows."""

    view_id: str
    method: str
    manifest_sha256: str
    members: dict[str, tuple[bytes, tuple[dict[str, Any], ...]]]

    @property
    def organizations_bytes(self) -> bytes:
        return self.members[ORGANIZATIONS_MEMBER][0]

    @property
    def organizations_sha256(self) -> str:
        return sha256(self.organizations_bytes).hexdigest()

    @property
    def rows(self) -> tuple[dict[str, Any], ...]:
        return self.members[ORGANIZATIONS_MEMBER][1]

    @property
    def events_bytes(self) -> bytes:
        return self.members[EVENTS_MEMBER][0]

    @property
    def events(self) -> tuple[dict[str, Any], ...]:
        return self.members[EVENTS_MEMBER][1]

    def sha(self, member: str) -> str:
        return sha256(self.members[member][0]).hexdigest()


def _verified(path: Path, record: dict[str, Any]) -> bytes:
    body = path.read_bytes()
    digest = f"sha256:{sha256(body).hexdigest()}"
    if digest != record["sha256"] or len(body) != record["byteLength"]:
        raise ValueError(f"{path.name} differs from its pinned sha256 or byte length")
    return body


def load_agency_view(view_dir: Path = AGENCY_VIEW_DIR, pin_path: Path = AGENCY_VIEW_PIN_PATH) -> AgencyView:
    """Read the pinned members, refusing bytes that differ from the pin or manifest."""
    import pyarrow.parquet as pq

    pin = json.loads(pin_path.read_bytes())
    manifest_bytes = _verified(view_dir / pin["manifest"]["path"], pin["manifest"])
    manifest = json.loads(manifest_bytes)
    if manifest.get("viewId") != pin["viewId"] or manifest.get("schemaVersion") != pin["schemaVersion"]:
        raise ValueError("Agency registry view manifest names a different view")
    members = {}
    if pin["schemaVersion"] not in {"1.7", "1.8", "1.9"}:
        raise ValueError("Unsupported agency registry view")
    for path in ((*MEMBERS, COMPONENTS_MEMBER) if pin["schemaVersion"] != "1.7" else MEMBERS):
        pinned, = (member for member in pin["members"] if member["path"] == path)
        listed, = (member for member in manifest["members"] if member["path"] == path)
        if any(listed[key] != pinned[key] for key in ("sha256", "byteLength", "rowCount")):
            raise ValueError(f"Agency registry view manifest disagrees with the pin for {path}")
        body = _verified(view_dir / path, pinned)
        table = pq.read_table(BytesIO(body))
        if table.num_rows != pinned["rowCount"]:
            raise ValueError(f"Agency registry {path} row count differs from the pin")
        members[path] = (body, tuple(table.to_pylist()))
    return AgencyView(view_id=pin["viewId"], method=f"agency-registry-view@{pin['schemaVersion']}",
                      manifest_sha256=f"sha256:{sha256(manifest_bytes).hexdigest()}",
                      members=members)


def load_agency_history(path: Path = AGENCY_HISTORY_PATH, pin_path: Path = AGENCY_HISTORY_PIN_PATH
                        ) -> tuple[dict[str, Any], ...]:
    """RefSpec's dated agency-history facts (REF-084), refusing bytes that differ from the pin.

    Read from the vendored copy, never through the installed package: an editable install is not a pinned original."""
    pin = json.loads(pin_path.read_bytes())
    return tuple(json.loads(_verified(path, pin))["facts"])


def history_bytes(path: Path = AGENCY_HISTORY_PATH, pin_path: Path = AGENCY_HISTORY_PIN_PATH) -> bytes:
    return _verified(path, json.loads(pin_path.read_bytes()))


def _bridge_digest(rows: list[dict[str, Any]]) -> str:
    ordered = sorted(rows, key=lambda r: r["candidate_id"])
    return sha256(json.dumps(ordered, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _ref089_bridges(view: AgencyView) -> set[str]:
    original, added = [], []
    for row in view.members[BRIDGES_MEMBER][1]:
        batch = added if row["decision"]["decided_on"] == REF089_DECIDED_ON else original
        batch.append(row)
    if _bridge_digest(original) != JUDGED_ROWS[BRIDGES_MEMBER]:
        raise ValueError("Agency registry view changes judged rows from View 1.6")
    if view.method == REF089_METHOD:
        if view.view_id != REF089_VIEW_ID or _bridge_digest(added) != REF089_DIGEST:
            raise ValueError("Agency registry view changes judged rows from View 1.9")
    elif added:
        raise ValueError("Agency registry view predates the REF-089 decisions")
    return {row["candidate_id"] for row in added}


def _slugs_digest(view: AgencyView) -> str:
    return sha256("".join(f"{row['fr_id']}|{row['slug']}\n" for row in sorted(view.rows, key=lambda r: r["fr_id"]))
                  .encode("utf-8")).hexdigest()


def _fr_id(iri: str) -> int:
    if not iri.startswith(FR_AGENCY_IRI_PREFIX):
        raise ValueError(f"Not a Federal Register agency IRI: {iri!r}")
    return int(iri.removeprefix(FR_AGENCY_IRI_PREFIX))


def _classify(view: AgencyView) -> dict[str, dict[str, Any]]:
    """One record per REF-072 event: its originals, results, kind and date."""
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in view.events:
        grouped[row["event_id"]].append(row)
    events = {}
    for event_id, rows in grouped.items():
        originals = sorted({_fr_id(o) for row in rows for o in row["originals"]})
        results = sorted({_fr_id(row["result"]) for row in rows})
        partial = any(row["functions_taken"] is not None for row in rows)
        dates = {row["effective_date"] for row in rows}
        if len(dates) != 1:
            raise ValueError(f"Succession {event_id} carries several effective dates {sorted(dates)}")
        if event_id in ABSORBED_EVENTS and (len(originals), len(results)) != (1, 1):
            raise ValueError(f"Absorbed succession {event_id} is not one-to-one")
        if len(originals) > 1:
            kind = "merged" if len(results) == 1 else "unsupported"
        elif len(results) > 1:
            kind = "split"
        else:
            kind = "transfer" if partial or event_id in ABSORBED_EVENTS else "rename"
        if event_id in OPEN_SUCCESSIONS:
            if kind != "merged":
                raise ValueError(f"Open succession {event_id} is a {kind}, not a merge")
            kind = "succeeded-open"
        if kind == "unsupported":
            raise ValueError(f"Succession {event_id} has several originals and several results")
        events[event_id] = {"event_id": event_id, "kind": kind, "originals": originals, "results": results,
                            "date": dates.pop(), "evidence": f"{view.view_id}#{event_id}"}
    return events


def _extras(view: AgencyView) -> dict[int, dict[str, list[tuple[str, str, str]]]]:
    """Per FR agency: (system, value, locator) bridged identifiers, FPDS codes and LCNAF ids."""
    out: dict[int, dict[str, list[tuple[str, str, str]]]] = defaultdict(lambda: defaultdict(list))
    fh_of: dict[str, int] = {}
    for row in view.members[BRIDGES_MEMBER][1]:
        prefix = next((p for p in BRIDGE_SYSTEMS if row["object"].startswith(p)), None)
        if prefix is None:
            raise ValueError(f"Bridge {row['candidate_id']} names an unregistered roster {row['object']!r}")
        fr = _fr_id(row["subject"])
        system = BRIDGE_SYSTEMS[prefix]
        out[fr][system].append((row["object"].removeprefix(prefix), row["candidate_id"], row["basis"]))
        if system == "federal_hierarchy_org":
            fh_of[row["object"]] = fr
    for row in view.members[FISCAL_CODES_MEMBER][1]:
        # Only FPDS codes are identifiers; CGAC and FREC are attributes, never merge keys (REF-083).
        if row["kind"] == "identifier" and row["holder"] in fh_of:
            if not row["value"].startswith(FPDS_URN_PREFIX):
                raise ValueError(f"Fiscal identifier {row['value']!r} is not an FPDS agency code")
            out[fh_of[row["holder"]]]["fpds_agency"].append(
                (row["value"].removeprefix(FPDS_URN_PREFIX), row["row_locator"], row["attach_rule"]))
    for row in view.members[LCNAF_MEMBER][1]:
        out[_fr_id(row["fr_resource"])]["lcnaf"].append((row["lcnaf_id"], row["link_id"], row["basis"]))
    return out


def fh_bridged_agencies(view: AgencyView) -> dict[str, int]:
    """Federal Hierarchy record IRI -> the FR agency the view bridges it to."""
    return {row["object"]: _fr_id(row["subject"]) for row in view.members[BRIDGES_MEMBER][1]
            if row["object"].startswith("urn:ref:federal-hierarchy-org:")}


def seed_agencies(view: AgencyView, fr_ids: tuple[int, ...] | None = None,
                  history: tuple[dict[str, Any], ...] | None = None) -> list[dict[str, Any]]:
    """Return the agencies (all of the view's by default) with parent, codes and dated successions resolved.

    `successor_id` is set only for a rename (the successor's entity carries the
    predecessor); `fate` names a merge, split, transfer or termination the agency
    ended in; `open_succession` an OPEN_SUCCESSIONS merge it takes part in while
    staying current. `history` defaults to the pinned agency-history facts; only
    `termination` facts apply, each to an agency no succession event names as an
    original. Selections must be closed under parents and successions.
    """
    by_id = {row["fr_id"]: row for row in view.rows}
    selected_ids = tuple(sorted(by_id)) if fr_ids is None else tuple(sorted(fr_ids))
    missing = sorted(set(selected_ids) - by_id.keys())
    if missing:
        raise ValueError(f"Agency registry view lacks Federal Register agencies {missing}")
    chosen = set(selected_ids)
    ended: dict[int, dict[str, Any]] = {}
    open_: dict[int, dict[str, Any]] = {}
    for event in _classify(view).values():
        for original in event["originals"]:
            if original not in chosen:
                continue
            if original in ended or original in open_:
                raise ValueError(f"Agency {original} ends in two successions")
            (open_ if event["kind"] == "succeeded-open" else ended)[original] = event
            outside = sorted(set(event["results"]) - chosen)
            if outside:
                raise ValueError(f"Agency {original} names successor {outside[0]} outside the seed selection")
    for fact in load_agency_history() if history is None else history:
        # Owner C1/C2 (G2-Q3): a termination with no successor retires the agency as inactive, dated by its record.
        if fact["kind"] != "termination" or fact["agency"] not in chosen:
            continue
        if fact["recipient"] is not None:
            raise ValueError(f"Termination of agency {fact['agency']} names a recipient")
        if fact["agency"] in ended or fact["agency"] in open_:
            raise ValueError(f"Agency {fact['agency']} has a termination fact and a succession event")
        ended[fact["agency"]] = {"event_id": None, "kind": "terminated", "originals": [fact["agency"]], "results": [],
                                 "date": fact["effective"],
                                 "evidence": f"{fact['source']['url']}#{fact['source']['sha256']}"}
    components: dict[int, list[dict[str, Any]]] = defaultdict(list)
    if COMPONENTS_MEMBER in view.members:
        occupied = set(fh_bridged_agencies(view))
        codes = {code for row in by_id.values() for code in row["regulations_gov_codes"]}
        prefix = "urn:ref:federal-hierarchy-org:"
        for component in view.members[COMPONENTS_MEMBER][1]:
            parent_id = _fr_id(component["parent"])
            iri = component["resource_iri"]
            code = component["regulations_gov_code"]
            if not iri.startswith(prefix) or iri in occupied or code in codes or parent_id not in by_id:
                raise ValueError(f"Conflicting component or missing parent for {iri}")
            occupied.add(iri)
            codes.add(code)
            if parent_id in chosen:
                components[parent_id].append({**component, "fh_id": iri.removeprefix(prefix)})
    extras = _extras(view)
    selected: list[dict[str, Any]] = []
    for fr_id in selected_ids:
        row = by_id[fr_id]
        parent = row["parent"]
        if parent is not None and not parent.startswith(FR_AGENCY_IRI_PREFIX):
            raise ValueError(f"Agency {fr_id} has a non-Federal Register parent {parent!r}")
        parent_id = _fr_id(parent) if parent is not None else None
        if parent_id is not None and parent_id not in chosen:
            raise ValueError(f"Agency {fr_id} names parent {parent_id} outside the seed selection")
        event = ended.get(fr_id)
        rename = event is not None and event["kind"] == "rename"
        codes = sorted(row["regulations_gov_codes"])
        selected.append({
            "id": fr_id,
            "name": row["name"],
            "short_name": row["short_name"],
            "components": components.get(fr_id, []),
            "parent_id": parent_id,
            "slug": row["slug"],
            # The single-code column (federal-agencies.agency_code) for an agency with one code; every code is an
            # identifier (regulations_gov_agency is multiple, E3 section 14).
            "regulations_gov_code": codes[0] if len(codes) == 1 else None,
            "regulations_gov_codes": codes,
            "successor_id": event["results"][0] if rename else None,
            # Cite the event inside the sealed view that carries it.
            "succession_event_id": event["evidence"] if rename else None,
            "succession_date": event["date"] if rename else None,
            "fate": None if event is None or rename else event,
            "open_succession": open_.get(fr_id),
            "extras": {system: sorted(values) for system, values in extras.get(fr_id, {}).items()},
        })
    return selected


GOV_ACTOR = "reconciler:ss-fype"
LCNAF_BATCH_BUNDLE = "gb-agency-lcnaf-batch1"


def _sha16(*parts: object) -> str:
    return sha256("|".join("" if p is None else str(p) for p in parts).encode("utf-8")).hexdigest()[:16]


def _queue_row(category: str, reason: str, left: tuple[str, str], right: tuple[str, str] | None, proposed: str,
               grade: str | None, method: str, locator: str | None, detail: str | None, source_sha256: str
               ) -> dict[str, Any]:
    if right is not None:
        left, right = sorted((left, right))
    return {
        "queue_id": f"rq-{_sha16(category, 'organization', *left, *(right or (None, None)), method, locator)}",
        "category": category, "reason": reason, "entity_kind": "organization",
        "left_source_system": left[0], "left_source_identifier": left[1],
        "right_source_system": right[0] if right else None, "right_source_identifier": right[1] if right else None,
        "proposed": proposed, "evidence_grade": grade, "method_version": method, "locator": locator,
        "detail": detail, "source_sha256": source_sha256,
    }


def agency_records(view: AgencyView, agencies: list[dict[str, Any]], pins: Pins
                   ) -> dict[str, list[dict[str, Any]]]:
    """The view's agency claims, judgements, queue rows and fiscal-code attribute rows.

    Claims: every bridged, FPDS and LCNAF identifier on the FR record it attaches to (its L1 record).
    Judgements: each owner-decided bridge (E4) and mechanical LCNAF link (E3) as a positive between the
    agency slug and the value, both landed on the agency's entity, cited as recorded (JUDGEMENT_METHOD). Queue:
    agencies the roster gives two regulations.gov codes, and LCNAF batch-1 rows that wait for individual decisions.
    """
    from datetime import UTC, datetime

    by_fr = {row["id"]: row for row in agencies}
    slug = {row["id"]: row["slug"] for row in agencies}
    members = {"federal_hierarchy_org": BRIDGES_MEMBER, "ecfr_agency": BRIDGES_MEMBER,
               "opm_subelement": BRIDGES_MEMBER, "regulations_gov_agency": BRIDGES_MEMBER,
               "fpds_agency": FISCAL_CODES_MEMBER, "lcnaf": LCNAF_MEMBER}
    additions = _ref089_bridges(view)
    judged = {LCNAF_MEMBER: view.sha(LCNAF_MEMBER), ORGANIZATIONS_MEMBER: _slugs_digest(view)}
    if changed := sorted(member for member, digest in judged.items() if JUDGED_ROWS[member] != digest):
        raise ValueError(f"Agency registry view changes judged rows ({', '.join(changed)}); date their judgements "
                         f"to the new view before landing it")
    claims, judgements, queue, fiscal = [], [], [], []
    ruled: dict[str, str] = {}  # E3: queue_id -> the ruling applied
    seen: dict[tuple[str, str], int] = {}
    org_sha = view.sha(ORGANIZATIONS_MEMBER)
    for row in agencies:
        # R1: the numeric FR id the view keys every agency by, on the record that carries it (E1: one
        # publisher record states both the id and the slug).
        claims.append({
            "claim_id": f"clm-{_sha16(ORGANIZATIONS_MEMBER, row['id'], 'federal_register_agency', row['slug'])}",
            "source_system": "federal_register_agency", "source_identifier": str(row["id"]),
            "raw_value": f"{FR_AGENCY_IRI_PREFIX}{row['id']}", "entity_kind": "organization",
            "holder_system": "federal_agencies", "holder_identifier": row["slug"], "claim_source": view.method,
            "upstream_status": None, "valid_from": None, "valid_through": None,
            "locator": f"{view.view_id}#{FR_AGENCY_IRI_PREFIX}{row['id']}", "source_sha256": org_sha,
        })
        judgements.append({
            "kind": "organization", "left": ("federal_agencies", row["slug"]),
            "right": ("federal_register_agency", str(row["id"])), "judgement": "positive", "grade": "E1",
            "method": JUDGEMENT_METHOD, "created_at": datetime(2026, 12, 5, tzinfo=UTC), "actor": GOV_ACTOR,
            "audience": "publishable",
            "rationale": f"The Federal Register agency roster record {FR_AGENCY_IRI_PREFIX}{row['id']} states the "
                         f"slug {row['slug']} ({JUDGEMENT_VIEW_ID}).",
        })
        for system, values in row["extras"].items():
            for value, locator, basis in values:
                if system == "regulations_gov_agency":
                    continue  # the organizations member already carries the code (federal-agencies.agency_code)
                if seen.setdefault((system, value), row["id"]) != row["id"]:
                    raise ValueError(f"{system} {value} is bridged to FR {seen[(system, value)]} and {row['id']}")
                raw = f"{FPDS_URN_PREFIX}{value}" if system == "fpds_agency" else value
                claims.append({
                    "claim_id": f"clm-{_sha16(members[system], locator, system, raw, 'federal_agencies', row['slug'])}",
                    "source_system": system, "source_identifier": value, "raw_value": raw,
                    "entity_kind": "organization", "holder_system": "federal_agencies",
                    "holder_identifier": row["slug"], "claim_source": view.method,
                    "upstream_status": None, "valid_from": None, "valid_through": None,
                    "locator": f"{view.view_id}#{locator}", "source_sha256": view.sha(members[system]),
                })
    decided = lambda d: datetime.fromisoformat(d["decided_on"]).replace(tzinfo=UTC)  # noqa: E731
    for row in view.members[BRIDGES_MEMBER][1]:
        fr = _fr_id(row["subject"])
        prefix = next(p for p in BRIDGE_SYSTEMS if row["object"].startswith(p))
        system, value = BRIDGE_SYSTEMS[prefix], row["object"].removeprefix(prefix)
        if fr not in by_fr or (system == "regulations_gov_agency" and value not in by_fr[fr]["regulations_gov_codes"]):
            continue
        method, citation = ((REF089_METHOD, REF089_VIEW_ID) if row["candidate_id"] in additions
                            else (JUDGEMENT_METHOD, JUDGEMENT_VIEW_ID))
        judgements.append({
            "kind": "organization", "left": ("federal_agencies", slug[fr]), "right": (system, value),
            "judgement": "positive", "grade": row["evidence_tier"], "method": method,
            "created_at": decided(row["decision"]), "actor": GOV_ACTOR, "audience": "publishable",
            "rationale": f"{row['reasoning']} ({row['basis']}; {citation}#{row['candidate_id']})",
        })
    for row in view.members[LCNAF_MEMBER][1]:
        fr = _fr_id(row["fr_resource"])
        if fr not in by_fr:
            continue
        judgements.append({
            "kind": "organization", "left": ("federal_agencies", slug[fr]), "right": ("lcnaf", row["lcnaf_id"]),
            "judgement": "positive", "grade": row["evidence_tier"], "method": JUDGEMENT_METHOD,
            "created_at": decided(row["decision"]), "actor": GOV_ACTOR, "audience": "publishable",
            "rationale": f"LCNAF {row['lcnaf_id']} names {row['fr_publisher_name']} (Wikidata {row['wikidata_item']}; "
                         f"{row['basis']}, {row['parent_agreement']}); mechanical basis approved as a category "
                         f"({JUDGEMENT_VIEW_ID}#{row['link_id']}).",
        })
    for agency in agencies:
        for component in agency["components"]:
            holder = component["fh_id"]
            for system, value in (("federal_hierarchy_org", holder),
                                  ("regulations_gov_agency", component["regulations_gov_code"])):
                primary = system == "federal_hierarchy_org"
                claims.append({
                    "claim_id": f"clm-{_sha16(COMPONENTS_MEMBER, holder, system, value)}",
                    "source_system": system, "source_identifier": value,
                    "raw_value": component["resource_iri"] if primary else value,
                    "entity_kind": "organization", "holder_system": None if primary else "federal_hierarchy_org",
                    "holder_identifier": None if primary else holder, "claim_source": view.method,
                    "upstream_status": None, "valid_from": None, "valid_through": None,
                    "locator": f"{view.view_id}#{component['resource_iri']}", "source_sha256": view.sha(COMPONENTS_MEMBER),
                })
    settled = settled_pairs(DUAL_CODE_CATEGORY)
    for row in agencies:
        if len(row["regulations_gov_codes"]) > 1:
            for code in row["regulations_gov_codes"]:
                # E3 section 14: regulations_gov_agency is multiple (guards.MULTIPLICITY_OVERRIDES); both codes land.
                # A pair already settled keeps its record (rulings.SETTLED_RECORDS): re-emitting it here would re-key
                # it under this view's citation (ss-7jtp). Only a dual code a later view adds gets a new row.
                if (("federal_agencies", row["slug"]), ("regulations_gov_agency", code)) not in settled:
                    queue.append(_queue_row(
                        DUAL_CODE_CATEGORY, DUAL_CODE_REASON, ("federal_agencies", row["slug"]),
                        ("regulations_gov_agency", code), "identifier", None, view.method,
                        f"{view.view_id}#fr{row['id']}", f"codes {row['regulations_gov_codes']}",
                        view.sha(ORGANIZATIONS_MEMBER)))
                    ruled[queue[-1]["queue_id"]] = "e3-s14-dual-code-landed"
                claims.append({  # the code's L1 record: the view's organizations member states both codes
                    "claim_id": f"clm-{_sha16(ORGANIZATIONS_MEMBER, row['id'], 'regulations_gov_agency', code)}",
                    "source_system": "regulations_gov_agency", "source_identifier": code, "raw_value": code,
                    "entity_kind": "organization", "holder_system": "federal_agencies", "holder_identifier": row["slug"],
                    "claim_source": view.method, "upstream_status": None, "valid_from": None, "valid_through": None,
                    "locator": f"{view.view_id}#fr{row['id']}", "source_sha256": view.sha(ORGANIZATIONS_MEMBER),
                })
    # LCNAF batch 1 (GOV-B): the view seals exactly the mechanical rows; the judged rest waits for G2 (I1: caller's pins).
    if LCNAF_BATCH_BUNDLE in pins:
        batch = pins.rows(LCNAF_BATCH_BUNDLE)
        sealed = {(_fr_id(r["fr_resource"]), r["lcnaf_id"]) for r in view.members[LCNAF_MEMBER][1]}
        mechanical = {(r["fr_agency_id"], i) for r in batch if r["mechanical"] for i in r["lcnaf_ids"]}
        if mechanical != sealed:
            raise ValueError(f"LCNAF batch 1's mechanical rows differ from the view's {len(sealed)} sealed links")
        for r in batch:
            if r["mechanical"] or r["fr_agency_id"] not in slug:
                continue
            for lcnaf_id in r["lcnaf_ids"]:
                queue.append(_queue_row(
                    "agency-lcnaf-judged", "LCNAF agency batch 1 row outside the approved mechanical basis; "
                    "waits for an individual decision (G2)", ("federal_agencies", slug[r["fr_agency_id"]]),
                    ("lcnaf", lcnaf_id), "positive", "E3", "wikidata-p244@2026-12-04",
                    f"agency_lcnaf_batch1_top100.parquet fr_agency_id={r['fr_agency_id']}",
                    f"{r['basis']}; parent {r['parent_agreement']}; Wikidata {r['wikidata_item']}",
                    pins[LCNAF_BATCH_BUNDLE].sha256))
    fh = fh_bridged_agencies(view)
    for row in view.members[FISCAL_CODES_MEMBER][1]:
        # Every fiscal code is a namespaced URN from REF-083's closed list; a bare code would join EPA to Treasury.
        if row["namespace"] not in FISCAL_NAMESPACES or not row["value"].startswith(f"urn:ref:{row['namespace']}:"):
            raise ValueError(f"Fiscal code {row['value']!r} is not a namespaced {row['namespace']} URN")
        fiscal.append({
            "holder": row["holder"], "holder_publisher_name": row["holder_publisher_name"],
            "namespace": row["namespace"], "kind": row["kind"], "value": row["value"],
            "agency_id": slug.get(fh[row["holder"]]) if row["holder"] in fh else None,
            "source_release": row["source_release"], "row_locator": row["row_locator"],
            "attach_rule": row["attach_rule"], "source_sha256": view.sha(FISCAL_CODES_MEMBER),
        })
    return {"claims": claims, "judgements": judgements, "queue": queue, "fiscal": fiscal, "decided": ruled}
