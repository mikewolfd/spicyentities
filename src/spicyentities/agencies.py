"""Federal agencies from RefSpec's Agency Registry View 1.6 (REF-083), vendored by digest pin.

The vendored copy holds the view manifest and the five members the seed reads:
the organizations (all 473 Federal Register agencies, with their reviewed
regulations.gov codes), the REF-072 succession events, the owner-decided
bridges to other agency rosters (Federal Hierarchy, eCFR, OPM EHRI,
regulations.gov), the USAspending fiscal codes attached to Federal Hierarchy
records, and the agency LCNAF links. `fixtures/agency-registry-view-1.6.pin.json`
records each file's sha256, byte length and row count; loading refuses any
bytes that differ from the pin or from the manifest's own member record. The
manifest's sha256 equals RefSpec's `VIEW_MANIFEST_SHA256`, so the copy is the
REF-083 view, rebuilt from RefSpec's pinned rosters rather than copied from
another consumer.

Successions follow the view's events, never its derived current-successor walk:
a one-to-one event with no partial functions is a rename (one entity, the
predecessor's records end-dated on it); an event with several originals is a
merge (each original redirects to the result); one with several results is a
split; a one-to-one transfer of named functions retires the original as
inactive. HELD_EVENTS are not applied: their originals stay open and the event
goes to the review queue.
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

if TYPE_CHECKING:
    from spicyentities.bundles import Pins

AGENCY_VIEW_DIR = FIXTURES_DIR / "agency-registry-view-1.6"
AGENCY_VIEW_PIN_PATH = FIXTURES_DIR / "agency-registry-view-1.6.pin.json"
ORGANIZATIONS_MEMBER = "tables/agency-registry-organizations.parquet"
EVENTS_MEMBER = "tables/agency-registry-events.parquet"
BRIDGES_MEMBER = "tables/agency-registry-bridges.parquet"
FISCAL_CODES_MEMBER = "tables/agency-registry-fiscal-codes.parquet"
LCNAF_MEMBER = "tables/agency-registry-lcnaf-links.parquet"
MEMBERS = (ORGANIZATIONS_MEMBER, EVENTS_MEMBER, BRIDGES_MEMBER, FISCAL_CODES_MEMBER, LCNAF_MEMBER)
FR_AGENCY_IRI_PREFIX = "urn:ref:federal-register-agency:"
# Bridge object namespaces -> the identifier system the value lands under.
BRIDGE_SYSTEMS = {
    "urn:ref:federal-hierarchy-org:": "federal_hierarchy_org",
    "urn:ref:ecfr-agency:": "ecfr_agency",
    "urn:ref:opm-ehri-agency-subelement:": "opm_subelement",
    "urn:ref:regulations-gov-agency:": "regulations_gov_agency",
}
FPDS_URN_PREFIX = "urn:ref:fpds-agency-code:"
# REF-083's closed fiscal namespace list as View 1.6 carries it.
FISCAL_NAMESPACES = ("cgac", "frec", "fpds-agency-code")
# Events the view seals but the owner has not ruled how to apply. SO 3451 merges BOEM (575) and BSEE (576)
# into MMA (627) on 2026-07-10, but leaves both open through its transition; the rule for the
# 575/576 -> 627 successor walk is pending (G2, REF-083), so neither is end-dated or redirected.
HELD_EVENTS: dict[str, str] = {
    "event:fr575+fr576": "SO 3451 leaves BOEM and BSEE open through its transition; the owner's rule for the "
                         "575/576 -> 627 successor walk is pending (G2), so the merger is not applied",
}


@dataclass(frozen=True, slots=True)
class AgencyView:
    """The pinned members of the view, as bytes and rows."""

    view_id: str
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
    for path in MEMBERS:
        pinned, = (member for member in pin["members"] if member["path"] == path)
        listed, = (member for member in manifest["members"] if member["path"] == path)
        if any(listed[key] != pinned[key] for key in ("sha256", "byteLength", "rowCount")):
            raise ValueError(f"Agency registry view manifest disagrees with the pin for {path}")
        body = _verified(view_dir / path, pinned)
        table = pq.read_table(BytesIO(body))
        if table.num_rows != pinned["rowCount"]:
            raise ValueError(f"Agency registry {path} row count differs from the pin")
        members[path] = (body, tuple(table.to_pylist()))
    return AgencyView(view_id=pin["viewId"], manifest_sha256=f"sha256:{sha256(manifest_bytes).hexdigest()}",
                      members=members)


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
        if event_id in HELD_EVENTS:
            kind = "held"
        elif len(originals) > 1:
            kind = "merged" if len(results) == 1 else "unsupported"
        elif len(results) > 1:
            kind = "split"
        else:
            kind = "transfer" if partial else "rename"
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


def seed_agencies(view: AgencyView, fr_ids: tuple[int, ...] | None = None) -> list[dict[str, Any]]:
    """Return the agencies (all of the view's by default) with parent, codes and dated successions resolved.

    `successor_id` is set only for a rename (the successor's entity carries the
    predecessor); `fate` names a merge, split or transfer the agency ended in.
    Selections must be closed under parents and successions.
    """
    by_id = {row["fr_id"]: row for row in view.rows}
    selected_ids = tuple(sorted(by_id)) if fr_ids is None else tuple(sorted(fr_ids))
    missing = sorted(set(selected_ids) - by_id.keys())
    if missing:
        raise ValueError(f"Agency registry view lacks Federal Register agencies {missing}")
    chosen = set(selected_ids)
    ended: dict[int, dict[str, Any]] = {}
    held: dict[int, dict[str, Any]] = {}
    for event in _classify(view).values():
        for original in event["originals"]:
            if original not in chosen:
                continue
            if original in ended:
                raise ValueError(f"Agency {original} ends in two successions")
            (held if event["kind"] == "held" else ended)[original] = event
            outside = sorted(set(event["results"]) - chosen)
            if outside and event["kind"] != "held":
                raise ValueError(f"Agency {original} names successor {outside[0]} outside the seed selection")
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
            "held_event": held.get(fr_id),
            "extras": {system: sorted(values) for system, values in extras.get(fr_id, {}).items()},
        })
    return selected


VIEW_METHOD = "agency-registry-view@1.6"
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


def agency_records(view: AgencyView, agencies: list[dict[str, Any]], pins: Pins | None = None
                   ) -> dict[str, list[dict[str, Any]]]:
    """The view's agency claims, judgements, held items and fiscal-code attribute rows.

    Claims: every bridged, FPDS and LCNAF identifier on the FR record it attaches to (its L1 record).
    Judgements: each owner-decided bridge (E4) and mechanical LCNAF link (E3) as a positive between the
    agency slug and the value, both landed on the agency's entity. Queue: held successions, agencies the
    roster gives two regulations.gov codes, and LCNAF batch-1 rows that wait for individual decisions.
    """
    from datetime import UTC, datetime

    from spicyentities.bundles import load_pins

    by_fr = {row["id"]: row for row in agencies}
    slug = {row["id"]: row["slug"] for row in agencies}
    members = {"federal_hierarchy_org": BRIDGES_MEMBER, "ecfr_agency": BRIDGES_MEMBER,
               "opm_subelement": BRIDGES_MEMBER, "regulations_gov_agency": BRIDGES_MEMBER,
               "fpds_agency": FISCAL_CODES_MEMBER, "lcnaf": LCNAF_MEMBER}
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
            "holder_system": "federal_agencies", "holder_identifier": row["slug"], "claim_source": VIEW_METHOD,
            "upstream_status": None, "valid_from": None, "valid_through": None,
            "locator": f"{view.view_id}#{FR_AGENCY_IRI_PREFIX}{row['id']}", "source_sha256": org_sha,
        })
        judgements.append({
            "kind": "organization", "left": ("federal_agencies", row["slug"]),
            "right": ("federal_register_agency", str(row["id"])), "judgement": "positive", "grade": "E1",
            "method": VIEW_METHOD, "created_at": datetime(2026, 12, 5, tzinfo=UTC), "actor": GOV_ACTOR,
            "audience": "publishable",
            "rationale": f"The Federal Register agency roster record {FR_AGENCY_IRI_PREFIX}{row['id']} states the "
                         f"slug {row['slug']} ({view.view_id}).",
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
                    "holder_identifier": row["slug"], "claim_source": VIEW_METHOD,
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
        judgements.append({
            "kind": "organization", "left": ("federal_agencies", slug[fr]), "right": (system, value),
            "judgement": "positive", "grade": row["evidence_tier"], "method": VIEW_METHOD,
            "created_at": decided(row["decision"]), "actor": GOV_ACTOR, "audience": "publishable",
            "rationale": f"{row['reasoning']} ({row['basis']}; {view.view_id}#{row['candidate_id']})",
        })
    for row in view.members[LCNAF_MEMBER][1]:
        fr = _fr_id(row["fr_resource"])
        if fr not in by_fr:
            continue
        judgements.append({
            "kind": "organization", "left": ("federal_agencies", slug[fr]), "right": ("lcnaf", row["lcnaf_id"]),
            "judgement": "positive", "grade": row["evidence_tier"], "method": VIEW_METHOD,
            "created_at": decided(row["decision"]), "actor": GOV_ACTOR, "audience": "publishable",
            "rationale": f"LCNAF {row['lcnaf_id']} names {row['fr_publisher_name']} (Wikidata {row['wikidata_item']}; "
                         f"{row['basis']}, {row['parent_agreement']}); mechanical basis approved as a category "
                         f"({view.view_id}#{row['link_id']}).",
        })
    events_sha = view.sha(EVENTS_MEMBER)
    for row in agencies:
        event = row["held_event"]
        if event is not None:
            for result in event["results"]:
                queue.append(_queue_row(
                    "agency-succession-held", HELD_EVENTS[event["event_id"]], ("federal_agencies", row["slug"]),
                    ("federal_agencies", slug[result]) if result in slug else ("federal_agencies", str(result)),
                    "merged", "E4", VIEW_METHOD, event["evidence"], f"effective {event['date']}", events_sha))
        if len(row["regulations_gov_codes"]) > 1:
            for code in row["regulations_gov_codes"]:
                # E3 section 14: regulations_gov_agency is multiple (guards.MULTIPLICITY_OVERRIDES); both codes land.
                queue.append(_queue_row(
                    "regulations-gov-code-ambiguous", "the registry view gives the agency several regulations.gov "
                    "codes; regulations_gov_agency is multiple (E3 section 14), so both land",
                    ("federal_agencies", row["slug"]), ("regulations_gov_agency", code), "identifier", None,
                    VIEW_METHOD, f"{view.view_id}#fr{row['id']}", f"codes {row['regulations_gov_codes']}",
                    view.sha(ORGANIZATIONS_MEMBER)))
                ruled[queue[-1]["queue_id"]] = "e3-s14-dual-code-landed"
                claims.append({  # the code's L1 record: the view's organizations member states both codes
                    "claim_id": f"clm-{_sha16(ORGANIZATIONS_MEMBER, row['id'], 'regulations_gov_agency', code)}",
                    "source_system": "regulations_gov_agency", "source_identifier": code, "raw_value": code,
                    "entity_kind": "organization", "holder_system": "federal_agencies", "holder_identifier": row["slug"],
                    "claim_source": VIEW_METHOD, "upstream_status": None, "valid_from": None, "valid_through": None,
                    "locator": f"{view.view_id}#fr{row['id']}", "source_sha256": view.sha(ORGANIZATIONS_MEMBER),
                })
    # LCNAF batch 1 (GOV-B): the view seals exactly the mechanical rows; the judged rest waits for G2.
    pins = load_pins() if pins is None else pins  # I1: the build's one snapshot when it passes one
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
