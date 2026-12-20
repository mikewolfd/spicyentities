"""Federal SAM registrations reviewed against the Federal Register agencies (ss-2rfc).

SAM can list multiple electronic payment accounts (EFTs) for one Unique Entity
Identifier (UEI). The P4 candidates retain each UEI’s legal name, alternate
names and state. Only the original table records federal government type.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import date, datetime
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from spicyentities.bundles import Pins, pinned_once
from spicyentities.landing import _pattern, _sha16
from spicyentities.names import normalize_name

SAM = "p4-sam-entities"
REVIEW = "sam-agency-review"
CANDIDATES = "p4-identifiers"
FEDERAL_TYPES = ("U.S Federal Government", "US Federal Government")
EAC = "election-assistance-commission"
EAC_UEI = "Z6L9ZGNPKH91"
EAC_ANCHOR = ("federal_agencies", EAC)
EAC_SAM = ("sam", EAC_UEI)
METHOD = "sam-federal-registration@v1"
SINCE = date(2026, 11, 22)  # Duplicate in the seed snapshot, not a date of organizational succession.


def _rows(pins: Pins, name: str, columns: list[str], selected: pa.Array, *, raw: bool):
    """Project the needed fields and keep only review or federal rows in Python."""
    types = pa.array(FEDERAL_TYPES)
    for batch in pq.ParquetFile(pa.BufferReader(pins.bytes(name))).iter_batches(columns=columns):
        mask = pc.is_in(batch[0], value_set=selected)
        if raw:
            mask = pc.or_(mask, pc.is_in(batch.column("entity_type_desc"), value_set=types))
        else:
            mask = pc.and_(mask, pc.equal(batch.column("source_system"), "sam"))
        yield from batch.filter(mask).to_pylist()


@pinned_once
def registrations(pins: Pins) -> tuple[dict, dict[str, dict]]:
    """Validate every decision against its original and the exact candidate generation."""
    review = json.loads(pins.bytes(REVIEW))
    if review["sam_sha256"] != pins[SAM].sha256 or review["candidates_sha256"] != pins[CANDIDATES].sha256:
        raise ValueError("SAM agency review needs the reviewed registration export and candidates")
    choices: dict[str, tuple[str, str]] = {}
    for slug, group in review["review"].items():
        for uei, decision in group.items():
            if uei in choices or decision not in {"same", "registration", "unit", "hold"}:
                raise ValueError(f"Invalid or repeated SAM agency decision for {uei}")
            choices[uei] = slug, decision
    if {k for k, v in choices.items() if v[1] == "same"} != {EAC_UEI} or choices[EAC_UEI][0] != EAC:
        raise ValueError("Only the reviewed EAC registration can move onto an agency")

    originals: dict[str, list[dict]] = defaultdict(list)
    cols = [
        "uei",
        "entity_type_desc",
        "entity_structure_desc",
        "legal_business_name",
        "dba_name",
        "city",
        "state",
        "zip_code",
        "entity_url",
        "registration_status",
        "registration_expiration_date",
    ]
    for row in _rows(pins, SAM, cols, pa.array(list(choices)), raw=True):
        originals[row["uei"]].append(row)
    if choices.keys() - originals.keys():
        raise ValueError("Missing reviewed SAM registration")
    grammar = _pattern("sam")
    result = {}
    fields = ["source_identifier", "source_system", "name", "attributes", "provenance_sha256"]
    for candidate in _rows(pins, CANDIDATES, fields, pa.array(list(originals)), raw=False):
        uei = candidate["source_identifier"]
        rows = originals[uei]
        attrs = json.loads(candidate["attributes"])
        name = (candidate["name"] or "").strip()
        if (
            uei in result
            or grammar is None
            or not grammar.fullmatch(uei)
            or not name
            or candidate["provenance_sha256"] != pins[SAM].sha256
            or len(rows) != attrs["registrations"]
            or any(r["legal_business_name"].strip() != name for r in rows)
        ):
            raise ValueError(f"SAM registration and candidate disagree for {uei}")
        slug, decision = choices.get(uei, (None, "unlinked"))
        federal = all(
            r["entity_structure_desc"] == "U.S. Government Entity" and r["entity_type_desc"] in FEDERAL_TYPES
            for r in rows
        )
        if federal == (decision == "hold"):
            raise ValueError(f"SAM government type conflicts with decision for {uei}")
        if decision == "unit" and not any(
            r["dba_name"] or r["entity_url"] == "https://www.nimhd.nih.gov" for r in rows
        ):
            raise ValueError(f"No office or institute evidence for {uei}")
        if decision == "same":
            r = rows[0]
            if (
                len(rows) != 1
                or r["dba_name"]
                or r["entity_url"] != "https://www.eac.gov/"
                or (r["city"], r["state"], r["zip_code"]) != ("Washington", "DC", "20001")
                or r["registration_status"] != "Active"
                or r["registration_expiration_date"] < SINCE
            ):
                raise ValueError("The EAC headquarters evidence changed")
        result[uei] = {
            "slug": slug,
            "decision": decision,
            "name": name,
            "state": attrs["state"],
            "dba": sorted({d.strip() for d in attrs["dba_names"] or () if d.strip() and d.strip() != name}),
        }
    if originals.keys() != result.keys():
        raise ValueError("Missing federal or reviewed SAM candidate")
    return review, result


def add_registrations(specs: list[dict], pins: Pins) -> None:
    """Reserve the government UEIs before the bulk landing, retaining each prior issuance anchor."""
    from spicyentities._seed_data import _org

    review, records = registrations(pins)
    agencies = {
        s["anchor"][1]: s
        for s in specs
        if s["anchor"][0] == "federal_agencies"
        and s["row"]["status"] == "active"
        and s["row"]["audience"] == "publishable"
    }
    names = {normalize_name(s["row"]["canonical_name"]) for s in agencies.values()}
    occupied = {val for s in specs for sys, val, *_ in s["identifiers"] if sys == "sam"}
    if occupied & records.keys():
        raise ValueError("A reviewed SAM registration already has another owner")
    for uei, row in sorted(records.items()):
        slug, decision = row["slug"], row["decision"]
        if slug is not None:
            if slug not in agencies or normalize_name(agencies[slug]["row"]["canonical_name"]) != normalize_name(
                row["name"]
            ):
                raise ValueError(f"SAM review target changed for {uei}")
        elif normalize_name(row["name"]) in names:
            raise ValueError(f"Unreviewed exact-name federal SAM registration {uei}")
        if decision == "hold":
            continue  # Keep the existing standalone registration. No federal link.
        anchor = ("sam", uei)
        kind = {
            "same": "federal_agency_registration",
            "unit": "federal_agency_unit",
            "registration": "federal_agency_registration",
            "unlinked": "federal_government_registration",
        }[decision]
        spec = _org(
            anchor,
            row["name"],
            kind,
            identifiers=[] if decision == "same" else [anchor],
            parent=("federal_agencies", slug) if decision in {"unit", "registration"} else None,
            state=row["state"],
            country=None,
            audience="publishable",
        )
        spec["labels"].extend(("dba", label, None, None) for label in row["dba"])
        if decision == "same":
            agency = agencies[slug]
            if any(system == "sam" for system, *_ in agency["identifiers"]):
                raise ValueError("EAC already has a SAM registration")
            agency["identifiers"].append(("sam", uei, False, None, None))
            spec["row"]["status"] = "duplicate"
            spec["redirect"] = (EAC_ANCHOR, "duplicate", SINCE)
            spec["events"] = [
                ("duplicate", SINCE, EAC_ANCHOR, f"ss-2rfc {REVIEW} {uei}. " + review["decisions"]["same"])
            ]
        specs.append(spec)


def record_evidence(gov: dict[str, Any], ids: dict, pins: Pins) -> None:
    """Retain the federal source keys separately from the determination of identity."""
    review, records = registrations(pins)
    previous = review["previous_public_eac_ids"]
    if ids[EAC_ANCHOR] != previous[EAC] or ids[EAC_SAM] != previous[EAC_UEI]:
        raise ValueError("EAC public IDs differ from the reviewed release")
    gov["judgements"].append(
        {
            "kind": "organization",
            "left": EAC_ANCHOR,
            "right": EAC_SAM,
            "judgement": "positive",
            "grade": "E4",
            "actor": "reconciler:ss-2rfc",
            "method": "sam-agency-review@v1",
            "audience": "publishable",
            "created_at": datetime.fromisoformat(review["reviewed_at"]),
            "rationale": review["decisions"]["same"],
        }
    )
    for uei, row in sorted(records.items()):
        if row["decision"] == "hold":
            continue
        locator = f"sam_entities.parquet:uei={uei}"
        gov["claims"].append(
            {
                "claim_id": f"clm-{_sha16(SAM, locator, 'sam', uei, None, None)}",
                "source_system": "sam",
                "source_identifier": uei,
                "raw_value": uei,
                "entity_kind": "organization",
                "holder_system": None,
                "holder_identifier": None,
                "claim_source": METHOD,
                "upstream_status": None,
                "valid_from": None,
                "valid_through": None,
                "locator": locator,
                "source_sha256": pins[SAM].sha256,
            }
        )
