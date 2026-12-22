"""Land approved organizations, never a proposed name match or a grant recipient number.

The reviewed file is an original of the local release. An existing primary identifier
must still resolve to the reviewed ID. An EIN can anchor its own reviewed filer but
is never added to the ledger's cross-identifier recovery systems.
"""
from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Mapping
from datetime import date, timedelta
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from spicyentities import comment_nonprofits
from spicyentities.bundles import Pins, pinned_once
from spicyentities.guards import FEC_NONCOMMITTEE_FILER
from spicyentities.label_hygiene import is_poison_org_label
from spicyentities.landing import _sha16, grammar_ok
from spicyentities.ledger import EntityClaim
from spicyentities.names import normalize_name, registered_key
from spicyentities.nonprofit_review import bridge_key, legal_core

SOURCE = "comment-organizations"
VERSION = "comment-organizations@1"
Row = dict[str, Any]
Key = tuple[str, str]


def _identifiers(row: Row) -> tuple[Key, ...]:
    return tuple((system, value) for system, value in (("sam", row["uei"]), ("ein", row["ein"])) if value)


def corroborates(registration: Row, record: Row, *, issuer: bool) -> bool:
    """Corroborate a prior candidate with a separately reported location and legal name.

    An issuer needs its corporate form and filing locator. An exempt organization
    can spell its name differently across the roster and SAM. This check alone
    never chooses among multiple owners or supersedes a negative judgement.
    """
    def place(row: Row) -> tuple[str, str, str]:
        city = normalize_name(row.get("city"))
        if city.startswith("st "):
            city = "saint " + city[3:]
        return city.replace(" ", ""), (row.get("state") or "").strip().upper(), (row.get("zip") or "")[:5]

    location = place(registration)
    if not all(location) or not location[2].isdigit() or len(location[2]) != 5 or location != place(record):
        return False
    left, right = (bridge_key(row.get("name")) for row in (registration, record))
    if not left or not right:
        return False
    if issuer:
        return bool(record.get("accession")) and registered_key(left) == registered_key(right)
    return legal_core(left).replace(" ", "") == legal_core(right).replace(" ", "")


def filing_periods(returns: list[Row], label: str) -> list[tuple[str, str]]:
    """Bound name evidence to observed tax periods, including breaks and repeat use."""
    periods = sorted({(f["period_begin"], f["period_end"]) for f in returns
                      if bridge_key(f["name"]) == bridge_key(label) and f["period_begin"] and f["period_end"]})
    spans: list[tuple[str, str]] = []
    for start, end in periods:
        if start > end:
            raise ValueError("Invalid filing period")
        if spans and date.fromisoformat(start) <= date.fromisoformat(spans[-1][1]) + timedelta(days=1):
            spans[-1] = (spans[-1][0], max(end, spans[-1][1]))
        else:
            spans.append((start, end))
    return spans


def _same_office(row: Row, name: str, link: Row) -> bool:
    """An exact suite and mailbox can also corroborate a noncommittee.

    This path needs the same full address in the IRS roster, the registry
    and an independent return. A building, city or ZIP match cannot qualify.
    """
    _, _, _, _, street, city, state, postal = link["registry"]
    roster = row["roster"]

    def office(value):
        return re.sub(r"\broad\b", "rd", re.sub(r"\bsuite\b", "ste", normalize_name(value)))

    expected = office(street)
    if (not roster.get("source_sha256") or not roster.get("source_row_number")
            or not re.search(r"\bste \d+ \d+$", expected)
            or office(roster.get("street")).replace(" pmb ", " ") != expected
            or (normalize_name(roster["city"]), roster["state"], roster["zip"][:5])
            != (normalize_name(city), state, postal)):
        return False
    full = office(f"{street} {city} {state} {postal}")
    words = name.split()
    variants = {name}
    if len(words) > 2 and (words[0][0] + words[1][0]) == state.lower():
        variants.add(" ".join([state.lower(), *words[2:]]))
    return any(ref and reporter and reporter != row["ein"] and bridge_key(label) in variants
               and office(address) == full
               for label, ref, _, _, address, reporter in link["supported_addresses"])


def _check_filer(row: Row, canonical: str, link: Row) -> None:
    """A reviewed FEC noncommittee can be the filer itself. A committee cannot."""
    filing_id, kind, first, last, street, city, state, postal = link["registry"]
    name = bridge_key(canonical)
    office = normalize_name(street).split()
    locality = normalize_name(f"{city} {state} {postal}")
    reporters = {
        reporter for label, ref, _, year, address, reporter in link["supported_addresses"]
        if ref and reporter and reporter != row["ein"] and first[:4] <= str(year) <= last[:4]
        and bridge_key(label).replace(" ", "") == name.replace(" ", "")
        and normalize_name(address).split()[:2] == office[:2]
        and locality and normalize_name(address).endswith(" " + locality)
    }
    if (link["primary"] != ["fec_committee", filing_id] or row["anchor"] != ["ein", row["ein"]]
            or row["uei"] or row["internal"] or row["existing"] or len(office) < 2 or not all((city, state, postal))
            or kind != "Independent expenditure filer (not a committee)"
            or not link["grant_sources"] or not link["registry_digests"]
            or (len(reporters) < 2 and not _same_office(row, name, link))
            or first > last or bridge_key(link["source_name"]).removesuffix(" the") != name or not any(
                start <= last and end >= first for start, end in filing_periods(row["returns"], canonical)
            )):
        raise ValueError("Missing independent noncommittee filer evidence")


def validate(packet: Row) -> list[Row]:
    if packet["version"] != VERSION or not packet["decisions"]:
        raise ValueError("Missing or unsupported organization decisions")
    seen: set[Key] = set()
    anchors: set[Key] = set()
    for row in packet["decisions"]:
        anchor = tuple(row["anchor"])
        keys = _identifiers(row)
        if not keys or anchor in anchors or seen.intersection(keys) or not all(grammar_ok(*k) for k in keys):
            raise ValueError(f"Duplicate or invalid reviewed organization {anchor}")
        anchors.add(anchor)
        seen.update(keys)
        reg, roster = row["registration"], row["roster"]
        if row["uei"] and (not reg or reg["uei"] != row["uei"] or not reg["name"].strip()
                           or not reg["recheck_on_refresh"]):
            raise ValueError(f"Missing reviewed registration for {anchor}")
        if row["ein"]:
            if any(f["ein"] != row["ein"] for f in row["returns"]):
                raise ValueError(f"Expected the organization's own return for {anchor}")
            if not roster or roster["ein"] != row["ein"] or not roster["source_row_number"] or not any(
                f["filing_id"] and f["member_sha256"]
                and f["name_relation"] in {"group_name", "legal_suffix_variant"} for f in row["returns"]
            ):
                raise ValueError(f"Expected roster and own return for {anchor}")
        canonical = [lab for kind, lab, _, _ in row["labels"] if kind == "canonical"]
        if row["existing"]:
            if canonical or anchor in keys or anchor[0] not in ("sam", "sec"):
                raise ValueError(f"Cannot replace existing primary for {anchor}")
            if anchor[0] == "sam" and (not reg or reg["uei"] != anchor[1]):
                raise ValueError(f"Unverified registration owner for {anchor}")
            if anchor[0] == "sec":
                sec = row["sec_evidence"]
                if not sec or not reg or not row["uei"] or not corroborates(reg, sec, issuer=True):
                    raise ValueError(f"Missing issuer corroboration for {anchor}")
            elif row["basis"] != "reviewed crosswalk" and not corroborates(reg, roster, issuer=False):
                raise ValueError(f"Missing filer corroboration for {anchor}")
        elif keys[0] != anchor or len(canonical) != 1 or not canonical[0].strip():
            raise ValueError(f"Missing canonical name or wrong issuance anchor for {anchor}")
        if link := row.get("filer_resolution"):
            if not canonical or tuple(link["primary"]) in anchors:
                raise ValueError("Invalid reviewed filer owner")
            anchors.add(tuple(link["primary"]))
            _check_filer(row, canonical[0], link)
        for kind, label, start, end in row["labels"]:
            if kind == "former" and (not start or not end or (start, end) not in filing_periods(row["returns"], label)):
                raise ValueError(f"Undated former name for {anchor}")
            if not row["internal"] and is_poison_org_label(label, label_kind=kind, org_kind="organization"):
                raise ValueError(f"Unsafe public name for {anchor}")
    return packet["decisions"]


@pinned_once
def decisions(pins: Pins) -> list[Row]:
    packet = json.loads(pins.bytes(SOURCE))
    additions = comment_nonprofits.review(pins)["decisions"]
    return validate({**packet, "decisions": packet["decisions"] + additions})


def check_issuers(pins: Pins, specs: Iterable[Mapping[str, Any]]) -> None:
    """Catch a changed SEC match before ledger issuance, even if the review predates it."""
    issuers: dict[str, set[Key]] = defaultdict(set)
    for spec in specs:
        if spec["kind"] == "organization" and spec["anchor"][0] == "sec" and spec["row"]["status"] == "active":
            for _, label, _, through in spec["labels"]:
                if through is None:
                    issuers[registered_key(normalize_name(label))].add(spec["anchor"])
    for row in decisions(pins):
        if not row["uei"]:
            continue
        current = issuers.get(registered_key(normalize_name(row["registration"]["name"])), set())
        approved = tuple(row["anchor"])
        if (current or approved[0] == "sec") and current != {approved}:
            raise ValueError(f"SEC issuer match changed for registration {row['uei']}")


def claims(pins: Pins) -> Iterator[EntityClaim]:
    for row in decisions(pins):
        if not row["existing"]:
            yield EntityClaim("organization", tuple(row["anchor"]), _identifiers(row))


def resolve_filers(pins: Pins, ids: Mapping[Key, str], orgs: pa.Table, labels: pa.Table,
                   redirects: list[Row], events: list[Row]) -> tuple[pa.Table, pa.Table]:
    """Keep both issued IDs. Preserve the older one and the raw FEC label."""
    for row in decisions(pins):
        if not (link := row.get("filer_resolution")):
            continue
        owner, duplicate = ids[tuple(link["primary"])], ids[tuple(row["anchor"])]
        when = date.fromisoformat(link["reviewed_on"])
        mask = pc.equal(orgs["org_id"], owner)
        prior = orgs.filter(mask).to_pylist()
        canonical = pc.and_(pc.equal(labels["entity_id"], owner), pc.equal(labels["label_kind"], "canonical"))
        if (owner != link["org_id"] or duplicate != link["duplicate_id"] or owner == duplicate
                or len(prior) != 1 or prior[0]["status"] != "active" or prior[0]["org_kind"] != FEC_NONCOMMITTEE_FILER
                or prior[0]["canonical_name"] != link["source_name"]
                or labels.filter(canonical)["label"].to_pylist() != [link["source_name"]]):
            raise ValueError("Reviewed FEC owner or source changed")
        name = next(lab for kind, lab, _, _ in row["labels"] if kind == "canonical")
        for field, value in (("canonical_name", name), ("org_kind", "irs_exempt_organization")):
            orgs = orgs.set_column(orgs.schema.get_field_index(field), field, pc.if_else(mask, value, orgs[field]))
        labels = labels.set_column(labels.schema.get_field_index("label_kind"), "label_kind",
                                   pc.if_else(canonical, "alias", labels["label_kind"]))
        redirects.append({"superseded_id": duplicate, "entity_kind": "organization", "current_id": owner,
                          "reason": "duplicate", "since": when})
        source = comment_nonprofits.SOURCE if row["target"].startswith("nonprofit:") else SOURCE
        events.append({"event_id": f"{duplicate}/duplicate/{when.isoformat()}/{owner}", "entity_id": duplicate,
                       "entity_kind": "organization", "event_kind": "duplicate", "effective_on": when,
                       "related_entity_id": owner, "evidence": f"{source}:target={row['target']}"})
    return orgs, labels


def land(pins: Pins, ids: Mapping[Key, str], organizations: list[Row], identifiers: list[Row],
         labels: list[Row], *, org_audiences: Mapping[str, str] | None = None) -> list[Row]:
    """Add rows to the normal seed tables, retaining L1 evidence for every new identifier."""
    evidence = []
    aud_by_org = dict(org_audiences) if org_audiences is not None else {}
    for org in organizations:
        aud_by_org.setdefault(org["org_id"], org["audience"])
    for row in decisions(pins):
        anchor = tuple(row["anchor"])
        org_id = ids[anchor]
        if row["existing"]:
            if row["existing"] != org_id:
                raise ValueError(f"Reviewed owner changed for {anchor}")
        else:
            registration = row["registration"]
            link = row.get("filer_resolution")
            new_aud = "internal_evidence_only" if row["internal"] else "publishable"
            organizations.append({
                "org_id": org_id, "org_kind": "sam_registrant" if registration else "irs_exempt_organization",
                "canonical_name": next(lab for kind, lab, _, _ in row["labels"] if kind == "canonical"),
                "state": (registration or row["roster"])["state"] or None, "country": None, "parent_org_id": None,
                "status": "duplicate" if link else "active",
                "audience": new_aud,
            })
            aud_by_org[org_id] = new_aud
            if link:
                labels.append({"entity_id": org_id, "entity_kind": "organization", "label_kind": "canonical",
                               "label": organizations[-1]["canonical_name"], "tenure": 0,
                               "valid_from": None, "valid_through": None})
                anchor = tuple(link["primary"])
                org_id = ids[anchor]
        tenures: Counter[tuple[str, str]] = Counter()
        for kind, label, start, end in row["labels"]:
            tenure = tenures[kind, label]
            tenures[kind, label] += 1
            labels.append({"entity_id": org_id, "entity_kind": "organization", "label": label,
                           "label_kind": kind, "tenure": tenure, "valid_from": date.fromisoformat(start) if start else None,
                           "valid_through": date.fromisoformat(end) if end else None})
        id_audience = (
            "internal_evidence_only"
            if row["internal"] or aud_by_org.get(org_id) != "publishable"
            else "publishable"
        )
        for system, value in _identifiers(row):
            primary = (system, value) == anchor
            identifiers.append({"entity_kind": "organization", "person_id": None, "org_id": org_id,
                                "source_system": system, "source_identifier": value, "is_primary": primary,
                                "valid_from": None, "valid_through": None, "audience": id_audience})
            holder = (None, None) if primary else anchor
            nonprofit = row["target"].startswith("nonprofit:")
            source = row["review_source"] if nonprofit else SOURCE
            locator = f"{source}:target={row['target']}"
            evidence.append({
                "claim_id": "clm-" + _sha16(source, locator, system, value, *holder, None),
                "source_system": system, "source_identifier": value, "raw_value": value,
                "entity_kind": "organization", "holder_system": holder[0], "holder_identifier": holder[1],
                "claim_source": comment_nonprofits.VERSION if nonprofit else VERSION,
                "upstream_status": "recheck_on_refresh" if system == "sam" else None,
                "valid_from": None, "valid_through": None, "locator": locator, "source_sha256": pins[source].sha256,
            })
    return evidence
