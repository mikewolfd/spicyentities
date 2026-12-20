"""Restrict an organization claim without changing the identity of the listed person."""

from __future__ import annotations

import html
import json
import re
from functools import cache
from itertools import chain
from pathlib import Path

# Exact words keep sitting titles such as "Designated Federal Officer" eligible.
PROSPECTIVE = re.compile(r"\b(?:nominee|nominated|designee|designate|to\s+be)\b", re.I)

_FEDERAL_LEGISLATOR = re.compile(r"^(?:United States|U\.?\s*S\.?)\s+(?:Senator|Representative)\b", re.I)
_CONSTITUENCY = re.compile(r"^(?:the\s+)?(?:state|commonwealth) of [a-z ]+$", re.I)


_ORG_LEGAL_SUFFIXES: frozenset[str] = frozenset({
    "the", "inc", "incorporated", "llc", "llp", "lp", "corp", "corporation", "company", "co",
    "ltd", "limited", "pllc", "pc", "pa", "na", "plc", "pbc", "dba",
})

_ACCOMPANIED_BY_RE = re.compile(r"(?:[,;:]\s*|\s+)accompanied\s+by\b.*$", re.I)

def normalize_org_label(text: str | None) -> str:
    """Canonical lowercase org comparison key stripping legal suffixes and parentheticals."""
    s = html.unescape(text or "").strip().lower()
    if not s:
        return ""
    s = re.sub(r"\([^)]*\)", " ", s)
    s = s.replace("&", " and ")
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    toks = [t for t in s.split() if t not in _ORG_LEGAL_SUFFIXES]
    return " ".join(toks)


# Bare state/DC names normalized
BARE_STATES = frozenset(
    s.lower()
    for s in (
        "Alabama", "Alaska", "Arizona", "Arkansas", "California", "Colorado", "Connecticut", "Delaware",
        "Florida", "Georgia", "Hawaii", "Idaho", "Illinois", "Indiana", "Iowa", "Kansas", "Kentucky",
        "Louisiana", "Maine", "Maryland", "Massachusetts", "Michigan", "Minnesota", "Mississippi", "Missouri",
        "Montana", "Nebraska", "Nevada", "New Hampshire", "New Jersey", "New Mexico", "New York",
        "North Carolina", "North Dakota", "Ohio", "Oklahoma", "Oregon", "Pennsylvania", "Rhode Island",
        "South Carolina", "South Dakota", "Tennessee", "Texas", "Utah", "Vermont", "Virginia", "Washington",
        "West Virginia", "Wisconsin", "Wyoming", "District of Columbia", "Puerto Rico", "Washington DC",
        "Washington D C",
    )
)

# These normalized labels lost important context when the matcher removed
# legal suffixes (including PA and CO), leading articles and parentheticals.
_LOCATIONS = BARE_STATES | {
    "bear lake", "boulder", "durango", "manchester", "new orleans", "philadelphia",
    "phoenix arizona", "pittsburgh", "tucson az", "virgin islands", "u s virgin islands", "united states virgin islands",
}
_ALIASES = {"emerson", "goodwin", "lawrence", "meredith", "springfield", "williams"}
AMBIGUOUS_LABELS = _LOCATIONS | _ALIASES | {"manhattan institute", "southwest center"}

_PERSONAL = re.compile(r"\b(?:(?:personal|individual|private) capacity|himself|herself|myself|own behalf)\b", re.I)
_BEHALF = re.compile(r"\bbehalf\b", re.I)


# Keep officer and representative titles intact. Graduate School, Student
# Representative and Student Loan Ombudsman are distinct from enrollment.
_PERSONAL_STATUS = re.compile(
    r"(?:.* )?(?:student|veteran|athlete|participant)|student veteran, bachelor of .+|"
    r"graduate|undergraduate|sophomore|ph\.?d\.? candidate|gear up alumnus|"
    r"parent|victim(?: / survivor)?|boarding school survivor|citizen|enrolled member|tribal member|inmate",
    re.I,
)


def _role_reason(position: str, organization: str, name: str = "") -> str | None:
    fields = (name, position, organization)
    if any(map(PROSPECTIVE.search, fields)):
        return "prospective"
    if _FEDERAL_LEGISLATOR.match(position) and _CONSTITUENCY.fullmatch(organization):
        return "legislator_constituency"
    if organization.strip().lower() == "district":
        return "district_label"
    if any(map(_PERSONAL.search, fields)):
        return "personal_capacity"
    if (
        _PERSONAL_STATUS.fullmatch(position)
        or (position.lower() == "member" and re.search(r"tribe|indians|nation$", organization, re.I))
        or "end of active service" in organization.lower()
        or re.search(r"\bveteran, (?:United States|U\.S\.)", organization, re.I)
        or re.search(r"\b(?:retired|ret\.)", _ACCOMPANIED_BY_RE.sub("", organization), re.I)
        or re.search(r"\((?:recently )?(?:retired|ret\.)\)|, retired$|\bretired (?:tech sergeant|associate dean)", position, re.I)
    ):
        return "personal_status"
    if any(map(_BEHALF.search, fields)):
        return "different_party"
    return None


def unsupported_role(position: str, organization: str) -> bool:
    """Read capacity and role qualifiers before organization normalization removes them."""
    return _role_reason(position, organization) is not None


# A public auditor must be able to check the historical holds without mounting
# the private witness archive. Verify them again against the inputs at build time.
REVIEW = json.loads(Path(__file__).with_name("hearing_representation_holds.json").read_bytes())
HELD = tuple(sorted(chain.from_iterable(REVIEW.values())))
# The party named by the publisher and the resolved organization were compared
# on the original. Pin that source record and the exact target of every exception.
CONFIRMED = json.loads(Path(__file__).with_name("hearing_confirmed_parties.json").read_bytes())
if (
    len(HELD) != len(set(HELD)) or set(HELD).intersection(CONFIRMED)
    or not all(re.fullmatch("[0-9a-f]{16}", k) for k in (*HELD, *CONFIRMED))
    or not all(re.fullmatch("[0-9a-f]{64}", digest) for digest, _, _ in CONFIRMED.values())
):
    raise ValueError("Duplicate or invalid reviewed hearing record")

# Only the original notice distinguishes these cases from routine listings.
_SOURCE_REASONS = {key: reason for reason in ("nomination_record", "postponed_notice", "source_disclaimer", "ambiguous_center", "individual_context", "joined_party") for key in REVIEW[reason]}
_SOURCE_SQL = ", ".join(f"'{k}'" for k in _SOURCE_REASONS)
_CONFIRMED_SQL = ", ".join(f"'{key}{digest}'" for key, (digest, _, _) in CONFIRMED.items())

def _house_negatives(pins) -> dict[str, tuple[int, str, str]]:
    """Read the CT parser replay for the original witness archive, never an unrelated refresh."""
    replay = json.loads(pins.bytes("witness-review-house-oath"))
    if (replay["schema_version"] != 1
            or replay["manifest_sha256"] != pins["wit-ct-manifest"].sha256
            or replay["witnesses_sha256"] != pins["wit-ct-witnesses"].sha256):
        raise ValueError("House testimony review does not match the pinned archive")
    records = {}
    for row in replay["corrections"]:
        key = row["witness_key"]
        if (not re.fullmatch(r"[0-9a-f]{16}", key) or key in records or row["source"] != "house_xml"
                or row["source_value"] != "No, but took Oath" or row["previous_testified"] is not None
                or row["testified"] is not False):
            raise ValueError("Invalid House testimony correction")
        records[key] = (row["event_id"], row["record_sha"], row["source_locator"])
    if not records:
        raise ValueError("Missing House testimony corrections")
    return records


def listing_filter() -> str:
    """Both acquisitions withhold explicit negatives, including those lost in the frozen CT parse."""
    from spicyentities.bundles import load_pins

    negatives = ", ".join(f"'{k}'" for k in _house_negatives(load_pins()))
    return (
        "w.superseded_by IS NULL AND w.testified IS NOT FALSE AND m.not_held IS NOT TRUE "
        f"AND NOT regexp_matches(coalesce(w.name, ''), '{PROSPECTIVE.pattern}|{_PERSONAL.pattern}|{_BEHALF.pattern}', 'i') "
        f"AND w.witness_key NOT IN ({_SOURCE_SQL}, {negatives}) "
        "AND (nullif(trim(w.on_behalf_of), '') IS NULL "
        f"OR w.witness_key || lower(hex(w.record_sha)) IN ({_CONFIRMED_SQL}))"
    )


def verify_representation_review(pins, edges) -> None:
    """Reconcile every historical organization claim against the pinned archive."""
    import duckdb

    @cache
    def normalized(text: str) -> str:
        return normalize_org_label(_ACCOMPANIED_BY_RE.sub("", text))

    groups: dict[str, list[str]] = {}
    confirmed = {}
    with duckdb.connect() as con:
        con.register("edges", edges.select(["relationship_type", "subject_identifier", "object_system", "object_identifier"]))
        con.register("listings", pins.table("wit-ct-witnesses", [
            "witness_key", "event_id", "name", "position", "organization", "testified",
            "superseded_by", "on_behalf_of", "record_sha", "source", "source_locator", "listing_status",
        ]))
        # Verify all replayed listings, including those with no historical organization edge.
        negatives = _house_negatives(pins)
        original = con.execute("""
            SELECT witness_key, event_id, lower(hex(record_sha)), source_locator
            FROM listings WHERE witness_key IN (SELECT unnest(?))
              AND source='house_xml' AND testified IS NULL AND superseded_by IS NULL AND listing_status='listed'
            ORDER BY witness_key
        """, [list(negatives)]).fetchall()
        if original != sorted((key, *loc) for key, loc in negatives.items()):
            raise ValueError("House testimony correction differs from the original listing")
        con.register("meetings", pins.table("wit-ct-meetings", ["event_id", "not_held"]))
        result = con.execute("""
            SELECT w.witness_key, w.superseded_by, w.testified, m.not_held, w.name,
                   w.position, w.organization, w.on_behalf_of, lower(hex(w.record_sha)),
                   e.object_system, e.object_identifier
            FROM edges e LEFT JOIN listings w ON w.witness_key=e.subject_identifier
            LEFT JOIN meetings m ON m.event_id=w.event_id
            WHERE e.relationship_type='testified_representing'
            ORDER BY w.witness_key
        """)
        while batch := result.fetchmany(4096):
            for key, replaced, testified, cancelled, name, title, org, party, sha, system, target in batch:
                if key is None or replaced is not None:
                    raise ValueError("Missing or superseded hearing representation")
                reason = _role_reason(title or "", org or "", name or "")
                label = normalized(org or "")
                if testified is False or key in negatives:
                    reason = "reported_no"
                elif cancelled:
                    reason = "meeting_not_held"
                elif key in _SOURCE_REASONS and not reason:
                    reason = _SOURCE_REASONS[key]
                elif label == "manhattan institute":
                    reason = "ambiguous_school"
                elif label in _LOCATIONS:
                    reason = "location_only"
                elif label in _ALIASES:
                    reason = "ambiguous_alias"
                elif not reason and party and party.strip():
                    if _PERSONAL.search(party):
                        reason = "personal_capacity"
                    elif key in CONFIRMED and key not in confirmed:
                        confirmed[key] = [sha, system, target]
                    else:
                        reason = "different_party"
                if reason:
                    groups.setdefault(reason, []).append(key)
    if confirmed != CONFIRMED or groups != REVIEW:
        raise ValueError("Hearing representation evidence changed. Review the affected listings before release.")
