"""Restrict an organization claim without changing the identity of the listed person."""

from __future__ import annotations

import json
import re
from itertools import chain
from pathlib import Path

# Exact words keep sitting titles such as "Designated Federal Officer" eligible.
PROSPECTIVE = re.compile(r"\b(?:nominee|nominated|designee|designate|to\s+be)\b", re.I)

_FEDERAL_LEGISLATOR = re.compile(r"^(?:United States|U\.?\s*S\.?)\s+(?:Senator|Representative)\b", re.I)
_CONSTITUENCY = re.compile(r"^(?:the\s+)?(?:state|commonwealth) of [a-z ]+$", re.I)


def unsupported_role(position: str, organization: str) -> bool:
    """A federal legislator's constituency does not identify a state-government recipient."""
    return bool(
        PROSPECTIVE.search(position) or PROSPECTIVE.search(organization)
        or organization.strip().lower() == "district"
        or (_FEDERAL_LEGISLATOR.match(position) and _CONSTITUENCY.fullmatch(organization))
    )


# A school and a policy nonprofit share this short name. Apply after
# normalization, including a candidate formed by stripping a trailing location.
AMBIGUOUS_LABELS = frozenset({"manhattan institute"})

# Both organization acquisitions use this condition. A missing testimony flag is
# unknown, and differs from a publisher explicitly saying the person did not testify.
LISTED = (
    "w.superseded_by IS NULL AND w.testified IS NOT FALSE AND m.not_held IS NOT TRUE "
    f"AND NOT regexp_matches(coalesce(w.name, ''), '{PROSPECTIVE.pattern}', 'i')"
)

# The independent public-file auditor and DocSpec need the reviewed keys even
# when the original hearing files are not mounted. Recheck them at each build.
REVIEW = json.loads(Path(__file__).with_name("hearing_representation_holds.json").read_bytes())
HELD = tuple(sorted(chain.from_iterable(REVIEW.values())))
if len(HELD) != len(set(HELD)) or not all(re.fullmatch("[0-9a-f]{16}", k) for k in HELD):
    raise ValueError("Duplicate or invalid reviewed hearing key")
# These decisions need the original committee or document context, not just the parsed label.
SOURCE_REVIEW = ("nomination_record", "postponed_notice")
SOURCE_KEYS = tuple(chain.from_iterable(REVIEW[k] for k in SOURCE_REVIEW))
LISTED += " AND w.witness_key NOT IN (" + ", ".join(f"'{k}'" for k in SOURCE_KEYS) + ")"


def verify_representation_review(pins, edges) -> None:
    """Reconcile historical organization claims against the exact pinned archive."""
    import duckdb

    with duckdb.connect() as con:
        con.register("edges", edges.select(["relationship_type", "subject_identifier"]))
        con.register("listings", pins.table("wit-ct-witnesses", [
            "witness_key", "event_id", "name", "position", "organization", "testified", "superseded_by",
        ]))
        con.register("meetings", pins.table("wit-ct-meetings", ["event_id", "not_held"]))
        rows = con.execute("""
            SELECT w.witness_key, CASE
                WHEN w.witness_key IS NULL OR w.superseded_by IS NOT NULL THEN 'missing_or_replaced'
                WHEN w.testified IS FALSE THEN 'reported_no'
                WHEN m.not_held IS TRUE THEN 'meeting_not_held'
                WHEN regexp_matches(w.name, ?, 'i') OR regexp_matches(w.position, ?, 'i') OR regexp_matches(w.organization, ?, 'i')
                    THEN 'prospective'
                WHEN regexp_matches(w.position, ?, 'i') AND regexp_full_match(w.organization, ?, 'i')
                    THEN 'legislator_constituency'
                WHEN lower(trim(w.organization)) = 'district' THEN 'district_label'
                WHEN regexp_full_match(trim(w.organization), '(the )?manhattan institute', 'i')
                    THEN 'ambiguous_school'
                WHEN w.witness_key IN (SELECT unnest(?)) THEN 'source_review'
            END AS reason
            FROM edges e LEFT JOIN listings w ON w.witness_key=e.subject_identifier
            LEFT JOIN meetings m ON m.event_id=w.event_id
            WHERE e.relationship_type='testified_representing' AND reason IS NOT NULL
            ORDER BY w.witness_key
        """, [PROSPECTIVE.pattern] * 3 + [_FEDERAL_LEGISLATOR.pattern, _CONSTITUENCY.pattern, list(SOURCE_KEYS)]).fetchall()
    groups: dict[str, list[str]] = {}
    for key, reason in rows:
        groups.setdefault(reason, []).append(key)
    expected = {k: v for k, v in REVIEW.items() if k not in SOURCE_REVIEW}
    if groups.pop("source_review", []) != sorted(SOURCE_KEYS) or groups != expected:
        raise ValueError("Hearing representation evidence changed. Review the affected listings before release.")
