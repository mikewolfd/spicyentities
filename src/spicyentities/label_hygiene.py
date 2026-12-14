"""Organization label and person-name hygiene guards for downstream entity matching.

Prevents three catalog/source-data defects discovered in full-corpus regulatory
comment audits (27.08M comments vs SpicyEntities seed-v42) from poisoning
downstream text matching or public-figure linking:

1. Truncated / dangling-preposition organization labels (e.g. SAM legal names
   ending in ``"THE HOUSING AUTHORITY OF"`` or ``"NATIONAL COUNCIL OF"``) that
   otherwise match thousands of unrelated institutions as substrings.
2. Over-broad generic short/former/matching aliases (e.g. ``"American College"``
   on ``American College of Financial Services``) that falsely co-sign medical
   specialty letters across hundreds of dockets.
3. Placeholder person names (``"John Doe"``, ``"Jane Doe"``) and generational/
   professional suffixes (``Jr.``, ``III``, ``Ph.D.``) that corrupt naive
   ``first + last`` name keys.

All rules keep Python and DuckDB SQL behavior in 1:1 lockstep and never mutate
``ledger/`` or mint entity identifiers.
"""

from __future__ import annotations

from pathlib import Path
import re
from typing import Any

import duckdb

from spicyentities.names import normalize_name

LABEL_HYGIENE_VERSION = "label-hygiene@1"

#: Trailing prepositions/articles indicating a truncated or grammatically incomplete org name.
DANGLING_PREPOSITION_TAIL_RE = re.compile(
    r"(?:^|\s)(?:of|for|the|and|in|at|to|on|by)$",
    re.IGNORECASE,
)

#: SQL regex matching the same dangling-preposition tail after lower/trim/punct-strip.
DANGLING_PREPOSITION_SQL_REGEX = r"(^| )(of|for|the|and|in|at|to|on|by)$"

#: Over-broad generic organization aliases that must never auto-match in prose/span lookups.
#: Canonical legal names are kept intact in the catalog; only free-text matching rejects these keys.
GENERIC_POISON_ORG_ALIASES: frozenset[str] = frozenset(
    {
        "american college",
        "the american college",
        "national council",
        "the national council",
        "housing authority",
        "the housing authority",
        "legal aid society",
        "the legal aid society",
        "city of",
        "county of",
        "state of",
        "town of",
        "village of",
        "department of",
        "office of",
        "board of",
        "university of",
        "association of",
        "society of",
        "institute of",
        "committee on",
        "commission on",
        "church",
        "school",
        "hospital",
        "farm",
        "bank",
        "family",
        "city",
    }
)

#: Federal cabinet/agency names that non-federal orgs sometimes inherit via SAM DBAs
#: (e.g. 'DEPARTMENT OF THE INTERIOR' on a credit union or 'DEPARTMENT OF TRANSPORTATION' on a county).
FEDERAL_AGENCY_COLLISION_SQL_REGEX = (
    r"^(u s |us |united states )?"
    r"(department of (the )?(interior|agriculture|commerce|defense|education|energy|"
    r"health and human services|homeland security|housing and urban development|"
    r"justice|labor|state|transportation|treasury|veterans affairs)|"
    r"environmental protection agency|food and drug administration|"
    r"federal aviation administration|federal communications commission|"
    r"securities and exchange commission|internal revenue service|"
    r"social security administration|forest service|national park service|"
    r"fish and wildlife service|bureau of land management|army corps of engineers)$"
)

FEDERAL_AGENCY_COLLISION_RE = re.compile(FEDERAL_AGENCY_COLLISION_SQL_REGEX, re.IGNORECASE)

#: Generational and professional suffixes stripped before forming person ``first last`` keys.
PERSON_SUFFIX_RE = re.compile(
    r"(?:\s+(?:jr|sr|ii|iii|iv|v|md|phd|ph d|esq|esquire|dvm|jd|rn|cpa|pe|dds|do|mph|mba|ms|ma|bs|ba|ret|usn|usaf|usa|usmc))+$",
    re.IGNORECASE,
)

PERSON_SUFFIX_SQL_REGEX = (
    r"( (jr|sr|ii|iii|iv|v|md|phd|ph d|esq|esquire|dvm|jd|rn|cpa|pe|dds|do|mph|mba|ms|ma|bs|ba|ret|usn|usaf|usa|usmc))+$"
)

#: Placeholder/anonymous person keys that must never match a public figure.
PLACEHOLDER_PERSON_KEYS: frozenset[str] = frozenset(
    {
        "john doe",
        "jane doe",
        "test test",
        "anonymous anonymous",
        "not provided",
        "private citizen",
        "no name",
        "first last",
        "unknown unknown",
        "none none",
        "public comment",
        "concerned citizen",
        "american citizen",
        "n a",
    }
)


def is_dangling_preposition_label(label: str | None) -> bool:
    """Return True if ``label`` ends in a dangling preposition/article (truncated SAM/org name)."""
    norm = normalize_name(label)
    if not norm:
        return False
    return bool(DANGLING_PREPOSITION_TAIL_RE.search(norm))


def is_federal_agency_collision_label(label: str | None, *, org_kind: str | None = None) -> bool:
    """Return True if a non-federal organization carries a federal cabinet/agency DBA or alias."""
    if org_kind == "federal_agency":
        return False
    norm = normalize_name(label)
    if not norm:
        return False
    return bool(FEDERAL_AGENCY_COLLISION_RE.match(norm))


def is_poison_org_label(label: str | None, *, label_kind: str = "alias", org_kind: str | None = None) -> bool:
    """Return True if ``label`` is unsafe for automated organization text matching.

    Blocks truncated dangling-preposition names (for any ``label_kind``), known
    over-broad generic aliases such as ``"American College"``, and federal-agency
    DBA collisions on non-federal organizations.
    """
    norm = normalize_name(label)
    if not norm:
        return True
    if is_dangling_preposition_label(norm):
        return True
    if norm in GENERIC_POISON_ORG_ALIASES:
        return True
    if org_kind is not None and is_federal_agency_collision_label(norm, org_kind=org_kind):
        return True
    if label_kind in {"alias", "matching_alias", "former", "short"} and len(norm) <= 2:
        return True
    return False


def strip_person_suffixes(text: str | None) -> str:
    """Normalize a person name/part and strip trailing generational/professional suffixes."""
    norm = normalize_name(text)
    if not norm:
        return ""
    # Remove digits from person name strings while keeping Unicode letters/spaces.
    letters_only = re.sub(r"[0-9]+", " ", norm)
    letters_only = re.sub(r"\s+", " ", letters_only).strip()
    if not letters_only:
        return ""
    return PERSON_SUFFIX_RE.sub("", letters_only).strip()


def normalize_person_first_last(first_name: str | None, last_name: str | None = None) -> str | None:
    """Build a suffix-safe ``'first last'`` matching key or ``None`` if placeholder/invalid.

    Accepts either separate ``(first_name, last_name)`` or a single full name in
    ``first_name`` with ``last_name=None``.
    """
    if last_name is None:
        cleaned = strip_person_suffixes(first_name)
        parts = cleaned.split()
        if len(parts) < 2:
            return None
        key = f"{parts[0]} {parts[-1]}"
    else:
        fn = strip_person_suffixes(first_name)
        ln = strip_person_suffixes(last_name)
        if len(fn) < 2 or len(ln) < 2:
            return None
        key = f"{fn.split()[0]} {ln.split()[-1]}"
    if len(key) < 5 or key in PLACEHOLDER_PERSON_KEYS:
        return None
    return key


def is_placeholder_person_name(name: str | None) -> bool:
    """Return True if ``name`` normalizes to a known placeholder/anonymous person string."""
    cleaned = strip_person_suffixes(name)
    if not cleaned:
        return True
    if cleaned in PLACEHOLDER_PERSON_KEYS:
        return True
    parts = cleaned.split()
    if len(parts) >= 2 and f"{parts[0]} {parts[-1]}" in PLACEHOLDER_PERSON_KEYS:
        return True
    return False


def install_label_hygiene_macros(con: duckdb.DuckDBPyConnection) -> None:
    """Install DuckDB SQL macros matching the Python label & person hygiene helpers."""
    generic_sql = ", ".join("'" + alias.replace("'", "''") + "'" for alias in sorted(GENERIC_POISON_ORG_ALIASES))
    placeholder_sql = ", ".join("'" + p.replace("'", "''") + "'" for p in sorted(PLACEHOLDER_PERSON_KEYS))
    con.execute(
        f"""
        CREATE OR REPLACE TEMP MACRO se_norm_label(s) AS (
            trim(regexp_replace(
                nfc_normalize(strip_accents(lower(nfc_normalize(COALESCE(s, ''))))),
                '[^\\p{{L}}\\p{{N}}]+', ' ', 'g'
            ))
        );
        CREATE OR REPLACE TEMP MACRO se_is_dangling_org_label(s) AS (
            length(se_norm_label(s)) > 0
            AND regexp_matches(se_norm_label(s), '{DANGLING_PREPOSITION_SQL_REGEX}')
        );
        CREATE OR REPLACE TEMP MACRO se_is_poison_org_label(s) AS (
            length(se_norm_label(s)) = 0
            OR se_is_dangling_org_label(s)
            OR se_norm_label(s) IN ({generic_sql})
        );
        CREATE OR REPLACE TEMP MACRO se_is_federal_agency_collision_label(s, org_kind) AS (
            coalesce(org_kind, '') <> 'federal_agency'
            AND length(se_norm_label(s)) > 0
            AND regexp_matches(se_norm_label(s), '{FEDERAL_AGENCY_COLLISION_SQL_REGEX}')
        );
        CREATE OR REPLACE TEMP MACRO se_strip_person_suffixes(s) AS (
            trim(regexp_replace(
                trim(regexp_replace(se_norm_label(s), '[0-9]+', ' ', 'g')),
                '{PERSON_SUFFIX_SQL_REGEX}', ''
            ))
        );
        CREATE OR REPLACE TEMP MACRO se_is_placeholder_person(s) AS (
            length(se_strip_person_suffixes(s)) = 0
            OR se_strip_person_suffixes(s) IN ({placeholder_sql})
            OR (
                contains(se_strip_person_suffixes(s), ' ')
                AND (split_part(se_strip_person_suffixes(s), ' ', 1) || ' ' ||
                     list_last(string_split(se_strip_person_suffixes(s), ' '))) IN ({placeholder_sql})
            )
        );
        CREATE OR REPLACE TEMP MACRO se_clean_person_fl(fn, ln) AS (
            CASE
                WHEN length(se_strip_person_suffixes(fn)) >= 2
                 AND length(se_strip_person_suffixes(ln)) >= 2
                 AND NOT se_is_placeholder_person(
                     split_part(se_strip_person_suffixes(fn), ' ', 1) || ' ' ||
                     list_last(string_split(se_strip_person_suffixes(ln), ' '))
                 )
                 AND length(
                     split_part(se_strip_person_suffixes(fn), ' ', 1) || ' ' ||
                     list_last(string_split(se_strip_person_suffixes(ln), ' '))
                 ) >= 5
                THEN split_part(se_strip_person_suffixes(fn), ' ', 1) || ' ' ||
                     list_last(string_split(se_strip_person_suffixes(ln), ' '))
                ELSE NULL
            END
        );
        """
    )


def audit_release_label_hygiene(release_dir: str | Path) -> dict[str, Any]:
    """Read-only hygiene audit of a compiled SpicyEntities public release directory."""
    root = Path(release_dir)
    labels_path = root / "entity_labels.parquet"
    orgs_path = root / "organizations.parquet"
    people_path = root / "people.parquet"
    if not labels_path.is_file() or not people_path.is_file() or not orgs_path.is_file():
        raise FileNotFoundError(
            f"Expected entity_labels.parquet, organizations.parquet, and people.parquet in {root}"
        )

    con = duckdb.connect(":memory:")
    try:
        install_label_hygiene_macros(con)
        org_stats = con.execute(
            """
            SELECT
                count(*) AS total_org_labels,
                count(*) FILTER (WHERE se_is_dangling_org_label(l.label)) AS dangling_preposition_labels,
                count(DISTINCT l.entity_id) FILTER (WHERE se_is_dangling_org_label(l.label)) AS dangling_preposition_orgs,
                count(*) FILTER (WHERE se_is_poison_org_label(l.label)) AS total_poison_org_labels,
                count(*) FILTER (WHERE se_is_poison_org_label(l.label) AND l.label_kind <> 'canonical') AS poison_noncanonical_aliases,
                count(*) FILTER (WHERE se_is_federal_agency_collision_label(l.label, o.org_kind)) AS federal_agency_dba_collisions
            FROM read_parquet(?) l
            LEFT JOIN read_parquet(?) o ON o.org_id = l.entity_id
            WHERE l.entity_kind = 'organization'
            """,
            [str(labels_path), str(orgs_path)],
        ).fetchone()
        person_stats = con.execute(
            """
            SELECT
                count(*) AS total_people,
                count(*) FILTER (WHERE se_is_placeholder_person(canonical_name)) AS placeholder_people
            FROM read_parquet(?)
            """,
            [str(people_path)],
        ).fetchone()
    finally:
        con.close()

    return {
        "hygiene_version": LABEL_HYGIENE_VERSION,
        "release_dir": str(root),
        "organizations": {
            "total_org_labels": int(org_stats[0]),
            "dangling_preposition_labels": int(org_stats[1]),
            "dangling_preposition_orgs": int(org_stats[2]),
            "total_poison_org_labels": int(org_stats[3]),
            "poison_noncanonical_aliases": int(org_stats[4]),
            "federal_agency_dba_collisions": int(org_stats[5]),
        },
        "people": {
            "total_people": int(person_stats[0]),
            "placeholder_people": int(person_stats[1]),
        },
    }
