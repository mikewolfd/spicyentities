"""The shared, versioned name-normalization rule (one owner for Python and DuckDB SQL).

A normalized name keys identity wherever it is hashed (relationship mention keys), so the rule is
versioned: changing it changes keys, and the version rides every row it produced (`rule_version`).

`name-normalize@2`: NFC; lower case; accents stripped (NFD, combining marks dropped); every run of
characters that is not a Unicode letter or number becomes one space; trimmed. Letters of every script
survive, so a name written in Cyrillic, Han or Arabic normalizes to itself rather than to nothing
(`mention-normalize@1` kept ASCII a-z0-9 only and emptied such names). A nonblank name that still
normalizes to nothing (punctuation or symbols only) is reported by its caller as unnormalizable,
never silently dropped. Compatibility forms (full-width letters, ligatures) are NOT folded: DuckDB
has no NFKC, and one rule must give one answer in both engines.
"""

from __future__ import annotations

import re
import unicodedata

NAME_RULE = "name-normalize@2"
_NON_ALNUM = re.compile(r"[\W_]+")


def normalize_name(text: str | None) -> str:
    """Python twin of `normalized_sql` (tests hold them equal on every landed mention text)."""
    raw = text or ""
    if raw.isascii():
        return _NON_ALNUM.sub(" ", raw.lower()).strip()
    folded = unicodedata.normalize("NFD", unicodedata.normalize("NFC", raw).lower())
    stripped = "".join(ch for ch in folded if not unicodedata.combining(ch))
    return _NON_ALNUM.sub(" ", unicodedata.normalize("NFC", stripped)).strip()


def normalized_sql(expr: str) -> str:
    """The same rule as a DuckDB expression over `expr`."""
    return (f"trim(regexp_replace(nfc_normalize(strip_accents(lower(nfc_normalize(COALESCE({expr}, ''))))), "
            "'[^\\p{L}\\p{N}]+', ' ', 'g'))")


# A separate key for cross-registry duplicate checks. Retain the legal form so
# two affiliates with different forms do not collapse to the same stem.
_REGISTRATION_ENDINGS = ((" corporation", " corp"), (" incorporated", " inc"), (" l l c", " llc"))


def registered_key(key: str) -> str:
    """Canonicalize equivalent suffixes of an already normalized legal name."""
    for full, short in _REGISTRATION_ENDINGS:
        if key.endswith(full):
            return key.removesuffix(full) + short
    return key


def registered_sql(expr: str) -> str:
    """SQL twin of registered_key, operating on a normalized name expression."""
    for full, short in _REGISTRATION_ENDINGS:
        expr = f"regexp_replace({expr}, '{full}$', '{short}')"
    return expr
