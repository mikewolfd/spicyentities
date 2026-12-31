"""Wave 3C connector for 40-state, 10-city, and CHORUS state lobbying feeds.

Reads harvested public state/municipal lobbying filings and CHORUS 17-state
Parquet tables from ``lane_g6_state_lobbying`` and ``lane_g7_wave3_deep`` and
emits canonical SpicyEntities lobbying predicates:
- ``state_lobbies_for`` (``state_lobbying_firm`` -> ``state_lobbying_client``)
- ``state_lobbyist_at`` (``state_lobbyist`` -> ``state_lobbying_firm`` / ``state_lobbying_client``)
- ``state_lobbied_bill`` (``state_lobbying_client`` / ``state_lobbying_firm`` -> ``state_legislature``)

Hard governance, mirror-reconciliation, and privacy invariants:
1. **Fail-Closed 25-Row ``.gov`` Spot-Reconciliation Receipt Gate:**
   ANY feed flagged as ``third_party_mirror=true`` (via explicit configuration,
   pin scope/metadata, or known civic-mirror patterns such as OpenAmend MA,
   MS/SD mirrors, Bunkum, or Labordata) is **HARD-REFUSED** with
   ``ThirdPartyMirrorRefusedError`` unless accompanied by a cryptographically
   bound, local, non-symlinked ``GovSpotReconciliationReceipt`` proving:
   - exact ``mirror_sha256 == pin.sha256``,
   - official ``.gov`` / ``.us`` government ``gov_source_url``,
   - ``checked_rows >= 25``, ``matched_rows >= 25``, ``mismatch_count == 0``,
   - at least ``25`` distinct verified ``sample_locators``,
   - ``status == 'verified'``.
2. **Strict Personal Contact PII Stripping:**
   Drops personal residential/permanent addresses, cell/personal phone numbers,
   personal email addresses, SSNs, and DOBs across every state/city feed
   (including MD cell phones, NM permanent addresses/emails/phones, LA/ME
   lobbyist phones/streets, and Chicago/Oakland contact fields). Asserts zero
   email/phone/SSN leakage in emitted Arrow outputs.
3. **Statutory Walls & Upstream Quirk Handling:**
   - Refuses ``52 U.S.C. § 30111(a)(4)`` donor/receipt tables & columns and
     ``5 U.S.C. § 13107`` financial-disclosure tables & columns fail-closed.
   - Drops municipal contribution-typed rows (e.g. Boston ``Type='Contribution'``).
   - Handles verified upstream field quirks such as Louisiana's
     ``RepresenationName`` typo and Maine's leading-whitespace JSONL client names.
   - Refuses remote URIs and symlinked paths via ``connectors._io``.
"""

from __future__ import annotations

import csv
import hashlib
import json
import re
import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import spicy_docs_persons as sdp

from spicyentities.connector_engine import StatutoryWallViolationError
from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    is_hex64,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors._io import (
    clean_text,
    compact_json,
    open_bounded_duckdb,
    parse_date,
    parse_iso_date,
    register_parquet_view,
    table_from_rows,
)
from spicyentities.connectors._wave3c_archives import (
    assert_safe_local_path,
    open_bounded_gzip_text,
)
from spicyentities.connectors._wavec_common import (
    assert_no_forbidden_columns,
    assert_statutory_walls_on_pin,
    has_corporate_or_institutional_marker,
    is_natural_person_or_placeholder_org,
)
from spicyentities.connectors.state_lobbying_and_travel import (
    STATE_LEGISLATURE_OFFICIAL_NAMES,
)
from spicyentities.names import normalize_name

STATE_LOBBYING_40_METHOD_VERSION = "state-lobbying-40-connector@1.1"
STATE_LOBBYING_40_ASSERTER = "state-lobbying:filings"
MIN_SPOT_RECONCILIATION_ROWS = 25
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)
_PARQUET_STREAM_BATCH_ROWS = 10_000


def _ensure_csv_field_size_limit() -> None:
    """Safely raise Python's CSV field-size ceiling to 10 MiB before reading wide CSV fields."""
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        try:
            csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)
        except OverflowError:
            csv.field_size_limit(min(_CSV_FIELD_SIZE_LIMIT, (1 << 31) - 1))

_STATE_CODE_RE = re.compile(r"^[a-z]{2}$")
_SLOB_FIRM_RE = re.compile(r"^slob-firm:[a-z]{2}:[a-z0-9_.-]{1,48}$")
_SLOB_CLIENT_RE = re.compile(r"^slob-client:[a-z]{2}:[a-z0-9_.-]{1,48}$")
_SLOB_PERSON_RE = re.compile(r"^slob-person:[a-z]{2}:[a-z0-9_.-]{1,48}$")
_STATE_LEG_RE = re.compile(r"^state-leg:us-[a-z]{2}$")

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+?1[-.\s]?)?(?:\([2-9]\d{2}\)|[2-9]\d{2})[-.\s]\d{3}[-.\s]\d{4}(?!\d)"
)
_SSN_RE = re.compile(r"(?<!\d)\d{3}-\d{2}-\d{4}(?!\d)")
_STREET_RE = re.compile(
    r"(?i)\b\d{1,6}\s+[A-Za-z0-9.\s]{2,40}\s+"
    r"(?:street|st\.?|avenue|ave\.?|road|rd\.?|boulevard|blvd\.?|drive|dr\.?|lane|ln\.?|court|ct\.?|circle|cir\.?)\b"
)

_THIRD_PARTY_MIRROR_RE = re.compile(
    r"(?i)(?:third_party_mirror|unverified_third_party_mirror|open_civic_mirror|"
    r"openamend|(?:^|[._/-])mirror(?:$|[._/-])|bunkum|labordata|datadesk)"
)

_ENCLAVE_OR_CORPFAM_RE = re.compile(
    r"(?i)(?:corpfam|corp[\s_-]*fam|local_validation|pslf|littlesis|icij|discern|opendatafoundation)"
)

# Personal contact PII columns stripped before record extraction.
PII_CONTACT_COLUMNS: frozenset[str] = frozenset(
    {
        "cell phone",
        "cell_phone",
        "phone",
        "phone_number",
        "lobbyistphone",
        "lobbyist_phone",
        "business_phone",
        "home_phone",
        "personal_phone",
        "email",
        "email_address",
        "lobbyist_email",
        "personal_email",
        "permanent address",
        "permanent_address",
        "residence_address",
        "residential_address",
        "home_address",
        "lobbyiststreet",
        "lobbyist_street",
        "lobbyist_address",
        "street",
        "street_address",
        "address1",
        "address2",
        "dob",
        "date_of_birth",
        "birth_date",
        "ssn",
        "social_security_number",
    }
)

_NON_PERSON_LOBBYIST_TOKENS: frozenset[str] = frozenset(
    {
        "llc",
        "llp",
        "inc",
        "incorporated",
        "corp",
        "corporation",
        "ltd",
        "limited",
        "company",
        "associates",
        "partners",
        "partnership",
        "group",
        "consulting",
        "strategies",
        "solutions",
        "association",
        "foundation",
        "institute",
        "coalition",
        "council",
        "committee",
        "union",
        "chamber",
        "city",
        "county",
        "department",
        "agency",
        "authority",
        "district",
        "pac",
    }
)

_CIVIC_ORG_TOKENS: frozenset[str] = frozenset(
    {
        "association",
        "assn",
        "coalition",
        "committee",
        "council",
        "federation",
        "foundation",
        "institute",
        "league",
        "network",
        "partnership",
        "society",
        "union",
        "chamber",
        "alliance",
        "board",
        "centre",
        "clinic",
        "hospital",
        "health",
        "energy",
        "credit",
        "partners",
        "consulting",
        "strategies",
        "solutions",
        "services",
        "company",
        "telecom",
        "comcast",
        "ymca",
        "aarp",
        "aclu",
        "naacp",
        "afl",
        "seiu",
        "afscme",
    }
)

_STATE_NAME_TO_CODE: Mapping[str, str] = {
    "alabama": "al", "alaska": "ak", "arizona": "az", "arkansas": "ar", "california": "ca",
    "colorado": "co", "connecticut": "ct", "delaware": "de", "district of columbia": "dc",
    "florida": "fl", "georgia": "ga", "hawaii": "hi", "idaho": "id", "illinois": "il",
    "indiana": "in", "iowa": "ia", "kansas": "ks", "kentucky": "ky", "louisiana": "la",
    "maine": "me", "maryland": "md", "massachusetts": "ma", "michigan": "mi", "minnesota": "mn",
    "mississippi": "ms", "missouri": "mo", "montana": "mt", "nebraska": "ne", "nevada": "nv",
    "new hampshire": "nh", "new jersey": "nj", "new mexico": "nm", "new york": "ny",
    "north carolina": "nc", "north dakota": "nd", "ohio": "oh", "oklahoma": "ok", "oregon": "or",
    "pennsylvania": "pa", "rhode island": "ri", "south carolina": "sc", "south dakota": "sd",
    "tennessee": "tn", "texas": "tx", "utah": "ut", "vermont": "vt", "virginia": "va",
    "washington": "wa", "west virginia": "wv", "wisconsin": "wi", "wyoming": "wy",
}
_VALID_US_STATE_CODES: frozenset[str] = frozenset(_STATE_NAME_TO_CODE.values())

_MUNI_KEY_TO_STATE: Mapping[str, str] = {
    "lacity": "ca",
    "la_city": "ca",
    "los_angeles": "ca",
    "oakland": "ca",
    "orlando": "fl",
    "chicago": "il",
    "cookco": "il",
    "boston": "ma",
    "montco": "md",
    "nyc": "ny",
    "austin": "tx",
    "dallas": "tx",
}

_OFFICIAL_GOV_HOST_RE = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*\.gov$"
)
_OFFICIAL_STATE_US_HOST_RE = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*\."
    r"(?:state|leg|sos|ethics|sec|senate|house|assembly)\.[a-z]{2}\.us$"
)


def _require_strict_int(value: object, *, field_name: str, feed_key: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {feed_key!r} refused: {field_name} must be an exact int (no bool/float/str), got {value!r}"
        )
    return value


class ThirdPartyMirrorRefusedError(ValueError):
    """Raised fail-closed when a ``third_party_mirror=true`` feed lacks a verified 25-row ``.gov`` receipt."""


@dataclass(frozen=True, slots=True)
class GovSpotReconciliationReceipt:
    """Verified 25-row ``.gov`` spot-reconciliation receipt required to promote any third-party mirror."""

    feed_key: str
    mirror_sha256: str
    gov_source_url: str
    checked_rows: int
    matched_rows: int
    mismatch_count: int
    sample_locators: tuple[str, ...]
    verified_at: str
    verifier: str
    status: str = "verified"
    notes: str = ""

    def __post_init__(self) -> None:
        fk = self.feed_key if isinstance(self.feed_key, str) else repr(self.feed_key)
        _require_strict_int(self.checked_rows, field_name="checked_rows", feed_key=fk)
        _require_strict_int(self.matched_rows, field_name="matched_rows", feed_key=fk)
        _require_strict_int(self.mismatch_count, field_name="mismatch_count", feed_key=fk)


def _is_official_gov_url(url: str) -> bool:
    if not isinstance(url, str) or not url.strip():
        return False
    parsed = urlparse(url.strip())
    if parsed.scheme.lower() != "https":
        return False
    host = (parsed.hostname or "").lower().rstrip(".")
    if not host:
        return False
    if _OFFICIAL_GOV_HOST_RE.fullmatch(host):
        return True
    if _OFFICIAL_STATE_US_HOST_RE.fullmatch(host):
        return True
    return False


MAX_SPOT_RECONCILIATION_RECEIPT_BYTES = 1 * 1024 * 1024  # 1 MiB fail-closed receipt ceiling


def validate_spot_reconciliation_receipt(
    receipt: GovSpotReconciliationReceipt | Path,
    *,
    expected_mirror_sha256: str | None = None,
    feed_key: str | None = None,
) -> GovSpotReconciliationReceipt:
    """Validate a 25-row ``.gov`` spot-reconciliation receipt fail-closed."""
    obj: GovSpotReconciliationReceipt
    label_key = feed_key if feed_key is not None else "<config>"
    if isinstance(receipt, Path):
        try:
            safe_receipt = assert_safe_local_path(
                receipt,
                label=f"spot_reconciliation_receipt[{label_key}]",
                require_file=True,
            )
            file_size = safe_receipt.stat().st_size
            if file_size > MAX_SPOT_RECONCILIATION_RECEIPT_BYTES:
                raise ThirdPartyMirrorRefusedError(
                    f"Spot-reconciliation receipt for mirror {label_key!r} exceeds "
                    f"{MAX_SPOT_RECONCILIATION_RECEIPT_BYTES} bytes ({file_size} bytes)"
                )
            raw = json.loads(safe_receipt.read_text(encoding="utf-8"))
        except ThirdPartyMirrorRefusedError:
            raise
        except (ValueError, OSError, json.JSONDecodeError, UnicodeDecodeError, RecursionError) as exc:
            raise ThirdPartyMirrorRefusedError(
                f"Invalid or unreadable spot-reconciliation receipt for mirror {label_key!r}: {exc}"
            ) from exc
        if not isinstance(raw, Mapping):
            raise ThirdPartyMirrorRefusedError(
                f"Malformed spot-reconciliation receipt JSON for {label_key!r}"
            )
        sample_locs = raw.get("sample_locators")
        if not isinstance(sample_locs, list) or not all(isinstance(x, str) for x in sample_locs):
            raise ThirdPartyMirrorRefusedError(
                f"Spot-reconciliation receipt for {label_key!r} must include a list of string sample_locators"
            )
        checked_rows = _require_strict_int(
            raw.get("checked_rows"), field_name="checked_rows", feed_key=label_key
        )
        matched_rows = _require_strict_int(
            raw.get("matched_rows"), field_name="matched_rows", feed_key=label_key
        )
        mismatch_count = _require_strict_int(
            raw.get("mismatch_count"), field_name="mismatch_count", feed_key=label_key
        )
        for str_field in ("feed_key", "mirror_sha256", "gov_source_url", "verified_at", "verifier", "status"):
            if not isinstance(raw.get(str_field), str):
                raise ThirdPartyMirrorRefusedError(
                    f"Spot-reconciliation receipt for {label_key!r} requires string {str_field!r}"
                )
        notes_val = raw.get("notes", "")
        if not isinstance(notes_val, str):
            raise ThirdPartyMirrorRefusedError(
                f"Spot-reconciliation receipt for {label_key!r} requires string 'notes'"
            )
        obj = GovSpotReconciliationReceipt(
            feed_key=raw["feed_key"],
            mirror_sha256=raw["mirror_sha256"],
            gov_source_url=raw["gov_source_url"],
            checked_rows=checked_rows,
            matched_rows=matched_rows,
            mismatch_count=mismatch_count,
            sample_locators=tuple(clean_text(x) for x in sample_locs if clean_text(x)),
            verified_at=raw["verified_at"],
            verifier=raw["verifier"],
            status=raw["status"],
            notes=notes_val,
        )
    elif isinstance(receipt, GovSpotReconciliationReceipt):
        obj = receipt
    else:
        raise ThirdPartyMirrorRefusedError(
            f"Unsupported receipt type for mirror {label_key!r}: {type(receipt).__name__}"
        )

    effective_key = feed_key if feed_key is not None else obj.feed_key
    if not isinstance(obj.feed_key, str) or not obj.feed_key.strip() or obj.feed_key != obj.feed_key.strip():
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {effective_key!r} refused: receipt feed_key={obj.feed_key!r} must be a non-empty trimmed string"
        )
    if feed_key is not None and obj.feed_key != feed_key:
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {feed_key!r} refused: receipt feed_key={obj.feed_key!r} does not match {feed_key!r}"
        )
    if obj.status != "verified":
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {effective_key!r} refused: spot-reconciliation receipt status={obj.status!r} != 'verified'"
        )
    if not is_hex64(obj.mirror_sha256):
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {effective_key!r} refused: receipt mirror_sha256={obj.mirror_sha256!r} is not a 64-hex SHA-256"
        )
    if expected_mirror_sha256 is not None and obj.mirror_sha256 != expected_mirror_sha256:
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {effective_key!r} refused: receipt mirror_sha256={obj.mirror_sha256!r} "
            f"does not match pinned SHA-256 {expected_mirror_sha256!r}"
        )
    if not _is_official_gov_url(obj.gov_source_url):
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {effective_key!r} refused: gov_source_url={obj.gov_source_url!r} is not an official https .gov/.state.*.us URL"
        )
    if obj.checked_rows < MIN_SPOT_RECONCILIATION_ROWS:
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {effective_key!r} refused: checked_rows={obj.checked_rows} < required {MIN_SPOT_RECONCILIATION_ROWS}"
        )
    if obj.matched_rows < MIN_SPOT_RECONCILIATION_ROWS or obj.matched_rows != obj.checked_rows:
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {effective_key!r} refused: matched_rows={obj.matched_rows} must equal checked_rows={obj.checked_rows} (>= {MIN_SPOT_RECONCILIATION_ROWS})"
        )
    if obj.mismatch_count != 0:
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {effective_key!r} refused: mismatch_count={obj.mismatch_count} != 0"
        )
    normalized_locators = tuple(
        clean_text(loc) for loc in obj.sample_locators if isinstance(loc, str) and clean_text(loc)
    )
    distinct_locators = set(normalized_locators)
    if len(distinct_locators) < MIN_SPOT_RECONCILIATION_ROWS:
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {effective_key!r} refused: only {len(distinct_locators)} distinct sample_locators "
            f"(required >= {MIN_SPOT_RECONCILIATION_ROWS})"
        )
    if not isinstance(obj.verifier, str) or not obj.verifier.strip():
        raise ThirdPartyMirrorRefusedError(f"Mirror {effective_key!r} refused: missing verifier")
    try:
        ts = datetime.fromisoformat(obj.verified_at.replace("Z", "+00:00"))
        if ts.tzinfo is None:
            raise ValueError("missing timezone")
    except (ValueError, AttributeError) as exc:
        raise ThirdPartyMirrorRefusedError(
            f"Mirror {effective_key!r} refused: invalid verified_at ISO-8601 UTC timestamp {obj.verified_at!r}"
        ) from exc
    if normalized_locators != obj.sample_locators:
        obj = GovSpotReconciliationReceipt(
            feed_key=obj.feed_key,
            mirror_sha256=obj.mirror_sha256,
            gov_source_url=obj.gov_source_url,
            checked_rows=obj.checked_rows,
            matched_rows=obj.matched_rows,
            mismatch_count=obj.mismatch_count,
            sample_locators=normalized_locators,
            verified_at=obj.verified_at,
            verifier=obj.verifier,
            status=obj.status,
            notes=obj.notes,
        )
    return obj


def _is_third_party_mirror_pin(
    pin_key: str,
    pin: ConnectorInputPin,
    *,
    explicit_mirror_pins: frozenset[str],
    mirror_flags_by_sha256: Mapping[str, bool],
) -> bool:
    if pin_key in explicit_mirror_pins:
        return True
    if mirror_flags_by_sha256.get(pin.sha256, False):
        return True
    for probe in (pin_key, pin.system, pin.scope, str(pin.path), pin.source_url or ""):
        if _THIRD_PARTY_MIRROR_RE.search(probe):
            return True
    return False


def _scrub_contact_pii(value: object, *, max_len: int = 200) -> str:
    text = clean_text(value)
    if not text:
        return ""
    text = _EMAIL_RE.sub("", text)
    text = _PHONE_RE.sub("", text)
    text = _SSN_RE.sub("", text)
    text = _STREET_RE.sub("", text)
    return clean_text(text).strip(" ,;|-:")[:max_len]


def _normalize_state_code(value: object, *, fallback_key: str = "") -> str | None:
    raw = clean_text(value).lower()
    if raw.startswith(("us-", "us_")) and len(raw) == 5:
        raw = raw[3:]
    if raw in _VALID_US_STATE_CODES:
        return raw
    if raw in _STATE_NAME_TO_CODE:
        return _STATE_NAME_TO_CODE[raw]
    # Try inferring from pin key or filename (e.g. "state_lobbying_feed:la", "MUNI_CA_LACITY", "us_md")
    fk = fallback_key.lower()
    for muni, st in _MUNI_KEY_TO_STATE.items():
        if muni in fk:
            return st
    for m in re.finditer(r"(?:^|[:/_-])(?:us[_-])?([a-z]{2})(?=$|[:/_.-])", fk):
        cand = m.group(1)
        if cand in _VALID_US_STATE_CODES:
            return cand
    return None


def _stable_slob_id(prefix: str, state_code: str, norm_key: str) -> str:
    digest = hashlib.sha256(f"{state_code}|{norm_key}".encode("utf-8")).hexdigest()[:16]
    slug = re.sub(r"[^a-z0-9]+", "-", norm_key).strip("-")[:20]
    ident = f"{prefix}:{state_code}:{slug}-{digest}" if slug else f"{prefix}:{state_code}:{digest}"
    return ident[: 12 + len(prefix) + 48] if len(ident.split(":")[-1]) > 48 else ident


def _is_valid_lobbying_org(raw_name: object, *, lobbyist_name: str = "") -> bool:
    cleaned = _scrub_contact_pii(raw_name)
    if not cleaned or len(cleaned) < 2 or is_natural_person_or_placeholder_org(cleaned):
        return False
    norm = normalize_name(cleaned)
    if not norm or norm.isdigit() or len(norm) < 2:
        return False
    if lobbyist_name and norm == normalize_name(lobbyist_name):
        return False
    reason = sdp.non_person_reason(cleaned)
    if reason in {"placeholder", "error_marker", "empty_or_non_alpha", "empty", "calendar_date", "contact_or_url"}:
        return False
    if has_corporate_or_institutional_marker(cleaned) or reason == "organization":
        return True
    toks = set(norm.split())
    if toks & _CIVIC_ORG_TOKENS:
        return True
    # The person filter above already rejects joint names such as "John & Mary Smith".
    return (
        len(toks) >= 2
        and reason in (None, "organization_or_multi_entity")
        and any(ch.isdigit() or ch in "&/" for ch in cleaned)
    )


def _is_valid_lobbyist_person(raw_name: object) -> bool:
    cleaned = _scrub_contact_pii(raw_name)
    if not cleaned or len(cleaned) < 3 or _EMAIL_RE.search(cleaned):
        return False
    norm = normalize_name(cleaned)
    if not norm or norm.isdigit():
        return False
    toks = norm.split()
    if len(toks) < 2 or len(toks) > 6:
        return False
    if set(toks) & _NON_PERSON_LOBBYIST_TOKENS:
        return False
    if has_corporate_or_institutional_marker(cleaned):
        return False
    return not sdp.is_non_person_or_error_name(cleaned)


_NORMALIZED_PII_COLUMNS: frozenset[str] = frozenset(
    re.sub(r"[\s-]+", "_", col.lower()) for col in PII_CONTACT_COLUMNS
)


def _normalize_col_key(raw_key: object) -> str:
    return re.sub(r"[\s-]+", "_", clean_text(raw_key).lower())


def _is_pii_column_name(raw_key: object) -> bool:
    kl = clean_text(raw_key).lower()
    kn = _normalize_col_key(raw_key)
    if kl in PII_CONTACT_COLUMNS or kn in _NORMALIZED_PII_COLUMNS:
        return True
    return any(
        tok in kn
        for tok in ("phone", "email", "residence", "residential", "home_addr", "permanent_addr", "ssn", "dob")
    )


def _strip_pii_columns(record: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in record.items():
        if k is None:
            continue
        if _is_pii_column_name(k):
            continue
        out[clean_text(k).lower()] = v
    return out


def _check_lob_columns(view_name: str, cols: list[str]) -> None:
    """Enforce 52 U.S.C. & 5 U.S.C. disclosure column walls while stripping raw state contact PII columns."""
    cleaned = {
        clean_text(c).lower()
        for c in cols
        if clean_text(c) and not _is_pii_column_name(c)
    }
    assert_no_forbidden_columns(
        cleaned,
        connector_name="state_lobbying_40",
        view_name=view_name,
    )


def _iter_lobbying_records(
    pin_key: str,
    pin: ConnectorInputPin,
    *,
    max_rows: int | None = None,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Stream PII-stripped records from CSV, CSV.GZ, JSONL(.GZ), JSON(.GZ), or Parquet."""
    p = Path(pin.path)
    nl = p.name.lower()
    emitted = 0

    if nl.endswith(".parquet"):
        con = open_bounded_duckdb(preserve_insertion_order=True)
        try:
            register_parquet_view(con, "lob_pq", p, reject_symlinks=True, require_file=True)
            cols = [str(r[0]) for r in con.execute("DESCRIBE lob_pq").fetchall()]
            _check_lob_columns(pin_key, cols)
            sql = "SELECT * FROM lob_pq" + (f" LIMIT {int(max_rows)}" if max_rows is not None else "")
            reader = con.execute(sql).to_arrow_reader(batch_size=_PARQUET_STREAM_BATCH_ROWS)
            idx = 0
            try:
                for batch in reader:
                    for row in batch.to_pylist():
                        idx += 1
                        yield f"parquet:row={idx}", _strip_pii_columns(row)
            finally:
                reader.close()
        finally:
            con.close()
        return

    if nl.endswith((".jsonl", ".jsonl.gz")):
        fh_ctx = open_bounded_gzip_text(p, encoding="utf-8") if nl.endswith(".gz") else p.open("rt", encoding="utf-8", errors="replace")
        seen_keys: set[str] = set()
        with fh_ctx as fh:
            for idx, line in enumerate(fh, start=1):
                if max_rows is not None and emitted >= max_rows:
                    return
                ls = line.strip()
                if not ls:
                    continue
                obj = json.loads(ls)
                if isinstance(obj, dict):
                    unseen = [str(k) for k in obj.keys() if clean_text(k).lower() not in seen_keys]
                    if unseen:
                        _check_lob_columns(pin_key, unseen)
                        seen_keys.update(clean_text(k).lower() for k in unseen)
                    emitted += 1
                    yield f"jsonl:line={idx}", _strip_pii_columns(obj)
        return

    if nl.endswith((".json", ".json.gz")):
        fh_ctx = open_bounded_gzip_text(p, encoding="utf-8") if nl.endswith(".gz") else p.open("rt", encoding="utf-8", errors="replace")
        with fh_ctx as fh:
            payload = json.load(fh)
        items = payload if isinstance(payload, list) else [payload] if isinstance(payload, dict) else []
        seen_keys = set()
        for idx, obj in enumerate(items, start=1):
            if max_rows is not None and emitted >= max_rows:
                return
            if isinstance(obj, dict):
                unseen = [str(k) for k in obj.keys() if clean_text(k).lower() not in seen_keys]
                if unseen:
                    _check_lob_columns(pin_key, unseen)
                    seen_keys.update(clean_text(k).lower() for k in unseen)
                emitted += 1
                yield f"json:item={idx}", _strip_pii_columns(obj)
        return

    _ensure_csv_field_size_limit()
    fh_ctx = open_bounded_gzip_text(p, encoding="utf-8-sig") if nl.endswith(".gz") else p.open("rt", encoding="utf-8-sig", errors="replace", newline="")
    with fh_ctx as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames:
            _check_lob_columns(pin_key, [clean_text(c) for c in reader.fieldnames])
        for idx, row in enumerate(reader, start=2):
            if max_rows is not None and emitted >= max_rows:
                return
            emitted += 1
            yield f"csv:line={idx}", _strip_pii_columns(row)


def _extract_names_and_bill(
    rec: Mapping[str, Any],
    *,
    pin_key: str,
    as_of: date,
) -> tuple[str | None, str, str, str, str, date, str] | None:
    """Normalize a state/city/CHORUS lobbying record to ``(state, firm, client, lobbyist, bill, vfrom, vbasis)``."""
    def _g(*keys: str) -> str:
        for k in keys:
            val = rec.get(k)
            if val is not None:
                s = clean_text(val)
                if s:
                    return s
        return ""

    # Drop municipal/state political contribution rows (e.g. Boston Type='Contribution')
    rec_type = _g("type", "record_type", "filing_type").lower()
    if "contribution" in rec_type or "donor" in rec_type:
        return None

    st = _normalize_state_code(
        _g("state", "state_code", "statecode", "lobbyiststate", "jurisdiction"),
        fallback_key=pin_key,
    )
    if st is None or not _STATE_CODE_RE.fullmatch(st):
        return None

    # Lobbyist person name (supporting First+Last split columns & combined columns)
    lob_name = _g(
        "lobbyist_name",
        "lobbyistname",
        "lobbyist_rep_name",
        "primarylobbyistname",
        "lobbyist",
        "rep_name",
    )
    if not lob_name:
        lf = _g("lobbyist_first_name", "lobbyistfirstname", "lobbyist first name", "first_name")
        ll = _g("lobbyist_last_name", "lobbyistlastname", "lobbyist last name", "last_name")
        if lf and ll:
            lob_name = f"{lf} {ll}"
    lob_name = _scrub_contact_pii(lob_name, max_len=140)

    # Lobbying firm / employer name
    firm_name = _scrub_contact_pii(
        _g(
            "lobbyist_firm_name",
            "lobbying firm",
            "lobbying_firm",
            "firm_name",
            "firmname",
            "employer_name",
            "employer",
        ),
        max_len=180,
    )

    # Client / principal name (including Louisiana upstream typo 'represenationname'!)
    client_name = _g(
        "client_name",
        "clientname",
        "clientregistrationname",
        "principal_name",
        "represenationname",
        "representationname",
        "organization_name",
        "client",
    )
    if not client_name:
        cf = _g("client first name", "client_first_name")
        cl = _g("client last name", "client_last_name")
        client_name = clean_text(f"{cf} {cl}")
    client_name = _scrub_contact_pii(client_name, max_len=180)

    bill_ref = _scrub_contact_pii(
        _g("state_unified_bill_id", "billorissue", "bill_number", "legiscan_bill", "bill_id", "docket_number"),
        max_len=100,
    )
    if not any((firm_name, client_name, lob_name)):
        return None

    # Parse date or reporting year
    raw_date = _g(
        "start_date",
        "date representation began",
        "date registered",
        "submitteddate",
        "filing_date",
        "date",
    )
    parsed_d = parse_iso_date(raw_date, min_year=1950, max_year=2100)
    if parsed_d is None:
        parsed_d = parse_date(
            raw_date,
            min_date=date(1950, 1, 1),
            max_date=date(2100, 12, 31),
        )
    if parsed_d is not None:
        vfrom, vbasis = parsed_d, "stated"
    else:
        yr_raw = _g("year", "registration year", "lobbyingyear", "report period")
        ym = re.search(r"\b((?:19|20)\d{2})\b", yr_raw)
        if ym:
            vfrom, vbasis = date(int(ym.group(1)), 1, 1), "filing_period"
        else:
            vfrom, vbasis = as_of, "observed_span"

    return (st, firm_name, client_name, lob_name, bill_ref, vfrom, vbasis)


def _probe_existing_state_legislatures(base_tables: Mapping[str, Path]) -> set[str]:
    """Return existing active/inactive publishable ``state-leg:us-<st>`` identifiers in ``base_tables``."""
    ids_path = base_tables.get("linked/entity-identifiers")
    orgs_path = base_tables.get("linked/organizations")
    redir_path = base_tables.get("linked/entity-redirects")
    if not ids_path or not Path(ids_path).is_file():
        return set()

    existing: set[str] = set()
    con = open_bounded_duckdb()
    try:
        register_parquet_view(con, "b_ids", Path(ids_path), reject_symlinks=True, require_file=True)
        id_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE b_ids").fetchall()}
        id_aud_filter = "AND i.audience = 'publishable'" if "audience" in id_cols else ""
        has_redir = bool(redir_path and Path(redir_path).is_file())
        if has_redir:
            assert redir_path is not None
            register_parquet_view(con, "b_redir", Path(redir_path), reject_symlinks=True, require_file=True)
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            res_org = "COALESCE(r.current_id, i.org_id)"
            not_superseded = (
                "AND NOT EXISTS (SELECT 1 FROM b_redir AS r2 WHERE r2.superseded_id = o.org_id)"
            )
        else:
            redir_join = ""
            res_org = "i.org_id"
            not_superseded = ""

        if orgs_path and Path(orgs_path).is_file():
            register_parquet_view(con, "b_orgs", Path(orgs_path), reject_symlinks=True, require_file=True)
            sql = f"""
                SELECT DISTINCT i.source_identifier
                FROM b_ids AS i
                {redir_join}
                JOIN b_orgs AS o ON o.org_id = {res_org}
                WHERE i.entity_kind = 'organization'
                  AND i.org_id IS NOT NULL
                  AND i.source_system = 'state_legislature'
                  {id_aud_filter}
                  AND o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
                  {not_superseded}
            """
        else:
            sql = f"""
                SELECT DISTINCT i.source_identifier
                FROM b_ids AS i
                WHERE i.entity_kind = 'organization'
                  AND i.org_id IS NOT NULL
                  AND i.source_system = 'state_legislature'
                  {id_aud_filter}
            """
        cur = con.execute(sql)
        while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
            for (ident,) in batch:
                if ident:
                    existing.add(str(ident))
    finally:
        con.close()
    return existing


@dataclass(frozen=True, slots=True)
class StateLobbying40Connector:
    """Declarative Wave 3C connector for 40-state, 10-city, and CHORUS lobbying feeds."""

    name: str = "state_lobbying_40"
    version: str = "3c.1.1"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Reads 40-state, 10-city, and CHORUS state lobbying feeds; strips all personal "
                "contact PII (phones, emails, residential addresses); drops contribution rows; "
                "and hard-refuses any third_party_mirror=true feed lacking a verified 25-row "
                ".gov spot-reconciliation receipt."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-cx9r",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3c/state-lobbying-40.md",
            original_path="lane_g6_state_lobbying/multi_state_chorus/chorus_clients.parquet",
            original_sha256="75cf762ff7a814c343d20a80fadb549f1ac7c6e26538c0bacbac9a9a18920a93",
            locator_or_page="lane_g6_state_lobbying/{multi_state_chorus,municipal_lobbying,state_lobbying}#bounded-sample",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3c/images/02_state_lobbying_40_raw.png",
            sample_limits=(
                "Bounded raw visual review across CHORUS Parquets, state portals (MD, LA, ME), "
                "municipal portals (LA City, Chicago), and explicit refusal audit on MA/MS/SD mirrors."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#state-lobbying-40"
    identifier_systems: tuple[str, ...] = (
        "state_lobbying_firm",
        "state_lobbying_client",
        "state_lobbyist",
        "state_legislature",
        "state_charter",
        "sam",
        "sec",
        "ocd_organization",
    )
    relationship_types: tuple[str, ...] = (
        "state_lobbies_for",
        "state_lobbyist_at",
        "state_lobbied_bill",
    )
    asserters: tuple[str, ...] = (STATE_LOBBYING_40_ASSERTER,)

    mirror_pin_keys: frozenset[str] = field(default_factory=frozenset)
    mirror_flags_by_sha256: Mapping[str, bool] = field(default_factory=dict)
    mirror_reconciliation_receipts: Mapping[str, GovSpotReconciliationReceipt | Path] = field(
        default_factory=dict
    )
    max_rows_per_pin: int | None = None

    def __post_init__(self) -> None:
        if (
            not isinstance(self.mirror_pin_keys, frozenset)
            or not all(isinstance(k, str) and k.strip() and k == k.strip() for k in self.mirror_pin_keys)
        ):
            raise ValueError(
                "StateLobbying40Connector.mirror_pin_keys must be a frozenset of non-empty trimmed strings"
            )
        if not isinstance(self.mirror_flags_by_sha256, Mapping) or not all(
            isinstance(k, str) and is_hex64(k) and isinstance(v, bool)
            for k, v in self.mirror_flags_by_sha256.items()
        ):
            raise ValueError(
                "StateLobbying40Connector.mirror_flags_by_sha256 must map lowercase 64-hex SHA-256 strings to bool"
            )
        if not isinstance(self.mirror_reconciliation_receipts, Mapping) or not all(
            isinstance(k, str)
            and k.strip()
            and k == k.strip()
            and isinstance(v, (GovSpotReconciliationReceipt, Path))
            for k, v in self.mirror_reconciliation_receipts.items()
        ):
            raise ValueError(
                "StateLobbying40Connector.mirror_reconciliation_receipts must map non-empty trimmed strings "
                "to GovSpotReconciliationReceipt or Path"
            )
        if self.max_rows_per_pin is not None and (
            isinstance(self.max_rows_per_pin, bool)
            or not isinstance(self.max_rows_per_pin, int)
            or self.max_rows_per_pin < 0
        ):
            raise ValueError("StateLobbying40Connector.max_rows_per_pin must be a non-negative int or None")

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract canonical state lobbying entities and edges while enforcing mirror & PII walls."""
        if not ctx.input_pins:
            raise ValueError("StateLobbying40Connector requires at least one lobbying pin in ctx.input_pins")

        used_pins: list[ConnectorInputPin] = []
        verified_receipts: dict[str, GovSpotReconciliationReceipt] = {}

        # Fail-closed validation pass BEFORE reading any rows.
        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            p = assert_safe_local_path(pin.path, label=f"state_lobbying_40[{pin_key}]")
            for probe in (pin_key, pin.system, pin.scope, str(p), str(p.resolve())):
                if _ENCLAVE_OR_CORPFAM_RE.search(probe):
                    raise ValueError(
                        f"StateLobbying40Connector refused enclave/CorpFam input {pin_key!r}: {probe!r}"
                    )
            assert_statutory_walls_on_pin(pin_key, pin, connector_name="state_lobbying_40")
            verify_input_pin(pin)

            if _is_third_party_mirror_pin(
                pin_key,
                pin,
                explicit_mirror_pins=self.mirror_pin_keys,
                mirror_flags_by_sha256=self.mirror_flags_by_sha256,
            ):
                receipt = self.mirror_reconciliation_receipts.get(
                    pin_key
                ) or self.mirror_reconciliation_receipts.get(pin.sha256)
                if receipt is None:
                    raise ThirdPartyMirrorRefusedError(
                        f"Refused third_party_mirror feed {pin_key!r} (sha256={pin.sha256}): "
                        f"missing verified {MIN_SPOT_RECONCILIATION_ROWS}-row .gov spot-reconciliation receipt"
                    )
                verified_receipts[pin_key] = validate_spot_reconciliation_receipt(
                    receipt,
                    expected_mirror_sha256=pin.sha256,
                    feed_key=pin_key,
                )
            used_pins.append(pin)

        existing_state_legs = _probe_existing_state_legislatures(ctx.base_tables)
        obs_by_key: dict[str, dict[str, Any]] = {}
        rel_agg: dict[tuple[str, str, str, str, str, date], dict[str, Any]] = {}

        def _ensure_obs(
            *,
            entity_kind: str,
            anchor_system: str,
            anchor_identifier: str,
            canonical_name: str,
            role_or_kind: str,
            state_upper: str,
            source_sha256: str,
            ev_locator: str,
        ) -> None:
            if not ctx.allow_tier2_mint:
                return
            obs_key = f"state_lob40:{anchor_system}:{anchor_identifier}"
            if obs_key in obs_by_key:
                return
            obs_by_key[obs_key] = {
                "obs_key": obs_key,
                "entity_kind": entity_kind,
                "anchor_system": anchor_system,
                "anchor_identifier": anchor_identifier,
                "canonical_name": canonical_name,
                "normalized_name": normalize_name(canonical_name) or canonical_name.lower(),
                "role_or_kind": role_or_kind,
                "parent_anchor_system": None,
                "parent_anchor_identifier": None,
                "state": state_upper,
                "country": "US",
                "birth_year": None,
                "status": "active",
                "audience": "publishable",
                "mint_tier": "tier2_ref",
                "source_sha256": source_sha256,
                "evidence_locator": ev_locator,
            }

        def _add_rel(
            *,
            rel_type: str,
            subj_kind: str,
            subj_sys: str,
            subj_id: str,
            obj_kind: str,
            obj_sys: str,
            obj_id: str,
            vfrom: date,
            vbasis: str,
            role_detail: str,
            ev_locator: str,
            source_sha256: str,
        ) -> None:
            if subj_sys == obj_sys and subj_id == obj_id:
                return
            ep_key = (rel_type, subj_sys, subj_id, obj_sys, obj_id, vfrom)
            existing = rel_agg.get(ep_key)
            if existing is None:
                rel_agg[ep_key] = {
                    "relationship_type": rel_type,
                    "subject_kind": subj_kind,
                    "subject_system": subj_sys,
                    "subject_identifier": subj_id,
                    "subject_mention_text": None,
                    "object_kind": obj_kind,
                    "object_system": obj_sys,
                    "object_identifier": obj_id,
                    "object_mention_text": None,
                    "valid_from": vfrom,
                    "valid_through": None,
                    "validity_basis": vbasis,
                    "first_observed_on": vfrom,
                    "last_observed_on": vfrom,
                    "observation_count": 1,
                    "role_detail": role_detail,
                    "asserted_by": STATE_LOBBYING_40_ASSERTER,
                    "method_version": STATE_LOBBYING_40_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": source_sha256,
                }
            else:
                existing["observation_count"] += 1

        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            receipt_obj = verified_receipts.get(pin_key)

            for row_loc, rec in _iter_lobbying_records(pin_key, pin, max_rows=self.max_rows_per_pin):
                parsed = _extract_names_and_bill(rec, pin_key=pin_key, as_of=ctx.as_of)
                if parsed is None:
                    continue
                st, firm_name, client_name, lob_name, bill_ref, vfrom, vbasis = parsed
                assert st is not None
                st_upper = st.upper()

                loc_payload: dict[str, Any] = {
                    "feed": pin_key,
                    "row": row_loc,
                    "state": st_upper,
                }
                if bill_ref:
                    loc_payload["bill"] = bill_ref
                if receipt_obj is not None:
                    loc_payload["mirror_verified_rows"] = receipt_obj.matched_rows
                    loc_payload["gov_reconciliation_url"] = receipt_obj.gov_source_url
                ev_locator = f"spicy-regs:state_lobbying@sha256:{pin.sha256}#{compact_json(loc_payload)}"

                firm_id: str | None = None
                if firm_name and _is_valid_lobbying_org(firm_name, lobbyist_name=lob_name):
                    firm_norm = normalize_name(firm_name)
                    cand_firm_id = _stable_slob_id("slob-firm", st, firm_norm)
                    if _SLOB_FIRM_RE.fullmatch(cand_firm_id):
                        firm_id = cand_firm_id
                        _ensure_obs(
                            entity_kind="organization",
                            anchor_system="state_lobbying_firm",
                            anchor_identifier=firm_id,
                            canonical_name=firm_name,
                            role_or_kind="state_lobbying_firm",
                            state_upper=st_upper,
                            source_sha256=pin.sha256,
                            ev_locator=ev_locator,
                        )

                client_id: str | None = None
                if client_name and _is_valid_lobbying_org(client_name, lobbyist_name=lob_name):
                    client_norm = normalize_name(client_name)
                    cand_client_id = _stable_slob_id("slob-client", st, client_norm)
                    if _SLOB_CLIENT_RE.fullmatch(cand_client_id):
                        client_id = cand_client_id
                        _ensure_obs(
                            entity_kind="organization",
                            anchor_system="state_lobbying_client",
                            anchor_identifier=client_id,
                            canonical_name=client_name,
                            role_or_kind="state_lobbying_client",
                            state_upper=st_upper,
                            source_sha256=pin.sha256,
                            ev_locator=ev_locator,
                        )

                # Suppress self-lobbying firm == client duplicates
                if firm_id is not None and client_id is not None:
                    if normalize_name(firm_name) != normalize_name(client_name):
                        _add_rel(
                            rel_type="state_lobbies_for",
                            subj_kind="organization",
                            subj_sys="state_lobbying_firm",
                            subj_id=firm_id,
                            obj_kind="organization",
                            obj_sys="state_lobbying_client",
                            obj_id=client_id,
                            vfrom=vfrom,
                            vbasis=vbasis,
                            role_detail=f"state={st_upper};feed={pin_key}",
                            ev_locator=ev_locator,
                            source_sha256=pin.sha256,
                        )

                if lob_name and _is_valid_lobbyist_person(lob_name):
                    lob_norm = normalize_name(lob_name)
                    lob_id = _stable_slob_id("slob-person", st, lob_norm)
                    if _SLOB_PERSON_RE.fullmatch(lob_id):
                        target_sys: str | None = None
                        target_id: str | None = None
                        if firm_id is not None:
                            target_sys, target_id = "state_lobbying_firm", firm_id
                        elif client_id is not None:
                            target_sys, target_id = "state_lobbying_client", client_id
                        if target_sys is not None and target_id is not None:
                            _ensure_obs(
                                entity_kind="person",
                                anchor_system="state_lobbyist",
                                anchor_identifier=lob_id,
                                canonical_name=lob_name,
                                role_or_kind="lobbyist",
                                state_upper=st_upper,
                                source_sha256=pin.sha256,
                                ev_locator=ev_locator,
                            )
                            _add_rel(
                                rel_type="state_lobbyist_at",
                                subj_kind="person",
                                subj_sys="state_lobbyist",
                                subj_id=lob_id,
                                obj_kind="organization",
                                obj_sys=target_sys,
                                obj_id=target_id,
                                vfrom=vfrom,
                                vbasis=vbasis,
                                role_detail=f"state={st_upper};feed={pin_key}",
                                ev_locator=ev_locator,
                                source_sha256=pin.sha256,
                            )

                if bill_ref and (client_id is not None or firm_id is not None):
                    leg_id = f"state-leg:us-{st}"
                    if _STATE_LEG_RE.fullmatch(leg_id):
                        if leg_id not in existing_state_legs:
                            leg_name = STATE_LEGISLATURE_OFFICIAL_NAMES.get(
                                st_upper, f"{st_upper} State Legislature"
                            )
                            _ensure_obs(
                                entity_kind="organization",
                                anchor_system="state_legislature",
                                anchor_identifier=leg_id,
                                canonical_name=leg_name,
                                role_or_kind="state_legislative_body",
                                state_upper=st_upper,
                                source_sha256=pin.sha256,
                                ev_locator=ev_locator,
                            )
                        actor_sys = "state_lobbying_client" if client_id is not None else "state_lobbying_firm"
                        actor_id = client_id if client_id is not None else firm_id
                        assert actor_id is not None
                        _add_rel(
                            rel_type="state_lobbied_bill",
                            subj_kind="organization",
                            subj_sys=actor_sys,
                            subj_id=actor_id,
                            obj_kind="organization",
                            obj_sys="state_legislature",
                            obj_id=leg_id,
                            vfrom=vfrom,
                            vbasis=vbasis,
                            role_detail=f"state={st_upper};bill={bill_ref}",
                            ev_locator=ev_locator,
                            source_sha256=pin.sha256,
                        )

        obs_rows = [obs_by_key[k] for k in sorted(obs_by_key)]
        rel_rows = [rel_agg[k] for k in sorted(rel_agg)]

        # Final fail-closed PII scrub verification on all emitted strings.
        for row in obs_rows:
            for col in ("canonical_name", "evidence_locator"):
                val = str(row.get(col) or "")
                if _EMAIL_RE.search(val) or _PHONE_RE.search(val) or _SSN_RE.search(val):
                    raise StatutoryWallViolationError(
                        f"Personal contact PII leaked into {self.name}.entity_obs.{col}: {val!r}"
                    )
        for row in rel_rows:
            for col in ("role_detail", "evidence_locator"):
                val = str(row.get(col) or "")
                if _EMAIL_RE.search(val) or _PHONE_RE.search(val) or _SSN_RE.search(val):
                    raise StatutoryWallViolationError(
                        f"Personal contact PII leaked into {self.name}.rel_claim.{col}: {val!r}"
                    )

        output = ConnectorOutput(
            entity_obs=table_from_rows(obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=tuple(used_pins),
        )
        for label, tbl, schema in (
            ("entity_obs", output.entity_obs, ENTITY_OBS_SCHEMA),
            ("id_claim", output.id_claim, ID_CLAIM_SCHEMA),
            ("rel_claim", output.rel_claim, REL_CLAIM_SCHEMA),
            ("label_claim", output.label_claim, LABEL_CLAIM_SCHEMA),
            ("judgement_or_queue", output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA),
        ):
            validate_arrow_table_schema(tbl, schema, label=f"{self.name}.{label}")
        return output


__all__ = [
    "MAX_SPOT_RECONCILIATION_RECEIPT_BYTES",
    "MIN_SPOT_RECONCILIATION_ROWS",
    "PII_CONTACT_COLUMNS",
    "STATE_LOBBYING_40_ASSERTER",
    "STATE_LOBBYING_40_METHOD_VERSION",
    "GovSpotReconciliationReceipt",
    "StateLobbying40Connector",
    "ThirdPartyMirrorRefusedError",
    "validate_spot_reconciliation_receipt",
]
