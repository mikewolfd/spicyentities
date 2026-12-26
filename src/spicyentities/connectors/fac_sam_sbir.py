"""Declarative Wave 3A connector for FAC, SAM V2, SBIR/STTR, and optional CMS PECOS/AHRQ org-only supplement.

Hard privacy, PII-stripping, and parsing invariants enforced fail-closed:
1. **FAC (`fac_2025/2026_ay_general.csv.gz`)**:
   - Explicitly strips all **12** certifier & contact PII columns
     (``auditee_certify_name``, ``auditee_certify_title``, ``auditee_contact_name``,
     ``auditee_contact_title``, ``auditee_email``, ``auditee_phone``,
     ``auditor_certify_name``, ``auditor_certify_title``, ``auditor_contact_name``,
     ``auditor_contact_title``, ``auditor_email``, ``auditor_phone``).
   - Preserves ``sam`` (UEI) anchor & non-primary ``ein`` attribute (ZERO EIN-only merges!).
   - Filters ``is_public == 't'`` and ``resubmission_status == 'most_recent'``, drops
     self-audits, and holds multi-EIN / multi-UEI rows in ``review_queue`` (``fac-multi-id-held``).
2. **SAM V2 (`sam_public_utf8_monthly_v2_*.zip` / `.dat`)**:
   - Parses pipe-delimited rows strictly with ``line.rstrip('\\r\\n').split('|')`` —
     **NEVER** ``csv.reader`` (unescaped quotes inside legal names break ``csv.reader``).
   - Explicitly strips ALL **66** POC columns ``46..111`` (inclusive).
   - Filters out sole proprietorships (``ENTITY STRUCTURE == '2J'`` or sole-prop markers).
   - Emits ``cage`` strictly as a non-primary ``NON_MERGE_KEY_SYSTEMS`` ``id_claim``.
3. **SBIR/STTR (`sbir_sttr_award_data_no_abstract.csv.gz`)**:
   - Explicitly strips all **10** PI & contact PII columns
     (``Contact Name``, ``Contact Title``, ``Contact Phone``, ``Contact Email``,
     ``PI Name``, ``PI Title``, ``PI Phone``, ``PI Email``, ``RI POC Name``, ``RI POC Phone``).
   - Emits ``duns`` strictly as a non-primary ``NON_MERGE_KEY_SYSTEMS`` ``id_claim``
     anchored on ``sam`` (UEI).
4. **Optional CMS PECOS + AHRQ Org-Only Supplement**:
   - Filters strictly to ``TYPE - OWNER == 'O'`` (100% of ``'I'`` individuals dropped),
     explicitly stripping ``FIRST NAME - OWNER``, ``MIDDLE NAME - OWNER``,
     ``LAST NAME - OWNER``, and ``TITLE - OWNER``.
   - Holds SNF ``TRUST OR TRUSTEE - OWNER == 'Y'`` strictly ``internal_evidence_only``!
   - Emits ``cms_pac_id`` (10-digit zero-padded, never ``0000000000``), ``cms_ccn``
     strictly as non-primary ``NON_MERGE_KEY_SYSTEMS`` attribute (never merged on CCN),
     and ``cms_direct_owner_of`` / ``cms_indirect_owner_of`` / ``cms_managing_control_of``.
"""

from __future__ import annotations

import csv
import gzip
import io
import re
import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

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
from spicyentities.connectors._wave3a_zip import (
    DEFAULT_MAX_STREAM_MEMBER_BYTES,
    DEFAULT_MAX_TOTAL_BYTES,
    open_bounded_zip_member,
    open_safe_zip,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

FAC_SAM_SBIR_METHOD_VERSION = "fac-sam-sbir-connector@1.0"
FAC_SAM_SBIR_ACTOR = "connector:fac-sam-sbir"
CMS_PECOS_ASSERTER = "cms:pecos-ownership"
FAC_QUEUE_RULING = "fac-multi-id-held"
CMS_CCN_QUEUE_RULING = "cms-ccn-multi-holder-held"

FAC_STRIPPED_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "auditee_certify_name",
        "auditee_certify_title",
        "auditee_contact_name",
        "auditee_contact_title",
        "auditee_email",
        "auditee_phone",
        "auditor_certify_name",
        "auditor_certify_title",
        "auditor_contact_name",
        "auditor_contact_title",
        "auditor_email",
        "auditor_phone",
    }
)

SAM_V2_POC_COL_RANGE: range = range(46, 112)  # cols 46..111 inclusive

SBIR_STRIPPED_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "Contact Name",
        "Contact Title",
        "Contact Phone",
        "Contact Email",
        "PI Name",
        "PI Title",
        "PI Phone",
        "PI Email",
        "RI POC Name",
        "RI POC Phone",
    }
)

CMS_PECOS_STRIPPED_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "FIRST NAME - OWNER",
        "MIDDLE NAME - OWNER",
        "LAST NAME - OWNER",
        "TITLE - OWNER",
    }
)

_UEI_RE = re.compile(r"^[A-Z0-9]{12}$")
_CAGE_RE = re.compile(r"^[A-HJ-NP-Z0-9]{5}$")
_DUNS_RE = re.compile(r"^[0-9]{9}$")
_EIN_RE = re.compile(r"^[0-9]{9}$")
_CMS_PAC_RE = re.compile(r"^[0-9]{10}$")
_CMS_CCN_RE = re.compile(r"^[0-9A-Z]{6}$")
_STATE_US_RE = re.compile(r"^[A-Z]{2}$")
_REMOTE_SCHEME_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+:/{1,2}|(?:md|motherduck):)")
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)
_MIN_VALID_DATE = date(1900, 1, 1)
_MAX_VALID_DATE = date(2100, 12, 31)


def _ensure_csv_field_size_limit() -> None:
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)


_ensure_csv_field_size_limit()

_PLACEHOLDER_9DIGIT: frozenset[str] = frozenset(
    {
        "000000000",
        "111111111",
        "222222222",
        "333333333",
        "444444444",
        "555555555",
        "666666666",
        "777777777",
        "888888888",
        "999999999",
        "123456789",
        "987654321",
        "012345678",
    }
)
_EXPLICIT_FALSE: frozenset[str] = frozenset({"no", "f", "false", "n", "0"})
_SOLE_PROP_STRUCTURES: frozenset[str] = frozenset({"2J"})

_US_STATE_NAME_TO_ABBR: Mapping[str, str] = {
    "ALABAMA": "AL", "ALASKA": "AK", "ARIZONA": "AZ", "ARKANSAS": "AR",
    "CALIFORNIA": "CA", "COLORADO": "CO", "CONNECTICUT": "CT", "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC", "FLORIDA": "FL", "GEORGIA": "GA", "HAWAII": "HI",
    "IDAHO": "ID", "ILLINOIS": "IL", "INDIANA": "IN", "IOWA": "IA",
    "KANSAS": "KS", "KENTUCKY": "KY", "LOUISIANA": "LA", "MAINE": "ME",
    "MARYLAND": "MD", "MASSACHUSETTS": "MA", "MICHIGAN": "MI", "MINNESOTA": "MN",
    "MISSISSIPPI": "MS", "MISSOURI": "MO", "MONTANA": "MT", "NEBRASKA": "NE",
    "NEVADA": "NV", "NEW HAMPSHIRE": "NH", "NEW JERSEY": "NJ", "NEW MEXICO": "NM",
    "NEW YORK": "NY", "NORTH CAROLINA": "NC", "NORTH DAKOTA": "ND", "OHIO": "OH",
    "OKLAHOMA": "OK", "OREGON": "OR", "PENNSYLVANIA": "PA", "PUERTO RICO": "PR",
    "RHODE ISLAND": "RI", "SOUTH CAROLINA": "SC", "SOUTH DAKOTA": "SD", "TENNESSEE": "TN",
    "TEXAS": "TX", "UTAH": "UT", "VERMONT": "VT", "VIRGINIA": "VA",
    "WASHINGTON": "WA", "WEST VIRGINIA": "WV", "WISCONSIN": "WI", "WYOMING": "WY",
    "GUAM": "GU", "US VIRGIN ISLANDS": "VI", "VIRGIN ISLANDS": "VI",
    "AMERICAN SAMOA": "AS", "NORTHERN MARIANA ISLANDS": "MP",
}
_COUNTRY_TO_ISO2: Mapping[str, str] = {
    "UNITED STATES": "US", "UNITED STATES OF AMERICA": "US", "USA": "US",
    "UNITED KINGDOM": "GB", "GREAT BRITAIN": "GB", "UK": "GB", "GBR": "GB",
    "CANADA": "CA", "CAN": "CA",
    "AUSTRALIA": "AU", "AUS": "AU",
    "AUSTRIA": "AT", "AUT": "AT",
    "BELGIUM": "BE", "BEL": "BE",
    "BERMUDA": "BM", "BMU": "BM",
    "BRAZIL": "BR", "BRA": "BR",
    "BRITISH VIRGIN ISLANDS": "VG", "VGB": "VG",
    "CAYMAN ISLANDS": "KY", "CYM": "KY",
    "CHILE": "CL", "CHL": "CL",
    "CHINA": "CN", "CHN": "CN",
    "COLOMBIA": "CO", "COL": "CO",
    "CYPRUS": "CY", "CYP": "CY",
    "CZECH REPUBLIC": "CZ", "CZECHIA": "CZ", "CZE": "CZ",
    "DENMARK": "DK", "DNK": "DK",
    "FINLAND": "FI", "FIN": "FI",
    "FRANCE": "FR", "FRA": "FR",
    "GERMANY": "DE", "DEU": "DE",
    "GREECE": "GR", "GRC": "GR",
    "GUAM": "GU", "GUM": "GU",
    "HONG KONG": "HK", "HKG": "HK",
    "HUNGARY": "HU", "HUN": "HU",
    "ICELAND": "IS", "ISL": "IS",
    "INDIA": "IN", "IND": "IN",
    "INDONESIA": "ID", "IDN": "ID",
    "IRELAND": "IE", "IRL": "IE",
    "ISRAEL": "IL", "ISR": "IL",
    "ITALY": "IT", "ITA": "IT",
    "JAPAN": "JP", "JPN": "JP",
    "SOUTH KOREA": "KR", "REPUBLIC OF KOREA": "KR", "KOR": "KR",
    "LUXEMBOURG": "LU", "LUX": "LU",
    "MALAYSIA": "MY", "MYS": "MY",
    "MALTA": "MT", "MLT": "MT",
    "MEXICO": "MX", "MEX": "MX",
    "NETHERLANDS": "NL", "NLD": "NL",
    "NEW ZEALAND": "NZ", "NZL": "NZ",
    "NORWAY": "NO", "NOR": "NO",
    "PANAMA": "PA", "PAN": "PA",
    "PERU": "PE", "PER": "PE",
    "PHILIPPINES": "PH", "PHL": "PH",
    "POLAND": "PL", "POL": "PL",
    "PORTUGAL": "PT", "PRT": "PT",
    "PUERTO RICO": "PR", "PRI": "PR",
    "QATAR": "QA", "QAT": "QA",
    "ROMANIA": "RO", "ROU": "RO",
    "SAUDI ARABIA": "SA", "SAU": "SA",
    "SINGAPORE": "SG", "SGP": "SG",
    "SOUTH AFRICA": "ZA", "ZAF": "ZA",
    "SPAIN": "ES", "ESP": "ES",
    "SWEDEN": "SE", "SWE": "SE",
    "SWITZERLAND": "CH", "CHE": "CH",
    "TAIWAN": "TW", "TWN": "TW",
    "THAILAND": "TH", "THA": "TH",
    "TURKEY": "TR", "TURKIYE": "TR", "TUR": "TR",
    "UNITED ARAB EMIRATES": "AE", "ARE": "AE",
    "US VIRGIN ISLANDS": "VI", "VIR": "VI",
    "VIETNAM": "VN", "VNM": "VN",
}

_ALLOWED_EXACT_PINS: frozenset[str] = frozenset(
    {
        "fac_general",
        "sam_public_v2",
        "sbir_awards",
        "cms_pecos_owners",
        "cms_pecos_enrollments",
        "ahrq_linkages",
    }
)
_ALLOWED_PIN_PREFIXES: tuple[str, ...] = (
    "fac_general:",
    "cms_pecos_owners:",
    "cms_pecos_enrollments:",
    "ahrq_linkages:",
)


def _normalize_us_state(raw: str | None) -> str | None:
    s = clean_text(raw).upper()
    if not s:
        return None
    if _STATE_US_RE.fullmatch(s):
        return s
    return _US_STATE_NAME_TO_ABBR.get(s)


def _normalize_country_iso2(raw: str | None) -> str | None:
    s = clean_text(raw).upper()
    if not s or s in {"0", "NA", "NONE", "N/A"}:
        return None
    if s in _COUNTRY_TO_ISO2:
        return _COUNTRY_TO_ISO2[s]
    if len(s) == 2 and s.isalpha():
        return s
    return None


def _assert_safe_local_pin(pin_key: str, pin: ConnectorInputPin) -> Path:
    raw = str(pin.path)
    if _REMOTE_SCHEME_RE.match(raw):
        raise ValueError(f"FacSamSbirConnector refuses remote URI path on {pin_key!r}: {raw!r}")
    if pin_key not in _ALLOWED_EXACT_PINS and not any(pin_key.startswith(p) for p in _ALLOWED_PIN_PREFIXES):
        raise ValueError(
            f"FacSamSbirConnector received unexpected pin key {pin_key!r}; "
            f"allowed={sorted(_ALLOWED_EXACT_PINS)} or prefixes={_ALLOWED_PIN_PREFIXES}"
        )
    path = Path(raw)
    if path.is_symlink():
        raise ValueError(f"FacSamSbirConnector refuses symlink input on {pin_key!r}: {path}")
    if not path.is_file():
        raise FileNotFoundError(f"FacSamSbirConnector missing pinned input file {pin_key!r}: {path}")
    return path


def _open_text_stream(path: Path) -> io.TextIOBase:
    low = path.name.lower()
    if low.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8-sig", errors="replace", newline="")
    return path.open("r", encoding="utf-8-sig", errors="replace", newline="")


def _iter_csv_dict(path: Path) -> Iterator[tuple[int, dict[str, str]]]:
    if path.suffix.lower() == ".zip":
        with open_safe_zip(
            path,
            max_member_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES,
            max_total_bytes=DEFAULT_MAX_TOTAL_BYTES,
        ) as zf:
            members = sorted(
                m for m in zf.namelist() if m.lower().endswith(".csv") and not m.startswith("__MACOSX/")
            )
            if not members:
                raise ValueError(f"ZIP archive contains no CSV member: {path.name}")
            with open_bounded_zip_member(
                zf, members[0], max_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES
            ) as fh:
                wrapper = io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace", newline="")
                yield from _yield_dict_rows(wrapper)
    else:
        with _open_text_stream(path) as fh:
            yield from _yield_dict_rows(fh)


def _yield_dict_rows(fh: io.TextIOBase) -> Iterator[tuple[int, dict[str, str]]]:
    _ensure_csv_field_size_limit()
    reader = csv.DictReader(fh)
    if not reader.fieldnames:
        return
    clean_fields = [f.lstrip("\ufeff").strip() for f in reader.fieldnames]
    reader.fieldnames = clean_fields
    for row_num, row in enumerate(reader, start=2):
        if row is None:
            continue
        yield row_num, {k: (v or "").strip() for k, v in row.items() if k is not None}


def _iter_sam_v2_lines(path: Path) -> Iterator[tuple[int, list[str]]]:
    """Stream SAM V2 pipe-delimited rows strictly via ``.split('|')`` — NEVER ``csv.reader``."""
    if path.suffix.lower() == ".zip":
        with open_safe_zip(
            path,
            max_member_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES,
            max_total_bytes=DEFAULT_MAX_TOTAL_BYTES,
        ) as zf:
            members = sorted(
                m for m in zf.namelist() if m.lower().endswith(".dat") and not m.startswith("__MACOSX/")
            )
            if not members:
                raise ValueError(f"SAM V2 ZIP contains no .dat member: {path.name}")
            with open_bounded_zip_member(
                zf, members[0], max_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES
            ) as fh:
                wrapper = io.TextIOWrapper(fh, encoding="utf-8", errors="replace")
                yield from _yield_sam_lines(wrapper)
    else:
        with _open_text_stream(path) as fh:
            yield from _yield_sam_lines(fh)


def _yield_sam_lines(fh: io.TextIOBase) -> Iterator[tuple[int, list[str]]]:
    for line_num, raw_line in enumerate(fh, start=1):
        line = raw_line.rstrip("\r\n")
        if not line or line.startswith("BOF ") or line.startswith("EOF "):
            continue
        yield line_num, line.split("|")


def _normalize_9digit(raw: str | None) -> str | None:
    digits = re.sub(r"[^0-9]", "", (raw or "").strip())
    if not digits or len(digits) > 9 or int(digits) == 0:
        return None
    padded = digits.zfill(9)
    if padded in _PLACEHOLDER_9DIGIT or len(set(padded)) == 1:
        return None
    return padded if _EIN_RE.fullmatch(padded) else None


def _normalize_uei(raw: str | None) -> str | None:
    s = (raw or "").strip().upper()
    return s if _UEI_RE.fullmatch(s) else None


def _normalize_cage(raw: str | None) -> str | None:
    s = (raw or "").strip().upper()
    return s if _CAGE_RE.fullmatch(s) else None


def _normalize_pac_id(raw: str | None) -> str | None:
    digits = re.sub(r"[^0-9]", "", (raw or "").strip())
    if not digits or len(digits) > 10 or int(digits) == 0:
        return None
    padded = digits.zfill(10)
    return padded if _CMS_PAC_RE.fullmatch(padded) and padded != "0000000000" else None


def _normalize_ccn(raw: str | None) -> str | None:
    s = re.sub(r"[^0-9A-Za-z]", "", (raw or "").strip()).upper()
    if not s or len(s) > 6:
        return None
    if s.isdigit():
        s = s.zfill(6)
    if s == "000000":
        return None
    return s if _CMS_CCN_RE.fullmatch(s) else None


def _classify_cms_owner_role(role_code: str, role_text: str) -> str | None:
    code = role_code.strip()
    text = role_text.strip().upper()
    if code == "34" or "5% OR GREATER DIRECT OWNERSHIP" in text:
        return "cms_direct_owner_of"
    if code == "35" or "5% OR GREATER INDIRECT OWNERSHIP" in text:
        return "cms_indirect_owner_of"
    if (
        code in {"36", "37", "38", "39", "40", "41", "42", "43", "44", "45", "53", "71", "72", "73", "74"}
        or "MANAGING" in text
        or "OPERATIONAL" in text
        or "GENERAL PARTNERSHIP" in text
        or "CORPORATE OFFICER" in text
        or "CORPORATE DIRECTOR" in text
        or "ADP" in text
    ):
        return "cms_managing_control_of"
    return None


def _probe_base_sam_cms(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
) -> tuple[
    dict[str, tuple[str, str, str]],
    dict[str, tuple[str, str, str]],
    dict[str, set[str]],
    dict[tuple[str, str], set[str]],
]:
    """Return ``(uei_to_anchor, pac_to_anchor, ccn_to_pac_ids, base_sec_owners)`` from active publishable base tables."""
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not orgs_path
        or not ids_path
        or not Path(orgs_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, {}, {}, {}

    con = open_bounded_duckdb()
    try:
        register_parquet_view(con, "b_orgs", Path(orgs_path), reject_symlinks=True)
        register_parquet_view(con, "b_ids", Path(ids_path), reject_symlinks=True)
        if redir_path and Path(redir_path).is_file():
            register_parquet_view(con, "b_redir", Path(redir_path), reject_symlinks=True)
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            resolved_org = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            resolved_org = "i.org_id"

        cols = {str(r[0]).lower() for r in con.execute("DESCRIBE b_ids").fetchall()}
        as_of_iso = as_of.isoformat()
        aud_sql = "AND i.audience = 'publishable'" if "audience" in cols else ""
        vf_sql = (
            f"AND (i.valid_from IS NULL OR i.valid_from <= CAST('{as_of_iso}' AS DATE))"
            if "valid_from" in cols
            else ""
        )
        vt_sql = (
            f"AND (i.valid_through IS NULL OR i.valid_through >= CAST('{as_of_iso}' AS DATE))"
            if "valid_through" in cols
            else ""
        )

        rows = con.execute(
            f"""
            WITH resolved_ids AS (
                SELECT {resolved_org} AS org_id, i.source_system, i.source_identifier, i.is_primary
                FROM b_ids AS i
                {redir_join}
                JOIN b_orgs AS o ON o.org_id = {resolved_org}
                WHERE i.entity_kind = 'organization'
                  AND o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
                  {aud_sql}
                  {vf_sql}
                  {vt_sql}
            ),
            prim AS (
                SELECT org_id, source_system AS anchor_sys, source_identifier AS anchor_id
                FROM resolved_ids
                WHERE is_primary = TRUE
            )
            SELECT r.source_system, r.source_identifier, r.org_id, p.anchor_sys, p.anchor_id
            FROM resolved_ids AS r
            JOIN prim AS p ON p.org_id = r.org_id
            WHERE r.source_system IN ('sam', 'cms_pac_id', 'cms_ccn')
            """
        ).fetchall()

        sec_owner_rows = con.execute(
            f"""
            SELECT DISTINCT i.source_system, i.source_identifier, {resolved_org} AS org_id
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.entity_kind = 'organization'
              AND o.status IN ('active', 'inactive')
              AND i.source_system IN ('cage', 'duns', 'ein', 'cms_ccn')
              {vf_sql}
              {vt_sql}
            """
        ).fetchall()

        uei_to_anchor: dict[str, tuple[str, str, str]] = {}
        pac_to_anchor: dict[str, tuple[str, str, str]] = {}
        ccn_to_pacs: dict[str, set[str]] = {}
        org_pacs: dict[str, set[str]] = {}
        org_ccns: dict[str, set[str]] = {}
        base_sec_owners: dict[tuple[str, str], set[str]] = {}
        for ssys, sid, oid in sec_owner_rows:
            base_sec_owners.setdefault((str(ssys), str(sid)), set()).add(str(oid))

        for ssys, sid, oid, asys, aid in rows:
            ss, si, oid_s = str(ssys), str(sid), str(oid)
            triple = (oid_s, str(asys), str(aid))
            if ss == "sam":
                uei_to_anchor[si] = triple
            elif ss == "cms_pac_id":
                pac_to_anchor[si] = triple
                org_pacs.setdefault(oid_s, set()).add(si)
            elif ss == "cms_ccn":
                org_ccns.setdefault(oid_s, set()).add(si)
        for oid_s, ccns in org_ccns.items():
            for ccn in ccns:
                for pac in org_pacs.get(oid_s, ()):
                    ccn_to_pacs.setdefault(ccn, set()).add(pac)
        return uei_to_anchor, pac_to_anchor, ccn_to_pacs, base_sec_owners
    finally:
        con.close()


def _collect_pins(
    input_pins: Mapping[str, ConnectorInputPin], exact_key: str, prefix: str
) -> list[tuple[str, ConnectorInputPin]]:
    out: list[tuple[str, ConnectorInputPin]] = []
    if exact_key in input_pins:
        out.append((exact_key, input_pins[exact_key]))
    for k in sorted(input_pins):
        if k.startswith(prefix):
            out.append((k, input_pins[k]))
    return out


@dataclass(frozen=True, slots=True)
class FacSamSbirConnector:
    """Declarative Wave 3A connector for FAC, SAM V2, SBIR/STTR, and optional CMS PECOS/AHRQ org-only supplement."""

    name: str = "fac_sam_sbir"
    version: str = "v73.1.0"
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
                "Strips 12 FAC certifier/contact PII cols, 66 SAM V2 POC cols (46..111) + sole proprietors (2J), "
                "10 SBIR PI/contact PII cols, and all CMS PECOS TYPE - OWNER == 'I' individuals & name/title cols; "
                "holds SNF TRUST OR TRUSTEE == 'Y' strictly internal_evidence_only; emits cage/duns/ein/cms_ccn "
                "strictly as non-primary NON_MERGE_KEY_SYSTEMS attributes."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-y509",
            review_doc_path="evaluation/visual-reviews/wave3a-fac-sam-sbir.md",
            original_path="raw/fac/fac_2025_ay_general.csv.gz",
            original_sha256="9121fb6c79092671274fa3a5258da0f56d64af34bd829d624169a66ec1a625d0",
            locator_or_page="fac_2025_ay_general.csv.gz#L1-L3;SAM_PUBLIC_UTF-8_MONTHLY_V2_20261206.dat#L1-L3;sbir_sttr_award_data_no_abstract.csv.gz#L1-L3",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3a/fac_sam_sbir_review.md",
            sample_limits=(
                "Bounded raw visual review across FAC 2025/2026 (86.3K rows, 12 PII cols), SAM V2 (918.8K rows, "
                "142 pipe-delimited cols, POC cols 46..111, structure '2J' sole props), SBIR/STTR (219.8K rows, "
                "10 PI/contact PII cols), and CMS PECOS SNF/Hospital owners (TRUST OR TRUSTEE - OWNER='Y' = 10,671)."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#fac-sam-sbir"
    identifier_systems: tuple[str, ...] = (
        "sam",
        "ein",
        "cage",
        "duns",
        "cms_pac_id",
        "cms_ccn",
    )
    relationship_types: tuple[str, ...] = (
        "cms_direct_owner_of",
        "cms_indirect_owner_of",
        "cms_managing_control_of",
    )
    asserters: tuple[str, ...] = (CMS_PECOS_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "FacSamSbirConnector requires at least one pinned input "
                "('fac_general', 'sam_public_v2', 'sbir_awards', or 'cms_pecos_owners')"
            )

        used_pins: list[ConnectorInputPin] = []
        pin_shas: dict[str, str] = {}
        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            _assert_safe_local_pin(pin_key, pin)
            sha, _ = verify_input_pin(pin)
            pin_shas[pin_key] = sha
            used_pins.append(pin)

        uei_to_anchor, pac_to_anchor, ccn_to_pacs, base_sec_owners = _probe_base_sam_cms(
            ctx.base_tables, as_of=ctx.as_of
        )
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        entity_obs_by_key: dict[str, dict[str, Any]] = {}
        id_claim_rows: list[dict[str, Any]] = []
        rel_claim_rows: list[dict[str, Any]] = []
        label_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_id_claims: set[tuple[str, str, str, str]] = set()
        seen_labels: set[tuple[str, str, str, str]] = set()
        emitted_sam_anchors: dict[str, tuple[str, str]] = {
            uei: (asys, aid) for uei, (_oid, asys, aid) in uei_to_anchor.items()
        }
        anchor_to_base_oid: dict[tuple[str, str], str] = {}
        for _uei, (oid, asys, aid) in uei_to_anchor.items():
            anchor_to_base_oid[(asys, aid)] = oid
        for _pac, (oid, asys, aid) in pac_to_anchor.items():
            anchor_to_base_oid[(asys, aid)] = oid

        pending_sec_claims: list[tuple[str, str, str, str, str, str, str, str]] = []
        batch_sec_anchors: dict[tuple[str, str], set[tuple[str, str]]] = {}

        def _ensure_sam_org(
            uei: str,
            name: str,
            *,
            state: str | None,
            country: str | None,
            role: str,
            sha: str,
            loc: str,
        ) -> tuple[str, str]:
            existing = emitted_sam_anchors.get(uei)
            if existing is not None:
                return existing
            emitted_sam_anchors[uei] = ("sam", uei)
            obs_key = f"sam:{uei}"
            if obs_key not in entity_obs_by_key:
                entity_obs_by_key[obs_key] = {
                    "obs_key": obs_key,
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": uei,
                    "canonical_name": name,
                    "normalized_name": normalize_name(name) or name.lower(),
                    "role_or_kind": role,
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": state,
                    "country": country,
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": sha,
                    "evidence_locator": loc,
                }
            ckey = ("sam", uei, "sam", uei)
            if ckey not in seen_id_claims:
                seen_id_claims.add(ckey)
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "sam",
                        "anchor_identifier": uei,
                        "source_system": "sam",
                        "source_identifier": uei,
                        "is_primary": True,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E1",
                        "method_version": FAC_SAM_SBIR_METHOD_VERSION,
                        "source_sha256": sha,
                        "evidence_locator": loc,
                    }
                )
            return ("sam", uei)

        def _queue_secondary_id(
            anchor_sys: str,
            anchor_id: str,
            source_sys: str,
            source_id: str,
            *,
            sha: str,
            loc: str,
            audience: str = "publishable",
            grade: str = "E1",
        ) -> None:
            batch_sec_anchors.setdefault((source_sys, source_id), set()).add((anchor_sys, anchor_id))
            pending_sec_claims.append(
                (anchor_sys, anchor_id, source_sys, source_id, sha, loc, audience, grade)
            )

        # ------------------------------------------------------------------
        # 1. SAM V2 (pipe-split strictly; strip POC cols 46..111; filter 2J sole props; emit cage)
        # ------------------------------------------------------------------
        sam_pin = ctx.input_pins.get("sam_public_v2")
        if sam_pin is not None:
            s_sha = pin_shas["sam_public_v2"]
            for line_num, parts in _iter_sam_v2_lines(Path(sam_pin.path)):
                if len(parts) < 33:
                    continue
                # STRICT allowlist strictly below index 46 — NEVER touch POC columns 46..111!
                uei = _normalize_uei(parts[0])
                cage = _normalize_cage(parts[3])
                extract_code = parts[5].strip().upper()
                legal_name = clean_text(parts[11])
                dba_name = clean_text(parts[12])
                phys_state_raw = parts[18].strip().upper()
                phys_country_raw = parts[21].strip().upper()
                entity_structure = parts[27].strip().upper()
                bus_type_str = parts[31].strip().upper()

                if not uei or not legal_name:
                    continue
                if extract_code and extract_code not in {"A", "1", "2", "3", "4"}:
                    continue
                # Hard sole-proprietor filter (ENTITY STRUCTURE == '2J' or explicit bus_type '2J').
                bus_codes = {tok.strip() for tok in bus_type_str.split("~") if tok.strip()}
                if entity_structure in _SOLE_PROP_STRUCTURES or "2J" in bus_codes:
                    continue

                state = _normalize_us_state(phys_state_raw)
                country = _normalize_country_iso2(phys_country_raw)
                loc = f"sam:sam_public_v2@sha256:{s_sha}#{compact_json({'uei': uei, 'line': line_num})}"
                asys, aid = _ensure_sam_org(
                    uei,
                    legal_name,
                    state=state,
                    country=country,
                    role="sam_entity",
                    sha=s_sha,
                    loc=loc,
                )
                if cage:
                    _queue_secondary_id(asys, aid, "cage", cage, sha=s_sha, loc=loc)
                if dba_name and dba_name.upper() != legal_name.upper():
                    lkey = (asys, aid, "dba", dba_name)
                    if lkey not in seen_labels:
                        seen_labels.add(lkey)
                        label_claim_rows.append(
                            {
                                "entity_kind": "organization",
                                "anchor_system": asys,
                                "anchor_identifier": aid,
                                "label_kind": "dba",
                                "label": dba_name,
                                "tenure": 0,
                                "valid_from": None,
                                "valid_through": None,
                                "source_sha256": s_sha,
                            }
                        )

        # ------------------------------------------------------------------
        # 2. FAC general.csv.gz (strip 12 certifier/contact PII cols; anchor SAM UEI + non-primary EIN)
        # ------------------------------------------------------------------
        fac_ein_owners: dict[str, set[str]] = {}
        fac_records: list[dict[str, Any]] = []
        for pin_key, fac_pin in _collect_pins(ctx.input_pins, "fac_general", "fac_general:"):
            f_sha = pin_shas[pin_key]
            for row_num, row in _iter_csv_dict(Path(fac_pin.path)):
                # Explicitly project ONLY corporate allowlisted columns — NEVER read FAC_STRIPPED_PII_COLUMNS!
                if row.get("is_public", "").lower() != "t":
                    continue
                if row.get("resubmission_status", "") != "most_recent":
                    continue
                report_id = clean_text(row.get("report_id"))
                uei = _normalize_uei(row.get("auditee_uei"))
                auditee_ein = _normalize_9digit(row.get("auditee_ein"))
                auditor_ein = _normalize_9digit(row.get("auditor_ein"))
                auditee_name = clean_text(row.get("auditee_name"))
                st_raw = clean_text(row.get("auditee_state")).upper()
                state = st_raw if _STATE_US_RE.fullmatch(st_raw) else None
                is_multi = not (
                    row.get("is_multiple_eins", "").lower() in _EXPLICIT_FALSE
                    and row.get("is_additional_ueis", "").lower() in _EXPLICIT_FALSE
                )
                loc = f"fac:fac_general@sha256:{f_sha}#{compact_json({'report_id': report_id or str(row_num)})}"

                if auditee_ein and auditor_ein and auditee_ein == auditor_ein:
                    handle = mention_identifier("fac-self-audit", report_id or f"{row_num}")
                    jq_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": handle,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "negative",
                            "evidence_grade": None,
                            "method_version": FAC_SAM_SBIR_METHOD_VERSION,
                            "actor": FAC_SAM_SBIR_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": f"FAC self-audit dropped report_id={report_id}",
                            "audience": "internal_evidence_only",
                            "category": "fac-multi-id",
                            "reason": "FAC self-audit where auditee_ein equals auditor_ein",
                            "locator": loc,
                            "disposition": "held",
                            "ruling": FAC_QUEUE_RULING,
                            "source_sha256": f_sha,
                        }
                    )
                    continue

                if is_multi:
                    handle = mention_identifier("fac-multi-id", report_id or f"{row_num}")
                    jq_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": handle,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "unsure",
                            "evidence_grade": None,
                            "method_version": FAC_SAM_SBIR_METHOD_VERSION,
                            "actor": FAC_SAM_SBIR_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": f"FAC multi-UEI/multi-EIN row held report_id={report_id}",
                            "audience": "internal_evidence_only",
                            "category": "fac-multi-id",
                            "reason": "FAC multi-UEI or multi-EIN report held to prevent Cartesian joins",
                            "locator": loc,
                            "disposition": "held",
                            "ruling": FAC_QUEUE_RULING,
                            "source_sha256": f_sha,
                        }
                    )
                    continue

                if not uei or not auditee_name:
                    continue
                if auditee_ein:
                    fac_ein_owners.setdefault(auditee_ein, set()).add(uei)
                fac_records.append(
                    {
                        "uei": uei,
                        "ein": auditee_ein,
                        "name": auditee_name,
                        "state": state,
                        "sha": f_sha,
                        "loc": loc,
                    }
                )

        for rec in fac_records:
            asys, aid = _ensure_sam_org(
                rec["uei"],
                rec["name"],
                state=rec["state"],
                country="US",
                role="fac_auditee",
                sha=rec["sha"],
                loc=rec["loc"],
            )
            ein = rec["ein"]
            if ein and len(fac_ein_owners.get(ein, ())) == 1:
                _queue_secondary_id(asys, aid, "ein", ein, sha=rec["sha"], loc=rec["loc"])

        # ------------------------------------------------------------------
        # 3. SBIR/STTR awards (strip 10 PI/contact PII cols; emit duns non-merge-key on sam UEI)
        # ------------------------------------------------------------------
        sbir_pin = ctx.input_pins.get("sbir_awards")
        if sbir_pin is not None:
            sb_sha = pin_shas["sbir_awards"]
            for row_num, row in _iter_csv_dict(Path(sbir_pin.path)):
                # Strictly project corporate columns ONLY — NEVER read SBIR_STRIPPED_PII_COLUMNS!
                company = clean_text(row.get("Company"))
                uei = _normalize_uei(row.get("UEI"))
                duns = _normalize_9digit(row.get("Duns"))
                state = _normalize_us_state(row.get("State"))
                if not uei or not company:
                    continue
                loc = f"sbir:sbir_awards@sha256:{sb_sha}#{compact_json({'uei': uei, 'row': row_num})}"
                asys, aid = _ensure_sam_org(
                    uei,
                    company,
                    state=state,
                    country="US",
                    role="sbir_awardee",
                    sha=sb_sha,
                    loc=loc,
                )
                if duns and _DUNS_RE.fullmatch(duns):
                    _queue_secondary_id(asys, aid, "duns", duns, sha=sb_sha, loc=loc)

        # ------------------------------------------------------------------
        # 4. Optional CMS PECOS org-only owners + enrollments + AHRQ supplement
        # ------------------------------------------------------------------
        cms_pacs_emitted: dict[str, str] = {
            pac: "publishable" for pac in pac_to_anchor
        }
        cms_pac_id_claim_indices: dict[str, list[int]] = {}
        cms_ccn_to_pacs_batch: dict[str, set[str]] = {
            ccn: set(pacs) for ccn, pacs in ccn_to_pacs.items()
        }

        def _ensure_cms_pac(
            pac_id: str,
            org_name: str,
            *,
            state: str | None,
            audience: str,
            role: str,
            sha: str,
            loc: str,
        ) -> tuple[str, str]:
            if pac_id in pac_to_anchor:
                if (
                    audience == "internal_evidence_only"
                    and cms_pacs_emitted.get(pac_id) != "internal_evidence_only"
                ):
                    cms_pacs_emitted[pac_id] = "internal_evidence_only"
                _oid, asys, aid = pac_to_anchor[pac_id]
                return asys, aid
            obs_key = f"cms-pac:{pac_id}"
            existing = entity_obs_by_key.get(obs_key)
            prev_aud = cms_pacs_emitted.get(pac_id)
            if existing is None:
                entity_obs_by_key[obs_key] = {
                    "obs_key": obs_key,
                    "entity_kind": "organization",
                    "anchor_system": "cms_pac_id",
                    "anchor_identifier": pac_id,
                    "canonical_name": org_name,
                    "normalized_name": normalize_name(org_name) or org_name.lower(),
                    "role_or_kind": role,
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": state,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": audience,
                    "mint_tier": "tier2_ref",
                    "source_sha256": sha,
                    "evidence_locator": loc,
                }
                cms_pacs_emitted[pac_id] = audience
            elif audience == "internal_evidence_only" and prev_aud != "internal_evidence_only":
                # Least-public downgrade: if flagged as SNF trust on any row, keep strictly internal!
                existing["audience"] = "internal_evidence_only"
                cms_pacs_emitted[pac_id] = "internal_evidence_only"
            ckey = ("cms_pac_id", pac_id, "cms_pac_id", pac_id)
            if ckey not in seen_id_claims:
                seen_id_claims.add(ckey)
                row_idx = len(id_claim_rows)
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "cms_pac_id",
                        "anchor_identifier": pac_id,
                        "source_system": "cms_pac_id",
                        "source_identifier": pac_id,
                        "is_primary": True,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": cms_pacs_emitted[pac_id],
                        "evidence_grade": "E1",
                        "method_version": FAC_SAM_SBIR_METHOD_VERSION,
                        "source_sha256": sha,
                        "evidence_locator": loc,
                    }
                )
                cms_pac_id_claim_indices.setdefault(pac_id, []).append(row_idx)
            elif audience == "internal_evidence_only" and prev_aud != "internal_evidence_only":
                for row_idx in cms_pac_id_claim_indices.get(pac_id, ()):
                    id_claim_rows[row_idx]["audience"] = "internal_evidence_only"
            return ("cms_pac_id", pac_id)

        # 4a. CMS PECOS enrollments (PAC -> CCN non-merge-key)
        enr_ccn_claims: list[tuple[str, str, str, str]] = []
        for pin_key, enr_pin in _collect_pins(ctx.input_pins, "cms_pecos_enrollments", "cms_pecos_enrollments:"):
            e_sha = pin_shas[pin_key]
            for row_num, row in _iter_csv_dict(Path(enr_pin.path)):
                pac_id = _normalize_pac_id(row.get("ASSOCIATE ID"))
                org_name = clean_text(row.get("ORGANIZATION NAME"))
                ccn = _normalize_ccn(row.get("CCN"))
                st_raw = clean_text(row.get("STATE")).upper()
                state = st_raw if _STATE_US_RE.fullmatch(st_raw) else None
                if not pac_id or not org_name:
                    continue
                loc = f"spicy-regs:cms_provider_owners@sha256:{e_sha}#{compact_json({'pac_id': pac_id, 'row': row_num})}"
                _ensure_cms_pac(
                    pac_id,
                    org_name,
                    state=state,
                    audience="publishable",
                    role="cms_provider_organization",
                    sha=e_sha,
                    loc=loc,
                )
                if ccn:
                    cms_ccn_to_pacs_batch.setdefault(ccn, set()).add(pac_id)
                    enr_ccn_claims.append((pac_id, ccn, e_sha, loc))

        for pac_id, ccn, e_sha, loc in enr_ccn_claims:
            holders = cms_ccn_to_pacs_batch.get(ccn, set())
            if len(holders) == 1:
                asys, aid = pac_to_anchor[pac_id][1:] if pac_id in pac_to_anchor else ("cms_pac_id", pac_id)
                _queue_secondary_id(asys, aid, "cms_ccn", ccn, sha=e_sha, loc=loc)
            else:
                handle = mention_identifier("cms-ccn-multi", f"{ccn}|{pac_id}")
                jq_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "org_mention",
                        "left_source_identifier": handle,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "unsure",
                        "evidence_grade": None,
                        "method_version": FAC_SAM_SBIR_METHOD_VERSION,
                        "actor": FAC_SAM_SBIR_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": f"CCN {ccn} shared across {len(holders)} PAC IDs; never merged on CCN",
                        "audience": "internal_evidence_only",
                        "category": "cms-ccn-multi-holder",
                        "reason": "CMS CCN claimed by multiple PAC IDs",
                        "locator": loc,
                        "disposition": "held",
                        "ruling": CMS_CCN_QUEUE_RULING,
                        "source_sha256": e_sha,
                    }
                )

        # 4b. CMS PECOS org-only owners (TYPE - OWNER == 'O'; strip FIRST/MIDDLE/LAST/TITLE; hold SNF TRUST=='Y' internal!)
        cms_edges: dict[tuple[str, str, str, date], dict[str, Any]] = {}
        for pin_key, own_pin in _collect_pins(ctx.input_pins, "cms_pecos_owners", "cms_pecos_owners:"):
            o_sha = pin_shas[pin_key]
            for row_num, row in _iter_csv_dict(Path(own_pin.path)):
                # Hard individual-owner gate: ONLY TYPE - OWNER == 'O' passes!
                # NEVER read CMS_PECOS_STRIPPED_PII_COLUMNS (FIRST/MIDDLE/LAST/TITLE - OWNER)!
                if row.get("TYPE - OWNER", "").upper() != "O":
                    continue
                prov_pac = _normalize_pac_id(row.get("ASSOCIATE ID"))
                owner_pac = _normalize_pac_id(row.get("ASSOCIATE ID - OWNER"))
                prov_name = clean_text(row.get("ORGANIZATION NAME"))
                owner_name = clean_text(row.get("ORGANIZATION NAME - OWNER"))
                if not prov_pac or not owner_pac or prov_pac == owner_pac or not prov_name or not owner_name:
                    continue
                rel_type = _classify_cms_owner_role(
                    row.get("ROLE CODE - OWNER", ""),
                    row.get("ROLE TEXT - OWNER", ""),
                )
                if rel_type is None:
                    continue

                is_snf_trust = (
                    row.get("TRUST OR TRUSTEE - OWNER", "").upper() == "Y"
                    or row.get("TRUST - OWNER", "").upper() == "Y"
                )
                owner_aud = "internal_evidence_only" if is_snf_trust else "publishable"
                owner_st_raw = clean_text(row.get("STATE - OWNER")).upper()
                owner_st = owner_st_raw if _STATE_US_RE.fullmatch(owner_st_raw) else None
                assoc_dt = (
                    parse_date(
                        row.get("ASSOCIATION DATE - OWNER"),
                        formats=("%m/%d/%Y", "%Y-%m-%d"),
                        min_date=_MIN_VALID_DATE,
                        max_date=_MAX_VALID_DATE,
                    )
                    or parse_iso_date(
                        row.get("ASSOCIATION DATE - OWNER"),
                        min_date=_MIN_VALID_DATE,
                        max_date=_MAX_VALID_DATE,
                    )
                    or ctx.as_of
                )
                pct = clean_text(row.get("PERCENTAGE OWNERSHIP"))
                loc = (
                    f"spicy-regs:cms_provider_owners@sha256:{o_sha}"
                    f"#{compact_json({'owner_pac': owner_pac, 'provider_pac': prov_pac, 'role_code': row.get('ROLE CODE - OWNER', ''), 'row': row_num})}"
                )

                _ensure_cms_pac(
                    prov_pac,
                    prov_name,
                    state=None,
                    audience="publishable",
                    role="cms_provider_organization",
                    sha=o_sha,
                    loc=loc,
                )
                _ensure_cms_pac(
                    owner_pac,
                    owner_name,
                    state=owner_st,
                    audience=owner_aud,
                    role="cms_trust_owner" if is_snf_trust else "cms_corporate_owner",
                    sha=o_sha,
                    loc=loc,
                )

                edge_aud = (
                    "internal_evidence_only"
                    if (
                        owner_aud == "internal_evidence_only"
                        or cms_pacs_emitted.get(owner_pac) == "internal_evidence_only"
                        or cms_pacs_emitted.get(prov_pac) == "internal_evidence_only"
                    )
                    else "publishable"
                )
                detail = f"role={clean_text(row.get('ROLE TEXT - OWNER'))}" + (
                    f";pct={pct}" if pct else ""
                ) + (";snf_trust_held_internal=true" if is_snf_trust else "")
                ekey = (rel_type, owner_pac, prov_pac, assoc_dt)
                prev_e = cms_edges.get(ekey)
                if prev_e is None:
                    cms_edges[ekey] = {
                        "rel_type": rel_type,
                        "owner_pac": owner_pac,
                        "prov_pac": prov_pac,
                        "valid_from": assoc_dt,
                        "count": 1,
                        "detail": detail,
                        "audience": edge_aud,
                        "locator": loc,
                        "sha": o_sha,
                    }
                else:
                    prev_e["count"] += 1
                    if edge_aud == "internal_evidence_only":
                        prev_e["audience"] = "internal_evidence_only"

        for ekey in sorted(cms_edges):
            e = cms_edges[ekey]
            # Enforce least-public audience if either PAC was downgraded to internal_evidence_only later in stream.
            final_aud = (
                "internal_evidence_only"
                if (
                    e["audience"] == "internal_evidence_only"
                    or cms_pacs_emitted.get(e["owner_pac"]) == "internal_evidence_only"
                    or cms_pacs_emitted.get(e["prov_pac"]) == "internal_evidence_only"
                )
                else "publishable"
            )
            rel_claim_rows.append(
                {
                    "relationship_type": e["rel_type"],
                    "subject_kind": "organization",
                    "subject_system": "cms_pac_id",
                    "subject_identifier": e["owner_pac"],
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "cms_pac_id",
                    "object_identifier": e["prov_pac"],
                    "object_mention_text": None,
                    "valid_from": e["valid_from"],
                    "valid_through": None,
                    "validity_basis": "stated",
                    "first_observed_on": e["valid_from"],
                    "last_observed_on": max(e["valid_from"], ctx.as_of),
                    "observation_count": e["count"],
                    "role_detail": e["detail"],
                    "asserted_by": CMS_PECOS_ASSERTER,
                    "method_version": FAC_SAM_SBIR_METHOD_VERSION,
                    "evidence_locator": e["locator"],
                    "assertion_basis": "publisher_stated",
                    "audience": final_aud,
                    "source_sha256": e["sha"],
                }
            )

        # 4c. Optional AHRQ Compendium linkage supplement (attach health system DBA/alias on uniquely mapped CCN -> PAC, never merge on CCN!)
        for pin_key, ahrq_pin in _collect_pins(ctx.input_pins, "ahrq_linkages", "ahrq_linkages:"):
            a_sha = pin_shas[pin_key]
            for _row_num, row in _iter_csv_dict(Path(ahrq_pin.path)):
                ccn = _normalize_ccn(row.get("ccn"))
                sys_name = clean_text(row.get("health_sys_name"))
                if not ccn or not sys_name:
                    continue
                holders = cms_ccn_to_pacs_batch.get(ccn, set())
                if len(holders) != 1:
                    continue
                pac_id = next(iter(holders))
                asys, aid = pac_to_anchor[pac_id][1:] if pac_id in pac_to_anchor else ("cms_pac_id", pac_id)
                lkey = (asys, aid, "alias", sys_name)
                if lkey not in seen_labels:
                    seen_labels.add(lkey)
                    label_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": asys,
                            "anchor_identifier": aid,
                            "label_kind": "alias",
                            "label": sys_name,
                            "tenure": 0,
                            "valid_from": None,
                            "valid_through": None,
                            "source_sha256": a_sha,
                        }
                    )

        # Emit secondary claims (cage, duns, ein, cms_ccn) ONLY when 1-anchor unique in-batch AND non-colliding with base!
        for asys, aid, ssys, sid, sha, loc, aud, grade in pending_sec_claims:
            if len(batch_sec_anchors.get((ssys, sid), ())) > 1:
                continue
            existing_owners = base_sec_owners.get((ssys, sid), set())
            base_oid = anchor_to_base_oid.get((asys, aid))
            if base_oid is not None:
                if existing_owners - {base_oid}:
                    continue
                if base_oid in existing_owners:
                    continue
            elif existing_owners:
                continue
            ckey = (asys, aid, ssys, sid)
            if ckey in seen_id_claims:
                continue
            seen_id_claims.add(ckey)
            effective_aud = (
                "internal_evidence_only"
                if (
                    (asys == "cms_pac_id" and cms_pacs_emitted.get(aid) == "internal_evidence_only")
                    or (
                        ssys == "cms_ccn"
                        and any(
                            cms_pacs_emitted.get(p) == "internal_evidence_only"
                            for p in cms_ccn_to_pacs_batch.get(sid, ())
                        )
                    )
                )
                else aud
            )
            id_claim_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": asys,
                    "anchor_identifier": aid,
                    "source_system": ssys,
                    "source_identifier": sid,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": effective_aud,
                    "evidence_grade": grade,
                    "method_version": FAC_SAM_SBIR_METHOD_VERSION,
                    "source_sha256": sha,
                    "evidence_locator": loc,
                }
            )

        entity_obs = table_from_rows(
            [entity_obs_by_key[k] for k in sorted(entity_obs_by_key)],
            ENTITY_OBS_SCHEMA,
        )
        id_claim = table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA)
        rel_claim = table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA)
        label_claim = table_from_rows(label_claim_rows, LABEL_CLAIM_SCHEMA)
        judgement_or_queue = table_from_rows(jq_rows, JUDGEMENT_OR_QUEUE_SCHEMA)

        for label, tbl, schema in (
            ("entity_obs", entity_obs, ENTITY_OBS_SCHEMA),
            ("id_claim", id_claim, ID_CLAIM_SCHEMA),
            ("rel_claim", rel_claim, REL_CLAIM_SCHEMA),
            ("label_claim", label_claim, LABEL_CLAIM_SCHEMA),
            ("judgement_or_queue", judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA),
        ):
            validate_arrow_table_schema(tbl, schema, label=f"{self.name}.{label}")

        return ConnectorOutput(
            entity_obs=entity_obs,
            id_claim=id_claim,
            rel_claim=rel_claim,
            label_claim=label_claim,
            judgement_or_queue=judgement_or_queue,
            source_pins=tuple(used_pins),
        )


__all__ = [
    "CMS_PECOS_ASSERTER",
    "CMS_PECOS_STRIPPED_PII_COLUMNS",
    "FAC_SAM_SBIR_ACTOR",
    "FAC_SAM_SBIR_METHOD_VERSION",
    "FAC_STRIPPED_PII_COLUMNS",
    "SAM_V2_POC_COL_RANGE",
    "SBIR_STRIPPED_PII_COLUMNS",
    "FacSamSbirConnector",
]
