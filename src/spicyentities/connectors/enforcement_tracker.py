"""Wave 3C connector for direct ``.gov`` corporate enforcement & sanctions records.

Consumes direct U.S. federal public-domain enforcement files staged from
``lane_g2_enforcement`` (SEC, FTC, CFTC, CFPB, FEC legal dockets, EPA ECHO,
MSHA, BSEE, NHTSA, CMS Nursing Home Penalties, HHS OIG LEIE org-only,
Trade.gov CSL org-only, plus BIS/OFAC/OCC/Fed/FDIC/NCUA/OFCCP) and emits
canonical ``enforcement_action_against`` edges (``sanctions_exclusions`` family,
``asserted_by = 'federal:agency-enforcement'``).

Hard privacy, statutory-wall, and provenance invariants:
1. **Strict Org-Only Filter on OIG LEIE & Trade.gov CSL (Zero Person Leaks):**
   - OIG LEIE (``UPDATED.csv``) requires non-blank ``BUSNAME``, blank
     ``LASTNAME``/``FIRSTNAME``/``MIDNAME``/``DOB``, and non-person corporate
     validation. Every individual clinician/person exclusion row is dropped.
   - Trade.gov CSL (``consolidated.csv``) drops every ``type == 'Individual'``
     row, drops every row with populated personal biographic fields
     (``dates_of_birth``, ``places_of_birth``, ``citizenships``,
     ``nationalities``), and requires corporate/organizational validation when
     ``type`` is blank (closing real BIS Entity List blank-type individual rows).
2. **Personal Contact PII Scrubbing:**
   Drops residential addresses, personal emails, phone numbers, DOBs, and SSNs
   from all emitted names, ``role_detail`` strings, and ``evidence_locator``
   JSON payloads.
3. **Statutory Walls & Mirror/Enclave Refusal (Fail-Closed):**
   - Refuses any ``52 U.S.C. § 30111(a)(4)`` donor/Schedule A/receipts input
     and any ``5 U.S.C. § 13107`` financial-disclosure input.
   - Refuses third-party unverified mirrors (``bunkum``, ``labordata``,
     ``datadesk``), ``CC-BY-NC`` non-commercial files (handled exclusively by
     ``CcByNcPublicConnector``), and ``local_validation`` enclave files
     (``corpfam``, ``pslf``, ``littlesis``, ``icij``, ``discern``).
   - Refuses remote URIs and symlinked inputs via ``connectors._io``.
4. **Exact Source License Provenance:**
   Every emitted ``evidence_locator`` conforms to
   ``agency-enforcement:agency_enforcement_actions@sha256:<64-hex>#<json>`` and
   records exact source license metadata (``US Public Domain (17 U.S.C. 105)``).
"""

from __future__ import annotations

import csv
import gc
import json
import re
import sqlite3
import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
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
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors._enforcement_dates import (
    capture_day,
    check_enforcement_dates,
    enforcement_date,
    parse_enforcement_date,
)
from spicyentities.connectors._io import (
    clean_text,
    compact_json,
    open_bounded_duckdb,
    register_parquet_view,
)
from spicyentities.connectors._wave3c_archives import (
    assert_safe_local_path,
    iter_safe_zip_members,
    open_bounded_gzip_text,
)
from spicyentities.connectors._wavec_common import (
    assert_no_forbidden_columns,
    assert_statutory_walls_on_pin,
    has_corporate_or_institutional_marker,
    is_natural_person_or_placeholder_org,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

ENFORCEMENT_TRACKER_METHOD_VERSION = "enforcement-tracker-connector@1.2"
ENFORCEMENT_TRACKER_ASSERTER = "federal:agency-enforcement"
ENFORCEMENT_TRACKER_LOCATOR_NS = "agency-enforcement"
ENFORCEMENT_TRACKER_LOCATOR_TABLE = "agency_enforcement_actions"
US_PUBLIC_DOMAIN_LICENSE = "US Public Domain (17 U.S.C. 105)"

# Verified against RefSpec Agency Registry View 1.9 (spicyentities.agencies.load_agency_view).
ENFORCEMENT_AGENCY_SLUGS: Mapping[str, str] = {
    "sec": "securities-and-exchange-commission",
    "ftc": "federal-trade-commission",
    "cftc": "commodity-futures-trading-commission",
    "cfpb": "consumer-financial-protection-bureau",
    "fec": "federal-election-commission",
    "epa": "environmental-protection-agency",
    "msha": "mine-safety-and-health-administration",
    "bsee": "safety-and-environmental-enforcement-bureau",
    "nhtsa": "national-highway-traffic-safety-administration",
    "cms": "centers-for-medicare-medicaid-services",
    "hhs_oig": "inspector-general-office-health-and-human-services-department",
    "trade_gov": "international-trade-administration",
    "bis": "industry-and-security-bureau",
    "ofac": "foreign-assets-control-office",
    "doj": "justice-department",
    "fed_reserve": "federal-reserve-system",
    "occ": "comptroller-of-the-currency",
    "fdic": "federal-deposit-insurance-corporation",
    "ncua": "national-credit-union-administration",
    "ofccp": "federal-contract-compliance-programs-office",
    "state": "state-department",
}

SOURCE_LICENSE_METADATA: Mapping[str, Mapping[str, str]] = {
    key: {
        "agency_slug": slug,
        "license": US_PUBLIC_DOMAIN_LICENSE,
        "publisher_tier": "direct_gov_public_domain",
    }
    for key, slug in ENFORCEMENT_AGENCY_SLUGS.items()
}

# RefSpec / guards identifier regexes for direct linkage on enforcement_action_against objects.
_CMS_CCN_RE = re.compile(r"^[0-9A-Z]{6}$")
_NPI_RE = re.compile(r"^[0-9]{10}$")
_EPA_FRS_RE = re.compile(r"^1100[0-9]{8}$")
_SEC_CIK_RE = re.compile(r"^[0-9]{10}$")
_SAM_UEI_RE = re.compile(r"^[A-Z0-9]{12}$")
_LEI_RE = re.compile(r"^[A-Z0-9]{18}[0-9]{2}$")
_FDIC_CERT_RE = re.compile(r"^[1-9][0-9]{0,5}$")
_NCUA_CHARTER_RE = re.compile(r"^[1-9][0-9]{0,6}$")
_EIN_RE = re.compile(r"^[0-9]{9}$")

# Contact / personal PII scrubbing regexes.
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+?1[-.\s]?)?(?:\([2-9]\d{2}\)|[2-9]\d{2})[-.\s]\d{3}[-.\s]\d{4}(?!\d)"
)
_SSN_RE = re.compile(r"(?<!\d)\d{3}-\d{2}-\d{4}(?!\d)")
_PO_BOX_OR_STREET_RE = re.compile(
    r"(?i)\b(?:\d{1,6}\s+[A-Za-z0-9.\s]{2,40}\s+"
    r"(?:street|st\.?|avenue|ave\.?|road|rd\.?|boulevard|blvd\.?|drive|dr\.?|"
    r"lane|ln\.?|court|ct\.?|circle|cir\.?|way|parkway|pkwy\.?|trlr\.?|apt\.?)"
    r"|p\.?\s*o\.?\s*box\s+\d+)\b"
)
_INMATE_RE = re.compile(r"(?i)\b(?:inmate\s+number|u\.s\.\s+penitentiary|federal\s+prison)\b")

# Disallowed third-party mirrors, CC-BY-NC files, and local_validation enclaves for direct .gov connector.
_DISALLOWED_SOURCE_RE = re.compile(
    r"(?i)(?:bunkum|labordata|datadesk|third_party_mirror|unverified_third_party_mirror|"
    r"local_validation|corpfam|corp[\s_-]*fam|pslf|littlesis|icij|offshore_leaks|"
    r"discern|opensanctions|uva_duke|corp-crime|tracker_radar|ddg_tracker|getsnitching|"
    r"justanesta|rule703|cyber_fca_settlement|opendatafoundation)"
)

_PIN_FAMILY_PREFIXES: tuple[tuple[str, str], ...] = (
    ("sec_enforcement", "sec"),
    ("ftc_enforcement", "ftc"),
    ("cftc_enforcement", "cftc"),
    ("cfpb_enforcement", "cfpb"),
    ("fec_enforcement", "fec"),
    ("epa_echo", "epa"),
    ("msha_enforcement", "msha"),
    ("bsee_enforcement", "bsee"),
    ("nhtsa_enforcement", "nhtsa"),
    ("cms_nhp", "cms"),
    ("oig_leie", "hhs_oig"),
    ("trade_gov_csl", "trade_gov"),
    ("bis_enforcement", "bis"),
    ("ofac_penalties", "ofac"),
    ("occ_enforcement", "occ"),
    ("fed_reserve_enforcement", "fed_reserve"),
    ("fdic_failed_banks", "fdic"),
    ("ncua_enforcement", "ncua"),
    ("ofccp_enforcement", "ofccp"),
)

# EPA case-level milestones, in order of preference. Status changes, data
# entry and closure are not evidence of an order or complaint.
_EPA_MILESTONES = {"CAFO": 0, "FOE": 0, "CPOA": 1, "CMF": 1}


_EXTRA_ORG_TOKENS: frozenset[str] = frozenset(
    {
        "airlines",
        "airline",
        "airways",
        "aviation",
        "bancorp",
        "bankshares",
        "brokerage",
        "centre",
        "clinic",
        "coal",
        "construction",
        "consulting",
        "credit",
        "dental",
        "energy",
        "exploration",
        "finance",
        "financial",
        "foundation",
        "health",
        "healthcare",
        "hospital",
        "hospice",
        "industries",
        "insurance",
        "international",
        "labs",
        "laboratory",
        "laboratories",
        "logistics",
        "manufacturing",
        "medical",
        "mining",
        "motors",
        "nursing",
        "offshore",
        "oil",
        "petroleum",
        "pharma",
        "pharmaceutical",
        "pharmaceuticals",
        "pharmacy",
        "pipeline",
        "production",
        "rehab",
        "rehabilitation",
        "resources",
        "securities",
        "services",
        "shipping",
        "solutions",
        "systems",
        "technologies",
        "telecom",
        "therapeutics",
        "trading",
        "transportation",
        "union",
        "utilities",
    }
)

_FEC_CMTE_RE = re.compile(r"^C[0-9]{8}$")
_PO_BOX_ONLY_RE = re.compile(r"(?i)\bp\.?\s*o\.?\s*box\s+\d+\b")
_KNOWN_HEADER_TOKENS: frozenset[str] = frozenset(
    {
        "date", "title", "name", "company", "company_name", "mfr_txt", "compname",
        "respondent", "respondents", "entity_name", "primary_title", "c1",
        "violator_name", "case_number", "activity_id", "busname", "provider name",
    }
)
_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()
_SQLITE_BATCH_SIZE = 20_000
_ARROW_BATCH_SIZE = 25_000
_PARQUET_STREAM_BATCH_ROWS = 10_000
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)
_ENF_REL_STAGE_DB_NAME = "enforcement_tracker_rel_stage.sqlite"


def _date_to_days(d: date | None) -> int | None:
    return (d.toordinal() - _EPOCH_ORDINAL) if d is not None else None


def _ensure_csv_field_size_limit() -> None:
    """Safely raise Python's CSV field-size ceiling to 10 MiB before reading wide CSV fields."""
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        try:
            csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)
        except OverflowError:
            csv.field_size_limit(min(_CSV_FIELD_SIZE_LIMIT, (1 << 31) - 1))


def _scrub_pii_text(value: object, *, max_len: int = 240, strip_street: bool = False) -> str:
    """Clean text and redact personal contact PII (emails, phones, SSNs, P.O. boxes).

    Street-number stripping is opt-in (``strip_street=True``) so legitimate
    street-named corporations (e.g. ``14 LAWRENCE AVE PHARMA``) are not mangled,
    while dedicated address columns are never read.
    """
    text = clean_text(value)
    if not text:
        return ""
    text = _EMAIL_RE.sub("", text)
    text = _PHONE_RE.sub("", text)
    text = _SSN_RE.sub("", text)
    text = _PO_BOX_ONLY_RE.sub("", text)
    if strip_street:
        text = _PO_BOX_OR_STREET_RE.sub("", text)
    text = clean_text(text).strip(" ,;|-:")
    return text[:max_len]


def _assert_direct_gov_pin_safe(pin_key: str, pin: ConnectorInputPin) -> None:
    """Fail closed on remote URIs, symlinks/symlink ancestors, statutory-wall tables, mirrors, or enclaves."""
    p = assert_safe_local_path(pin.path, label=f"enforcement_tracker[{pin_key}]")
    for probe in (pin_key, pin.system, pin.scope, str(p), str(p.resolve()), pin.source_url or ""):
        if _DISALLOWED_SOURCE_RE.search(probe):
            raise ValueError(
                f"EnforcementTrackerConnector accepts direct .gov public-domain feeds only; "
                f"refused mirror/non-commercial/enclave input {pin_key!r} ({probe!r})"
            )
    assert_statutory_walls_on_pin(pin_key, pin, connector_name="enforcement_tracker")


def _is_org_respondent(raw_name: object, *, strict_corporate: bool = False) -> bool:
    """Return True iff ``raw_name`` represents an organization/facility rather than a natural person."""
    cleaned = _scrub_pii_text(raw_name)
    if not cleaned or len(cleaned) < 2:
        return False
    if _INMATE_RE.search(cleaned):
        return False
    if is_natural_person_or_placeholder_org(cleaned):
        return False
    norm = normalize_name(cleaned)
    if not norm or norm.isdigit() or len(norm) < 2:
        return False
    if has_corporate_or_institutional_marker(cleaned):
        return True
    if sdp.non_person_reason(cleaned) == "organization":
        return True
    if strict_corporate:
        return False
    toks = set(norm.split())
    if toks & _EXTRA_ORG_TOKENS:
        return True
    return False


def _detect_pin_family(pin_key: str, pin: ConnectorInputPin) -> str | None:
    lower_key = pin_key.lower()
    for prefix, family in _PIN_FAMILY_PREFIXES:
        if lower_key == prefix or lower_key.startswith((f"{prefix}:", f"{prefix}/", f"{prefix}_")):
            return family
    scope_l = pin.scope.lower()
    for prefix, family in _PIN_FAMILY_PREFIXES:
        if prefix in scope_l:
            return family
    return None


def _check_enf_columns(view_name: str, cols: list[str]) -> None:
    """Enforce 52 U.S.C. & 5 U.S.C. column walls while allowing raw OIG LEIE 'DOB' column that is stripped."""
    cleaned = {clean_text(c).lower() for c in cols if clean_text(c)}
    # Raw HHS OIG LEIE UPDATED.csv includes a DOB column on individual rows; our OIG filter strictly
    # drops every row where DOB or personal name fields are populated.
    cleaned.discard("dob")
    assert_no_forbidden_columns(
        cleaned,
        connector_name="enforcement_tracker",
        view_name=view_name,
    )


def _iter_records_from_file(
    path: Path,
    *,
    delimiter: str = ",",
    zip_member_filter: tuple[str, ...] = (),
    headerless: bool = False,
    max_rows: int | None = None,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Stream ``(row_locator, record_dict)`` from CSV, CSV.GZ, JSONL(.GZ), ZIP, or Parquet."""
    name_l = path.name.lower()
    emitted = 0

    if name_l.endswith(".parquet"):
        con = open_bounded_duckdb(preserve_insertion_order=True)
        try:
            register_parquet_view(con, "enf_pq", path, reject_symlinks=True, require_file=True)
            cols = [str(r[0]) for r in con.execute("DESCRIBE enf_pq").fetchall()]
            _check_enf_columns(path.name, cols)
            sql = "SELECT * FROM enf_pq" + (f" LIMIT {int(max_rows)}" if max_rows is not None else "")
            reader = con.execute(sql).to_arrow_reader(batch_size=_PARQUET_STREAM_BATCH_ROWS)
            idx = 0
            try:
                for batch in reader:
                    for row in batch.to_pylist():
                        idx += 1
                        yield f"parquet:row={idx}", row
            finally:
                reader.close()
        finally:
            con.close()
        return

    if name_l.endswith((".jsonl", ".jsonl.gz")):
        fh_ctx = (
            open_bounded_gzip_text(path, encoding="utf-8")
            if name_l.endswith(".gz")
            else path.open("rt", encoding="utf-8", errors="replace")
        )
        seen_keys: set[str] = set()
        with fh_ctx as fh:
            for idx, line in enumerate(fh, start=1):
                if max_rows is not None and emitted >= max_rows:
                    return
                line_s = line.strip()
                if not line_s:
                    continue
                obj = json.loads(line_s)
                if isinstance(obj, dict):
                    unseen = [str(k) for k in obj.keys() if clean_text(k).lower() not in seen_keys]
                    if unseen:
                        _check_enf_columns(path.name, unseen)
                        seen_keys.update(clean_text(k).lower() for k in unseen)
                    emitted += 1
                    yield f"jsonl:line={idx}", obj
        return

    if name_l.endswith(".zip"):
        _ensure_csv_field_size_limit()
        for member, text_mf in iter_safe_zip_members(
            path,
            member_filter=zip_member_filter,
            allowed_suffixes=(".csv", ".txt", ".tsv"),
            encoding="utf-8-sig",
        ):
            first_line = text_mf.readline()
            if not first_line:
                continue
            ml = member.lower()
            det_delim = delimiter
            if ml.endswith(".tsv") or (headerless and "\t" in first_line) or (
                "\t" in first_line and first_line.count("\t") >= first_line.count(",")
            ):
                det_delim = "\t"
            elif "|" in first_line and first_line.count("|") > first_line.count(","):
                det_delim = "|"
            first_vals = next(csv.reader([first_line], delimiter=det_delim), [])
            first_clean = [clean_text(h) for h in first_vals]
            is_hdrless = headerless and not any(h.lower() in _KNOWN_HEADER_TOKENS for h in first_clean if h)
            if is_hdrless:
                if max_rows is not None and emitted >= max_rows:
                    return
                if first_vals:
                    emitted += 1
                    yield f"{Path(member).name}:line=1", {
                        f"col_{i}": v for i, v in enumerate(first_vals)
                    }
                reader = csv.reader(text_mf, delimiter=det_delim)
                for r_idx, vals in enumerate(reader, start=2):
                    if max_rows is not None and emitted >= max_rows:
                        return
                    if not vals:
                        continue
                    emitted += 1
                    yield f"{Path(member).name}:line={r_idx}", {
                        f"col_{i}": v for i, v in enumerate(vals)
                    }
            else:
                if first_clean and any(first_clean):
                    _check_enf_columns(f"{path.name}:{member}", first_clean)
                reader = csv.reader(text_mf, delimiter=det_delim)
                for r_idx, vals in enumerate(reader, start=2):
                    if max_rows is not None and emitted >= max_rows:
                        return
                    if not vals:
                        continue
                    row_dict = {
                        first_clean[i] if i < len(first_clean) and first_clean[i] else f"col_{i}": v
                        for i, v in enumerate(vals)
                    }
                    emitted += 1
                    yield f"{Path(member).name}:line={r_idx}", row_dict
        return

    # Plain CSV/TSV or .GZ
    _ensure_csv_field_size_limit()
    fh_ctx = (
        open_bounded_gzip_text(path, encoding="utf-8-sig")
        if name_l.endswith(".gz")
        else path.open("rt", encoding="utf-8-sig", errors="replace", newline="")
    )
    with fh_ctx as fh:
        if headerless:
            first_line = fh.readline()
            if not first_line:
                return
            det_delim = (
                "\t"
                if ("\t" in first_line and (headerless or first_line.count("\t") >= first_line.count(",")))
                else delimiter
            )
            first_vals = next(csv.reader([first_line], delimiter=det_delim), [])
            first_clean = [clean_text(h) for h in first_vals]
            if not any(h.lower() in _KNOWN_HEADER_TOKENS for h in first_clean if h):
                if max_rows is None or emitted < max_rows:
                    emitted += 1
                    yield "csv:line=1", {f"col_{i}": v for i, v in enumerate(first_vals)}
                for idx, vals in enumerate(csv.reader(fh, delimiter=det_delim), start=2):
                    if max_rows is not None and emitted >= max_rows:
                        return
                    if not vals:
                        continue
                    emitted += 1
                    yield f"csv:line={idx}", {f"col_{i}": v for i, v in enumerate(vals)}
                return
            _check_enf_columns(path.name, first_clean)
            for idx, vals in enumerate(csv.reader(fh, delimiter=det_delim), start=2):
                if max_rows is not None and emitted >= max_rows:
                    return
                if not vals:
                    continue
                emitted += 1
                yield f"csv:line={idx}", {
                    first_clean[i] if i < len(first_clean) and first_clean[i] else f"col_{i}": v
                    for i, v in enumerate(vals)
                }
            return

        reader = csv.DictReader(fh, delimiter=delimiter)
        if reader.fieldnames:
            _check_enf_columns(path.name, [clean_text(c) for c in reader.fieldnames])
        for idx, row in enumerate(reader, start=2):
            if max_rows is not None and emitted >= max_rows:
                return
            emitted += 1
            yield f"csv:line={idx}", dict(row)


def _stage_epa_milestones(con: sqlite3.Connection, path: Path, listed_on: date) -> None:
    """Index only this archive's formal case dates, using the bounded scratch database."""
    con.execute("DROP TABLE IF EXISTS milestones")
    con.execute("""
        CREATE TABLE milestones (
            activity TEXT, case_no TEXT, priority INTEGER, day TEXT, code TEXT, locator TEXT
        )
    """)

    def dates():
        for locator, row in _iter_records_from_file(path, zip_member_filter=("case_milestones.csv",)):
            if locator.split(":", 1)[0].lower() != "case_milestones.csv":
                continue
            fields = {k.lower(): v for k, v in row.items()}
            code = clean_text(fields.get("sub_activity_type_code"))
            if code not in _EPA_MILESTONES:
                continue
            activity = clean_text(fields.get("activity_id"))
            case_no = clean_text(fields.get("case_number"))
            day = parse_enforcement_date(fields.get("actual_date"), max_date=listed_on)
            if activity and case_no and day:
                yield activity, case_no, _EPA_MILESTONES[code], day.isoformat(), code, locator

    con.executemany("INSERT INTO milestones VALUES (?, ?, ?, ?, ?, ?)", dates())
    con.execute("CREATE INDEX case_dates ON milestones(activity, case_no, priority)")


def _epa_case_date(con: sqlite3.Connection, row: Mapping[str, Any]) -> tuple[date, dict[str, str]] | None:
    # ACTIVITY_ID links the formal case tables. Require the case number to agree
    # too. A facility identifier alone must never transfer another case's date.
    fields = {k.lower(): v for k, v in row.items()}
    result = con.execute(
        """
        SELECT day, MAX(day) OVER (PARTITION BY priority), code, locator
        FROM milestones WHERE activity = ? AND case_no = ?
        ORDER BY priority, day, code, locator LIMIT 1
        """,
        (clean_text(fields.get("activity_id")), clean_text(fields.get("case_number"))),
    ).fetchone()
    if not result or result[0] != result[1]:
        return None
    day, _, code, locator = result
    return date.fromisoformat(day), {"date_field": "actual_date", "milestone": code, "date_row": locator}


def _resolve_csl_agency_slug(source_text: str) -> str:
    s = clean_text(source_text).lower()
    if "ofac" in s or "sdn" in s or "treasury" in s or "foreign assets" in s:
        return ENFORCEMENT_AGENCY_SLUGS["ofac"]
    if "bis" in s or "industry and security" in s or "entity list" in s or "denied persons" in s or "unverified" in s:
        return ENFORCEMENT_AGENCY_SLUGS["bis"]
    if "state department" in s or "nonproliferation" in s or "itar" in s or "aeca" in s:
        return ENFORCEMENT_AGENCY_SLUGS["state"]
    return ENFORCEMENT_AGENCY_SLUGS["trade_gov"]


def _extract_row_target(
    family: str,
    row: Mapping[str, Any],
    *,
    listed_on: date,
) -> tuple[str, str, str, str | None, date, str, str, dict[str, Any]] | None:
    """Map one raw enforcement row into ``(agency_slug, obj_sys, obj_id, obj_mention, vfrom, vbasis, role_detail, meta)``."""
    # FDIC's single-byte nonbreaking spaces decode as replacement characters in UTF-8.
    ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
    if family == "fdic":
        ci = {k.strip("\ufffd "): clean_text(v).strip("\ufffd ") for k, v in ci.items()}

    def _get(*names: str) -> str:
        for n in names:
            val = ci.get(n.lower())
            if val is not None:
                s = clean_text(val)
                if s:
                    return s
        return ""

    # 1. HHS OIG LEIE — STRICT ORG-ONLY FILTER (0 individual leaks!)
    if family == "hhs_oig":
        lastname = _get("lastname", "last_name")
        firstname = _get("firstname", "first_name")
        midname = _get("midname", "middle_name")
        dob = _get("dob", "birth_date", "date_of_birth")
        busname = _scrub_pii_text(_get("busname", "business_name", "org_name"))
        if lastname or firstname or midname or dob:
            return None
        if not busname or not _is_org_respondent(busname):
            return None
        npi = _get("npi")
        excl_type = _scrub_pii_text(_get("excltype", "exclusion_type"), max_len=60) or "oig_leie"
        excl_date, vbasis, evidence = enforcement_date(ci, ("excldate", "excl_date", "exclusion_date"), listed_on)
        if _NPI_RE.fullmatch(npi) and npi != "0000000000":
            obj_sys, obj_id, obj_mention = "npi", npi, None
        else:
            obj_sys = "org_mention"
            obj_id = mention_identifier("enf-oig-leie", busname)
            obj_mention = busname
        role_detail = f"source=hhs_oig_leie;excl_type={excl_type}"
        meta = {**evidence, "action_type": excl_type, "specialty": _scrub_pii_text(_get("specialty"), max_len=80)}
        return (
            ENFORCEMENT_AGENCY_SLUGS["hhs_oig"],
            obj_sys,
            obj_id,
            obj_mention,
            excl_date,
            vbasis,
            role_detail,
            meta,
        )

    # 2. Trade.gov Consolidated Screening List — STRICT ORG-ONLY FILTER (0 individual leaks!)
    if family == "trade_gov":
        rec_type = _get("type").lower()
        if rec_type in {"individual", "person", "natural person"}:
            return None
        # Personal biographic fields ALWAYS indicate a natural person (even when type is blank on BIS EL!)
        if _get("dates_of_birth", "places_of_birth", "citizenships", "nationalities"):
            return None
        raw_name = _scrub_pii_text(_get("name", "entity_name"))
        if not raw_name:
            return None
        # When type is blank, require strict corporate/institutional proof (blocks blank-type BIS individuals!)
        if rec_type not in {"entity", "vessel", "aircraft"}:
            if not _is_org_respondent(raw_name, strict_corporate=True):
                return None
        else:
            if not _is_org_respondent(raw_name, strict_corporate=False):
                # Allow non-US sanctioned entities/vessels/aircraft that are NOT detected as natural persons
                if _INMATE_RE.search(raw_name) or is_natural_person_or_placeholder_org(raw_name):
                    return None
                if rec_type == "entity" and sdp.non_person_reason(raw_name) is None:
                    # Guard against mislabeled person names in CSL entity rows regardless of word count
                    if not has_corporate_or_institutional_marker(raw_name):
                        return None
        source_list = _get("source")
        agency_slug = _resolve_csl_agency_slug(source_list)
        start_d, vbasis, evidence = enforcement_date(ci, ("start_date", "effective_date", "listing_date"), listed_on)
        csl_id = _scrub_pii_text(_get("_id", "entity_number"), max_len=80)
        programs = _scrub_pii_text(_get("programs"), max_len=120)
        safe_rec_type = _scrub_pii_text(rec_type, max_len=40) or "entity"
        obj_sys = "org_mention"
        obj_id = mention_identifier("enf-csl", raw_name)
        role_detail = f"source=trade_gov_csl;type={safe_rec_type}" + (
            f";programs={programs}" if programs else ""
        )
        meta = {**evidence, "csl_id": csl_id, "source_list": _scrub_pii_text(source_list, max_len=120)}
        return (agency_slug, obj_sys, obj_id, raw_name, start_d, vbasis, role_detail, meta)

    # 3. CMS Nursing Home Penalties -> validated 6-char cms_ccn!
    if family == "cms":
        ccn = _get("cms certification number (ccn)", "ccn", "cms_ccn").upper()
        prov = _scrub_pii_text(_get("provider name", "provider_name"))
        if not ccn and not prov:
            return None
        pen_date, vbasis, evidence = enforcement_date(ci, ("penalty date", "penalty_date"), listed_on)
        pen_type = _scrub_pii_text(_get("penalty type", "penalty_type"), max_len=60) or "penalty"
        fine_amt = _scrub_pii_text(_get("fine amount", "fine_amount"), max_len=40)
        fine_id = _scrub_pii_text(_get("fine id", "fine_id"), max_len=80)
        if _CMS_CCN_RE.fullmatch(ccn) and ccn != "000000":
            obj_sys, obj_id, obj_mention = "cms_ccn", ccn, None
        elif prov and _is_org_respondent(prov):
            obj_sys, obj_id, obj_mention = "org_mention", mention_identifier("enf-cms-nhp", prov), prov
        else:
            return None
        role_detail = f"source=cms_nhp;penalty_type={pen_type}" + (
            f";fine_usd={fine_amt}" if fine_amt else ""
        )
        meta = {**evidence, "fine_id": fine_id, "penalty_type": pen_type}
        return (
            ENFORCEMENT_AGENCY_SLUGS["cms"],
            obj_sys,
            obj_id,
            obj_mention,
            pen_date,
            vbasis,
            role_detail,
            meta,
        )

    # 4. EPA ECHO (CASE_FACILITIES / CASE_DEFENDANTS / CASE_ENFORCEMENTS) -> epa_frs or org_mention
    if family == "epa":
        frs = _get("registry_id", "facility_uin", "epa_frs")
        resp = _scrub_pii_text(
            _get("defendant_name", "facility_name", "case_name", "activity_name", "enf_conclusion_name")
        )
        case_no = _scrub_pii_text(_get("case_number", "activity_id", "enf_identifier"), max_len=80)
        enf_date, vbasis, evidence = enforcement_date(
            ci,
            ("settlement_entered_date", "settlement_lodged_date", "achieved_date",
             "enforcement_action_date", "order_date", "filing_date", "action_date"),
            listed_on,
        )
        if _EPA_FRS_RE.fullmatch(frs):
            obj_sys, obj_id, obj_mention = "epa_frs", frs, None
        elif resp and _is_org_respondent(resp):
            obj_sys, obj_id, obj_mention = "org_mention", mention_identifier("enf-epa-echo", resp), resp
        else:
            return None
        enf_type = _scrub_pii_text(_get("enf_type_desc", "activity_type_desc", "statute"), max_len=80) or "civil_enforcement"
        role_detail = f"source=epa_echo;action={enf_type}"
        meta = {**evidence, "case_number": case_no}
        return (
            ENFORCEMENT_AGENCY_SLUGS["epa"],
            obj_sys,
            obj_id,
            obj_mention,
            enf_date,
            vbasis,
            role_detail,
            meta,
        )

    # 5. FEC Legal Dockets (MURs / ADRs / Admin Fines — 0 contributor/Schedule A!)
    if family == "fec":
        raw_cmte = _get("committee_id").upper()
        cmte_id = _scrub_pii_text(raw_cmte, max_len=40) if _FEC_CMTE_RE.fullmatch(raw_cmte) else ""
        case_no = _scrub_pii_text(_get("case_serial", "no", "doc_id", "case_number"), max_len=80)
        name = _scrub_pii_text(_get("name", "committee_name", "respondent_name"))
        # For MURs / ADRs JSONL, respondents may be in a list field
        if not name and isinstance(row.get("respondents"), list):
            for cand in row["respondents"]:
                cand_s = _scrub_pii_text(cand)
                if cand_s and _is_org_respondent(cand_s):
                    name = cand_s
                    break
        enf_date, vbasis, evidence = enforcement_date(
            ci, ("final_determination_date", "filing_date", "open_date", "close_date"), listed_on,
        )
        # Note: fec_committee is not in enforcement_action_against object systems, so use org_mention
        # unless corroborated to sam/sec/lei/ein; preserve validated committee_id in evidence_locator metadata!
        target_name = name or (f"FEC Committee {cmte_id}" if cmte_id else "")
        if not target_name or (not cmte_id and not _is_org_respondent(target_name)):
            return None
        obj_sys = "org_mention"
        obj_id = mention_identifier("enf-fec-legal", target_name)
        docket_type = _scrub_pii_text(_get("type"), max_len=60) or "fec_legal"
        role_detail = f"source=fec_legal;docket_type={docket_type}" + (
            f";committee_id={cmte_id}" if cmte_id else ""
        )
        meta = {**evidence, "case_id": case_no, "committee_id": cmte_id}
        return (
            ENFORCEMENT_AGENCY_SLUGS["fec"],
            obj_sys,
            obj_id,
            target_name,
            enf_date,
            vbasis,
            role_detail,
            meta,
        )

    # 6. MSHA / BSEE / NHTSA / SEC / FTC / CFTC / CFPB / BIS / OFAC / OCC / Fed / FDIC / NCUA / OFCCP
    agency_slug = ENFORCEMENT_AGENCY_SLUGS.get(family)
    if agency_slug is None:
        return None

    # Special handling for BSEE header-in-row-1 quirk (c1 == 'Operator Name and Case No.')
    if family == "bsee" and _get("c1").lower().startswith("operator name"):
        return None

    # Headerless NHTSA FLAT_RCL (29 cols: col_7=manufacturer, col_12/15/8=date, col_1=campaign)
    # vs FLAT_INV (11 cols: col_5=manufacturer, col_6=open_date, col_0=inv_id)
    if family == "nhtsa" and "col_5" in ci:
        is_rcl = "col_15" in ci or len(ci) >= 20
        resp_raw = _get("col_7", "col_14") if is_rcl else _get("col_5")
    else:
        resp_raw = _get(
            "violator_name",
            "current_controller_name",
            "bus_asc_name",
            "mfr_txt",
            "compname",
            "company",
            "company_name",
            "bank name",
            "institution_name",
            "entity_name",
            "respondent",
            "respondents",
            "primary_title",
            "entity_or_title",
            "mattername",
            "title",
            "name",
            "c1",
            "col_5",
        )
    # Strip trailing release annotations like " | Release No. | ..." in SEC trading suspensions
    if "|" in resp_raw:
        resp_raw = clean_text(resp_raw.split("|", 1)[0])
    resp = _scrub_pii_text(resp_raw)
    if not resp or not _is_org_respondent(resp):
        return None

    # Optional direct registered identifier check
    obj_sys = "org_mention"
    obj_id = mention_identifier(f"enf-{family}", resp)
    obj_mention: str | None = resp

    raw_cik = _get("cik", "sec_cik")
    raw_cik_stripped = raw_cik.lstrip("0")
    cik = (
        raw_cik_stripped.zfill(10)
        if (
            raw_cik.isascii()
            and raw_cik.isdigit()
            and 1 <= len(raw_cik_stripped) <= 10
        )
        else ""
    )
    uei = _get("uei", "sam_uei").upper()
    lei = _get("lei").upper()
    ein_digits = re.sub(r"\D+", "", _get("ein", "fein"))
    cert = _get("cert", "fdic_cert")
    ncua_ch = _get("charter_number", "ncua_charter")
    if cik and _SEC_CIK_RE.fullmatch(cik) and cik != "0000000000":
        obj_sys, obj_id, obj_mention = "sec", cik, None
    elif uei and _SAM_UEI_RE.fullmatch(uei):
        obj_sys, obj_id, obj_mention = "sam", uei, None
    elif lei and _LEI_RE.fullmatch(lei):
        obj_sys, obj_id, obj_mention = "lei", lei, None
    elif cert and _FDIC_CERT_RE.fullmatch(cert):
        obj_sys, obj_id, obj_mention = "fdic_cert", cert, None
    elif ncua_ch and _NCUA_CHARTER_RE.fullmatch(ncua_ch):
        obj_sys, obj_id, obj_mention = "ncua_charter", ncua_ch, None
    elif ein_digits and _EIN_RE.fullmatch(ein_digits) and ein_digits not in {"000000000", "999999999"}:
        obj_sys, obj_id, obj_mention = "ein", ein_digits, None

    if family == "fdic":
        fields = ("faildate", "closing date", "closing_date", "resdate", "effective_date", "date")
    elif family == "nhtsa" and "col_5" in ci:
        fields = ("col_12", "col_15", "col_16", "col_8") if is_rcl else ("col_6", "col_7")
    else:
        fields = (
            "action_date", "order_date", "date_of_order", "date_issued", "filing_date",
            "filed_date", "date_filed", "matterenforcementdate", "inc_issue_date",
            "inc_date", "effective_date", "date",
            "insp_end_date", "col1", "col_6",
        )
    enf_date, vbasis, evidence = enforcement_date(ci, fields, listed_on)
    case_id = _scrub_pii_text(
        _get(
            "case_number",
            "matternumber",
            "col_1" if (family == "nhtsa" and ("col_15" in ci or len(ci) >= 20)) else "col_0",
            "violation_no",
            "event_nbr",
            "assess_case_no",
            "id_number",
            "mms_company_num",
            "campno",
            "docket_number",
            "col_0",
        ),
        max_len=80,
    )
    action_type = _scrub_pii_text(
        _get(
            "matter enforcement type",
            "matterenforcementtype",
            "action_type",
            "order_type",
            "primary_action_cd",
            "c4",
        ),
        max_len=80,
    ) or f"{family}_enforcement"
    role_detail = f"source={family}_gov;action={action_type}"
    meta = {**evidence, "case_id": case_id, "action_type": action_type}
    return (agency_slug, obj_sys, obj_id, obj_mention, enf_date, vbasis, role_detail, meta)


def _sqlite_enf_rows_to_arrow_table(
    cur: sqlite3.Cursor,
    *,
    connector_name: str,
) -> pa.Table:
    """Stream aggregated SQLite rows into ``REL_CLAIM_SCHEMA`` RecordBatches with fail-closed PII checks."""
    batches: list[pa.RecordBatch] = []
    while True:
        chunk = cur.fetchmany(_ARROW_BATCH_SIZE)
        if not chunk:
            break
        n = len(chunk)
        cols = list(zip(*chunk, strict=True))
        # Fail-closed PII sanity assertion on every emitted text field inside each bounded batch.
        for field_name, col_vals in (
            ("object_mention_text", cols[4]),
            ("role_detail", cols[11]),
            ("evidence_locator", cols[12]),
        ):
            for val in col_vals:
                if val and (_EMAIL_RE.search(val) or _PHONE_RE.search(val) or _SSN_RE.search(val)):
                    raise StatutoryWallViolationError(
                        f"Personal contact PII detected in {connector_name}.{field_name}: {val!r}"
                    )
        batches.append(
            pa.RecordBatch.from_arrays(
                [
                    pa.array(["enforcement_action_against"] * n, type=pa.string()),
                    pa.array(["organization"] * n, type=pa.string()),
                    pa.array(cols[0], type=pa.string()),
                    pa.array(cols[1], type=pa.string()),
                    pa.nulls(n, type=pa.string()),
                    pa.array(["organization"] * n, type=pa.string()),
                    pa.array(cols[2], type=pa.string()),
                    pa.array(cols[3], type=pa.string()),
                    pa.array(cols[4], type=pa.string()),
                    pa.array(cols[5], type=pa.date32()),
                    pa.array(cols[6], type=pa.date32()),
                    pa.array(cols[7], type=pa.string()),
                    pa.array(cols[8], type=pa.date32()),
                    pa.array(cols[9], type=pa.date32()),
                    pa.array(cols[10], type=pa.int64()),
                    pa.array(cols[11], type=pa.string()),
                    pa.array([ENFORCEMENT_TRACKER_ASSERTER] * n, type=pa.string()),
                    pa.array([ENFORCEMENT_TRACKER_METHOD_VERSION] * n, type=pa.string()),
                    pa.array(cols[12], type=pa.string()),
                    pa.array(cols[13], type=pa.string()),
                    pa.array(["publishable"] * n, type=pa.string()),
                    pa.array(cols[14], type=pa.string()),
                ],
                schema=REL_CLAIM_SCHEMA,
            )
        )
    if not batches:
        return REL_CLAIM_SCHEMA.empty_table()
    return pa.Table.from_batches(batches, schema=REL_CLAIM_SCHEMA)


def _aggregate_staged_enf_rels(
    sql_con: sqlite3.Connection,
    *,
    connector_name: str,
) -> pa.Table:
    """Aggregate ``rel_stage`` deterministically in SQLite (preserving open-ended NULL ``valid_through``)."""
    sql_con.execute(
        """
        CREATE TABLE rel_agg_keys AS
        SELECT
            COALESCE(MIN(CASE WHEN validity_basis = 'stated' THEN seq END), MIN(seq)) AS first_seq,
            COUNT(*) AS observation_count,
            MIN(valid_from) AS valid_from,
            CASE
                WHEN COUNT(*) > COUNT(valid_through) THEN NULL
                ELSE MAX(valid_through)
            END AS valid_through,
            MIN(first_observed_on) AS first_observed_on,
            MAX(last_observed_on) AS last_observed_on
        FROM rel_stage
        GROUP BY
            subject_system,
            subject_identifier,
            object_system,
            object_identifier,
            valid_from
        """
    )
    cur = sql_con.execute(
        """
        SELECT
            s.subject_system,
            s.subject_identifier,
            s.object_system,
            s.object_identifier,
            s.object_mention_text,
            k.valid_from,
            k.valid_through,
            s.validity_basis,
            k.first_observed_on,
            k.last_observed_on,
            k.observation_count,
            s.role_detail,
            s.evidence_locator,
            s.assertion_basis,
            s.source_sha256
        FROM rel_agg_keys AS k
        JOIN rel_stage AS s ON s.seq = k.first_seq
        ORDER BY
            s.subject_system,
            s.subject_identifier,
            s.object_system,
            s.object_identifier,
            k.valid_from
        """
    )
    try:
        return _sqlite_enf_rows_to_arrow_table(cur, connector_name=connector_name)
    finally:
        cur.close()


@dataclass(frozen=True, slots=True)
class EnforcementTrackerConnector:
    """Declarative Wave 3C connector for direct ``.gov`` corporate enforcement actions."""

    name: str = "enforcement_tracker"
    version: str = "3c.1.2"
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
                "Reads direct .gov public-domain corporate enforcement feeds (SEC, FTC, CFTC, "
                "CFPB, FEC legal dockets, EPA ECHO, MSHA, BSEE, NHTSA, CMS NHP, OIG LEIE org-only, "
                "Trade.gov CSL org-only); drops 100% of individual exclusions and personal contact PII; "
                "refuses contributor tables, financial disclosures, third-party mirrors, and enclaves."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-cx9r",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3c/enforcement-tracker.md",
            original_path="lane_g2_enforcement/raw/hhs_oig/UPDATED.csv",
            original_sha256="af5addad6153c81b10233b3b29bf7b4c9890a4a9010898a60a97e3aab17c8992",
            locator_or_page="lane_g2_enforcement/raw/{hhs_oig,trade_gov,cms,sec,ftc,cftc,cfpb,fec,epa,msha,bsee,nhtsa}#bounded-sample",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3c/images/01_enforcement_tracker_raw.png",
            sample_limits=(
                "Bounded raw visual review across direct .gov lane_g2_enforcement feeds verifying "
                "OIG LEIE org-only BUSNAME separation, Trade.gov CSL blank-type BIS individual filter, "
                "CMS CCN 6-char formatting, EPA ECHO FRS IDs, and FEC MUR/ADR/AF legal-only scope."
            ),
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#enforcement-tracker"
    identifier_systems: tuple[str, ...] = (
        "federal_agencies",
        "cms_ccn",
        "npi",
        "epa_frs",
        "fdic_cert",
        "fed_rssd",
        "ncua_charter",
        "sec",
        "sam",
        "lei",
        "ein",
        "fcc_frn",
        "pcaob_firm_id",
        "state_charter",
    )
    relationship_types: tuple[str, ...] = ("enforcement_action_against",)
    asserters: tuple[str, ...] = (ENFORCEMENT_TRACKER_ASSERTER,)

    max_rows_per_pin: int | None = None

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract direct ``.gov`` corporate ``enforcement_action_against`` edges with zero person/PII leaks."""
        matched_pins: list[tuple[str, str, ConnectorInputPin]] = []
        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            _assert_direct_gov_pin_safe(pin_key, pin)
            family = _detect_pin_family(pin_key, pin)
            if family is None:
                continue
            verify_input_pin(pin)
            matched_pins.append((pin_key, family, pin))

        if not matched_pins:
            raise ValueError(
                "EnforcementTrackerConnector requires at least one direct .gov enforcement pin in ctx.input_pins"
            )

        used_pins: list[ConnectorInputPin] = []
        check_dates = {ctx.as_of}

        # Stream & aggregate relationships in a bounded on-disk SQLite scratch DB inside
        # ctx.scratch_dir (~16 MiB cache) so 3.47M EPA ECHO + 3.8M MSHA rows never OOM RAM.
        scratch_dir = assert_safe_local_path(
            ctx.scratch_dir,
            label="enforcement_tracker.scratch_dir",
            require_dir=True,
        )
        scratch_dir.mkdir(parents=True, exist_ok=True)
        stage_db = scratch_dir / _ENF_REL_STAGE_DB_NAME
        if stage_db.is_symlink() or stage_db.is_dir():
            raise ValueError(
                f"enforcement_tracker: refusing symlink/directory scratch database: {stage_db}"
            )
        stage_db.unlink(missing_ok=True)

        sql_con = sqlite3.connect(str(stage_db))
        try:
            sql_con.execute("PRAGMA journal_mode = OFF")
            sql_con.execute("PRAGMA synchronous = OFF")
            sql_con.execute("PRAGMA temp_store = FILE")
            sql_con.execute("PRAGMA cache_size = -16384")
            sql_con.execute(
                """
                CREATE TABLE rel_stage (
                    seq INTEGER PRIMARY KEY,
                    subject_system TEXT NOT NULL,
                    subject_identifier TEXT NOT NULL,
                    object_system TEXT NOT NULL,
                    object_identifier TEXT NOT NULL,
                    object_mention_text TEXT,
                    valid_from INTEGER NOT NULL,
                    valid_through INTEGER,
                    validity_basis TEXT NOT NULL,
                    first_observed_on INTEGER,
                    last_observed_on INTEGER,
                    role_detail TEXT,
                    evidence_locator TEXT NOT NULL,
                    assertion_basis TEXT NOT NULL,
                    source_sha256 TEXT NOT NULL
                )
                """
            )
            pending: list[tuple[Any, ...]] = []
            seq_num = 0

            def _flush_pending() -> None:
                if not pending:
                    return
                sql_con.executemany(
                    "INSERT INTO rel_stage VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    pending,
                )
                pending.clear()

            for pin_key, family, pin in matched_pins:
                used_pins.append(pin)
                listed_on = capture_day(pin.observed_at)
                check_dates.add(listed_on)
                zip_filter: tuple[str, ...] = ()
                if family == "epa":
                    if pin.path.suffix.lower() == ".zip":
                        _stage_epa_milestones(sql_con, pin.path, listed_on)
                    zip_filter = (
                        "case_facilities",
                        "case_defendants",
                        "case_enforcements",
                        "epa_informal",
                    )
                elif family == "msha":
                    zip_filter = ("assessedviolations", "mines")
                elif family == "bsee":
                    zip_filter = (
                        "mv_incs_by_oper",
                        "mv_incs_shutins",
                        "mv_incs_fac_shutins",
                        "mv_incs_warnings",
                    )

                license_meta = SOURCE_LICENSE_METADATA.get(
                    family,
                    {
                        "agency_slug": ENFORCEMENT_AGENCY_SLUGS.get(family, "justice-department"),
                        "license": US_PUBLIC_DOMAIN_LICENSE,
                        "publisher_tier": "direct_gov_public_domain",
                    },
                )
                safe_pin_key = _scrub_pii_text(pin_key, max_len=120) or family

                for row_loc, record in _iter_records_from_file(
                    Path(pin.path),
                    zip_member_filter=zip_filter,
                    headerless=(family == "nhtsa"),
                    max_rows=self.max_rows_per_pin,
                ):
                    extracted = _extract_row_target(family, record, listed_on=listed_on)
                    if extracted is None:
                        continue
                    (
                        agency_slug,
                        obj_sys,
                        obj_id,
                        obj_mention,
                        vfrom,
                        vbasis,
                        role_detail,
                        meta,
                    ) = extracted
                    if (
                        family == "epa"
                        and vbasis == "snapshot"
                        and row_loc.split(":", 1)[0].lower() in {
                            "case_facilities.csv", "case_defendants.csv", "case_enforcements.csv"
                        }
                    ):
                        case_date = _epa_case_date(sql_con, record)
                        if case_date:
                            vfrom, date_fields = case_date
                            vbasis = "stated"
                            meta.pop("date_basis")
                            meta.update(date_fields)
                    if vbasis == "snapshot":
                        role_detail += ";date_basis=listed_as_of"
                    loc_payload: dict[str, Any] = {
                        "agency": agency_slug,
                        "dataset": family,
                        "license": license_meta["license"],
                        "pin_key": safe_pin_key,
                        "row": _scrub_pii_text(row_loc, max_len=160),
                    }
                    for mk, mv in meta.items():
                        if mv:
                            cleaned_mv = _scrub_pii_text(mv, max_len=160)
                            if cleaned_mv:
                                loc_payload[mk] = cleaned_mv
                    ev_locator = (
                        f"{ENFORCEMENT_TRACKER_LOCATOR_NS}:{ENFORCEMENT_TRACKER_LOCATOR_TABLE}"
                        f"@sha256:{pin.sha256}#{compact_json(loc_payload)}"
                    )
                    vfrom_days = _date_to_days(vfrom)
                    observed_days = _date_to_days(min(vfrom, ctx.as_of))
                    assert vfrom_days is not None
                    seq_num += 1
                    pending.append(
                        (
                            seq_num,
                            "federal_agencies",
                            agency_slug,
                            obj_sys,
                            obj_id,
                            obj_mention,
                            vfrom_days,
                            None,
                            vbasis,
                            observed_days,
                            observed_days,
                            role_detail,
                            ev_locator,
                            (
                                "publisher_stated_name_endpoint"
                                if obj_sys == "org_mention"
                                else "publisher_stated"
                            ),
                            pin.sha256,
                        )
                    )
                    if len(pending) >= _SQLITE_BATCH_SIZE:
                        _flush_pending()

            _flush_pending()
            sql_con.commit()

            if seq_num == 0:
                rel_table = REL_CLAIM_SCHEMA.empty_table()
            else:
                rel_table = _aggregate_staged_enf_rels(sql_con, connector_name=self.name)
        finally:
            sql_con.close()
            stage_db.unlink(missing_ok=True)
            gc.collect()

        check_enforcement_dates(rel_table, check_dates)
        output = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=rel_table,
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
    "ENFORCEMENT_AGENCY_SLUGS",
    "ENFORCEMENT_TRACKER_ASSERTER",
    "ENFORCEMENT_TRACKER_LOCATOR_NS",
    "ENFORCEMENT_TRACKER_LOCATOR_TABLE",
    "ENFORCEMENT_TRACKER_METHOD_VERSION",
    "SOURCE_LICENSE_METADATA",
    "US_PUBLIC_DOMAIN_LICENSE",
    "EnforcementTrackerConnector",
]
