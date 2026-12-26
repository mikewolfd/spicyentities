"""Declarative Wave 3B connector for FERC Form 561, Federal Reserve Directors, and GAO FVRA.

Unifies three Tier-1 federal regulatory governance & revolving-door datasets:

1. **FERC Form 561 Interlocking Directorates** (``ferc_form_561_2020_2026_parsed.csv.gz``
   or structured Form 561 exports):
   - Filters strictly to Form 561 interlocking directorate filings (dropping
     mixed non-561 filings such as Form 566 "20 Largest Purchasers").
   - Supports upstream FERC eLibrary API typo ``acesssionNumber`` alongside
     ``accession_number``, extracts individual directors from
     ``Interlocking Positions for/of <Names>, et al.`` strings, and supports
     ``ferc_cid`` (``^C[0-9]{6}$``, rejecting sentinel ``C000000``).
   - Emits ``utility_interlock_director_of`` (``asserted_by='ferc:form561-interlocks'``).
2. **Federal Reserve District/Branch Directors & Federal Advisory Council**
   (``fed_regional_and_branch_directors_2019_2026_panel.csv`` &
   ``fed_advisory_council_bank_ceos_2019_2024.csv``):
   - Fail-closed drops malformed shifted ``2026_current`` scrape rows where
     ``director_name`` carries ``'|'``-delimited job titles instead of human names.
   - Normalizes district labels, strips trailing ``:`` from ``director_class``,
     supports ``fed_rssd`` when supplied, and emits ``fed_reserve_director_of``
     (``asserted_by='fed:reserve-bank-directors'``).
3. **GAO Federal Vacancies Reform Act (FVRA) Acting Officials & Nominees**
   (Clinton, George W. Bush, Obama, and Trump administration ZIP archives):
   - Handles all 3 administration key-column spellings including the upstream
     Clinton typo ``Vacancy Indentification Number``, mixed 2-digit/4-digit date
     formats, and parenthetical nominee notes (``(recess appt ...)``).
   - Resolves agencies via ``_federal_agencies.resolve_federal_agency_anchor``
     (enforcing ``ss-dr3d`` CISA isolation) and Daniel Anderl judicial exclusion.
   - Emits public acting officials & confirmed nominees into ``entity_obs``
     (``opm_plum_appointee``, ``tier2_ref``, ``role_or_kind='executive_official'``)
     and ``appointed_to`` (``opm:plum-book`` for Acting, ``congress:nominations``
     for Confirmed Nominees).
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import re
import sys
import zipfile
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa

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
from spicyentities.connectors._federal_agencies import (
    clean_agency_text,
    corp_match_key,
    corp_match_key_sql,
    is_safe_corporate_match_name,
    load_federal_agency_index,
    resolve_federal_agency_anchor,
)
from spicyentities.connectors._io import (
    clean_text,
    compact_json,
    open_bounded_duckdb,
    parse_date,
    register_parquet_view,
    table_from_rows,
)
from spicyentities.connectors._wave3b_zip import (
    open_zip_member_bounded_text,
    validate_local_path,
    validate_zip_archive,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import NO_VALUE_NAMES, mention_identifier

FERC_FED_FVRA_METHOD_VERSION = "ferc561-fed-fvra-connector@1.0"
FERC_FED_FVRA_ACTOR = "connector:ferc561-fed-fvra"
ASSERTER_FERC_561 = "ferc:form561-interlocks"
ASSERTER_FED_DIRECTORS = "fed:reserve-bank-directors"
ASSERTER_FVRA_ACTING = "opm:plum-book"
ASSERTER_FVRA_NOMINEE = "congress:nominations"
RULING_HELD = "e3-s13-held"

FERC_CID_RE = re.compile(r"^C[0-9]{6}$")
FED_RSSD_RE = re.compile(r"^[1-9][0-9]{0,9}$")
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES) | frozenset(
    {"vacant", "none", "n/a", "tbd", "tba", "unknown", "open"}
)

_FERC_561_FORM_RE = re.compile(r"(?i)\b(?:form\s*561|interlocking\s+positions?)\b")
_FERC_NON_561_RE = re.compile(r"(?i)\bform\s*566\b")
_FERC_DOCKET_RE = re.compile(r"\bID-[0-9]{1,8}\b", re.I)
_FERC_DIRECTOR_PREFIX_RE = re.compile(
    r"(?i)^(?:form\s*561\s+)?(?:annual\s+report\s+of\s+)?interlocking\s+positions?\s+(?:for|of)\s+"
)
_FERC_ET_AL_RE = re.compile(r"(?i),?\s*\bet\s+al\.?\s*$")
_FERC_DESC_DIRECTOR_RE = re.compile(
    r"(?i)interlocking\s+positions?\s+(?:for|of)\s+(.+?)(?:\s+for\s+(?:calendar|filing)\s+years?|\s+under\s+ID-|\s+in\s+\d{4}|[.;]|$)"
)
_FERC_DESC_SUBMITS_RE = re.compile(r"(?i)^(.+?)(?:,\s*et\s+al\.?)?\s+submits\s+form\s*561\b")
_FERC_DESC_ON_BEHALF_RE = re.compile(
    r"(?i)\bon\s+behalf\s+of\s+(.+?)(?:\s+for\s+(?:calendar|filing)|\s+under\s+ID-|[.;]|$)"
)
_CORP_NAME_HINT_RE = re.compile(
    r"(?i)\b(?:llc|inc\.?|corp\.?|corporation|company|co\.?|lp|llp|ltd\.?|"
    r"energy|power|electric|utilities|utility|cooperative|coop|holdings|partners|"
    r"project|transmission|generation|iso|gas|pipeline|services|enterprises|group)\b"
)
_TITLE_OR_ROLE_ONLY_RE = re.compile(
    r"(?i)^(?:president|chair(?:man|person|woman)?|chief\s+executive|ceo|cfo|coo|"
    r"vice\s+president|executive\s+director|director|managing\s+director|dean|partner|owner)\b"
)
_PAREN_NOTE_RE = re.compile(r"\s*\([^)]*\)\s*")
_DISTRICT_NUM_RE = re.compile(r"district\s*0?(\d{1,2})", re.I)
_MIN_VALID_DATE = date(1900, 1, 1)
_MAX_VALID_DATE = date(2100, 12, 31)
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)


def _ensure_csv_field_size_limit() -> None:
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)


_ensure_csv_field_size_limit()

FED_DISTRICT_BANK_NAMES: Mapping[int, str] = {
    1: "Federal Reserve Bank of Boston",
    2: "Federal Reserve Bank of New York",
    3: "Federal Reserve Bank of Philadelphia",
    4: "Federal Reserve Bank of Cleveland",
    5: "Federal Reserve Bank of Richmond",
    6: "Federal Reserve Bank of Atlanta",
    7: "Federal Reserve Bank of Chicago",
    8: "Federal Reserve Bank of St. Louis",
    9: "Federal Reserve Bank of Minneapolis",
    10: "Federal Reserve Bank of Kansas City",
    11: "Federal Reserve Bank of Dallas",
    12: "Federal Reserve Bank of San Francisco",
}

_ALLOWED_BASE_PERSON_SYSTEMS: tuple[str, ...] = (
    "bioguide",
    "senate_nomination",
    "lda_lobbyist",
    "ct_witness_appearance",
    "opm_plum_appointee",
    "sec_person",
)


def _parse_4digit_year(raw: object, *, allow_current_suffix: bool = False) -> int | None:
    """Parse a strict 4-digit calendar year in [1900, 2100] (stripping ``.0`` or optional ``_current``)."""
    val = clean_text(raw)
    if not val:
        return None
    if val.endswith(".0"):
        val = val[:-2]
    if allow_current_suffix and val.endswith("_current"):
        val = val[: -len("_current")]
    if len(val) == 4 and val.isdigit():
        yr = int(val)
        return yr if 1900 <= yr <= 2100 else None
    return None


def normalize_ferc_cid(raw: object) -> str | None:
    """Validate and normalize a FERC Company Identifier (``^C[0-9]{6}$``, rejecting ``C000000``)."""
    val = clean_text(raw).upper()
    if not val or val == "C000000":
        return None
    if not FERC_CID_RE.fullmatch(val):
        return None
    return val


def normalize_fed_rssd(raw: object) -> str | None:
    """Validate a Federal Reserve NIC RSSD positive integer without leading zeros."""
    if raw is None or isinstance(raw, bool):
        return None
    val = str(raw) if isinstance(raw, int) else clean_text(raw)
    if val.endswith(".0"):
        val = val[:-2]
    if not FED_RSSD_RE.fullmatch(val):
        return None
    return val


def parse_fvra_date(raw: object) -> date | None:
    """Parse GAO FVRA dates across ``MM/DD/YY``, ``M/D/YYYY``, ``M/D/YYYY H:MM``, and ISO timestamps."""
    text = clean_text(raw)
    if not text:
        return None
    # Strip trailing time portion if present.
    token = text.split(" ", 1)[0]
    if len(token) == 10 and token[4] == "-" and token[7] == "-":
        return parse_date(
            token,
            formats=("%Y-%m-%d",),
            min_date=date(1980, 1, 1),
            max_date=_MAX_VALID_DATE,
        )
    m_short = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{2})", token)
    if m_short:
        month, day, yy = int(m_short.group(1)), int(m_short.group(2)), int(m_short.group(3))
        year = (1900 + yy) if yy >= 80 else (2000 + yy)
        try:
            return date(year, month, day)
        except ValueError:
            return None
    return parse_date(
        token,
        formats=("%m/%d/%Y", "%Y-%m-%d", "%Y/%m/%d"),
        min_date=date(1980, 1, 1),
        max_date=_MAX_VALID_DATE,
    )


def _is_plausible_person_name(name: str) -> bool:
    if not name or "|" in name or _EMAIL_RE.search(name):
        return False
    norm = normalize_name(name)
    if not norm or norm in _NO_VALUE_SET:
        return False
    if _TITLE_OR_ROLE_ONLY_RE.match(name):
        return False
    if _CORP_NAME_HINT_RE.search(name):
        return False
    tokens = [t for t in norm.split() if len(t) > 0]
    if len(tokens) < 2 or len(tokens) > 6:
        return False
    return not any(tok.isdigit() for tok in tokens)


def extract_ferc_561_directors(
    director_field: object,
    description: object,
) -> list[str]:
    """Extract clean individual director name(s) from FERC Form 561 parsed/description fields."""
    raw = clean_text(director_field)
    if raw:
        raw = _FERC_DIRECTOR_PREFIX_RE.sub("", raw).strip()
    if not raw:
        desc = clean_text(description)
        m = _FERC_DESC_DIRECTOR_RE.search(desc)
        if m:
            raw = clean_text(m.group(1))
    if not raw:
        return []
    raw = _FERC_ET_AL_RE.sub("", raw).strip(" ,.;:")
    if not raw:
        return []

    candidates: list[str] = []
    for part in re.split(r"\s+and\s+|;\s*", raw):
        cleaned = _FERC_ET_AL_RE.sub("", clean_text(part)).strip(" ,.;:")
        if _is_plausible_person_name(cleaned):
            candidates.append(cleaned)
    return list(dict.fromkeys(candidates))


def extract_ferc_561_company(company_field: object, description: object) -> str:
    """Extract utility/submitting company name from structured column or eLibrary description."""
    direct = clean_text(company_field)
    if direct and normalize_name(direct) not in _NO_VALUE_SET:
        return direct
    desc = clean_text(description)
    if not desc:
        return ""
    m_sub = _FERC_DESC_SUBMITS_RE.match(desc)
    if m_sub:
        return clean_text(m_sub.group(1)).rstrip(",;.")
    m_beh = _FERC_DESC_ON_BEHALF_RE.search(desc)
    if m_beh:
        return clean_text(m_beh.group(1)).rstrip(",;.")
    return ""


def _iter_csv_dicts(path: Path) -> Iterator[dict[str, str]]:
    _ensure_csv_field_size_limit()
    is_gz = path.name.lower().endswith(".gz")
    opener = gzip.open if is_gz else Path.open
    with opener(path, "rt", encoding="utf-8-sig", errors="replace", newline="") as handle:  # type: ignore[operator]
        reader = csv.DictReader(handle)
        for row in reader:
            if row:
                yield {clean_text(k): clean_text(v) for k, v in row.items() if k is not None}


def _iter_ferc_561_rows(path: Path, pin_sha: str) -> Iterator[dict[str, Any]]:
    for row_num, rec in enumerate(_iter_csv_dicts(path), start=2):
        desc = rec.get("description", "")
        dockets_raw = rec.get("dockets", "") or rec.get("docket_number", "")
        if _FERC_NON_561_RE.search(desc):
            continue  # Exclude Form 566 ("20 Largest Purchasers") mixed into eLibrary export!

        has_561_marker = bool(
            _FERC_561_FORM_RE.search(desc)
            or _FERC_DOCKET_RE.search(dockets_raw)
            or rec.get("ferc_cid")
            or rec.get("director_name")
        )
        if not has_561_marker:
            continue

        directors = extract_ferc_561_directors(
            rec.get("director_name") or rec.get("director_name_parsed"),
            desc,
        )
        if not directors:
            continue

        # Handle upstream FERC API typo `acesssionNumber` alongside `accession_number`.
        accession = rec.get("accession_number") or rec.get("acesssionNumber") or rec.get("acesssion_number") or ""
        ferc_cid = normalize_ferc_cid(rec.get("ferc_cid") or rec.get("entity_id"))
        company_name = extract_ferc_561_company(
            rec.get("company_name") or rec.get("utility_name"),
            desc,
        )
        dockets_match = _FERC_DOCKET_RE.search(dockets_raw or desc)
        docket_id = dockets_match.group(0).upper() if dockets_match else ""
        cal_yr_raw = rec.get("calendar_year") or rec.get("calendar_year_parsed") or ""
        cal_yr = _parse_4digit_year(cal_yr_raw)
        filed_dt = parse_date(
            rec.get("filed_date"),
            min_date=_MIN_VALID_DATE,
            max_date=_MAX_VALID_DATE,
        )

        yield {
            "row_num": row_num,
            "pin_sha": pin_sha,
            "accession": accession,
            "docket_id": docket_id,
            "ferc_cid": ferc_cid,
            "company_name": company_name,
            "directors": directors,
            "calendar_year": cal_yr,
            "filed_date": filed_dt,
        }


def _resolve_fed_district_bank_name(district_raw: str, board_raw: str) -> tuple[str, int | None]:
    m = _DISTRICT_NUM_RE.search(district_raw) or _DISTRICT_NUM_RE.search(board_raw)
    if m:
        dnum = int(m.group(1))
        if dnum in FED_DISTRICT_BANK_NAMES:
            return FED_DISTRICT_BANK_NAMES[dnum], dnum
    if board_raw and board_raw.lower() not in ("reserve bank and branch leadership",):
        return board_raw, None
    return "Federal Reserve System", None


def _iter_fed_directors_rows(path: Path, pin_sha: str) -> Iterator[dict[str, Any]]:
    for row_num, rec in enumerate(_iter_csv_dicts(path), start=2):
        # Handle BOTH regional/branch panel CSV AND Federal Advisory Council CSV!
        is_fac = "council" in rec and "member_name" in rec
        year_raw = rec.get("report_year", "")
        if year_raw == "2026_current":
            # Raw 2026_current scrape shifted job title into director_name; validate strictly!
            raw_name = rec.get("director_name", "")
            if "|" in raw_name or not _is_plausible_person_name(raw_name):
                continue

        if is_fac:
            name = clean_text(rec.get("member_name"))
            if not _is_plausible_person_name(name):
                continue
            yr = _parse_4digit_year(year_raw)
            yield {
                "row_num": row_num,
                "pin_sha": pin_sha,
                "kind": "fac",
                "director_name": name,
                "district": rec.get("district", ""),
                "board_name": rec.get("council", "Federal Advisory Council"),
                "director_class": "Federal Advisory Council",
                "affiliation": rec.get("title_and_bank", ""),
                "fed_rssd": normalize_fed_rssd(rec.get("fed_rssd")),
                "report_year": yr,
            }
            continue

        raw_name = clean_text(rec.get("director_name"))
        if not _is_plausible_person_name(raw_name):
            continue
        yr = _parse_4digit_year(year_raw, allow_current_suffix=True)
        dir_class = clean_text(rec.get("director_class")).rstrip(":")
        affil = clean_text(rec.get("title_and_affiliation")).lstrip(",| ")
        yield {
            "row_num": row_num,
            "pin_sha": pin_sha,
            "kind": "reserve_bank",
            "director_name": raw_name,
            "district": rec.get("district", ""),
            "board_name": rec.get("board_name", ""),
            "director_class": dir_class,
            "affiliation": affil,
            "fed_rssd": normalize_fed_rssd(rec.get("fed_rssd")),
            "report_year": yr,
        }


def _fvra_control_key(rec: Mapping[str, str]) -> str:
    """Resolve FVRA vacancy ID across Obama/Trump/Bush/Clinton (incl. Clinton 'Indentification' typo)."""
    for key in (
        "Control Number",
        "Vacancy Identification Number",
        "Vacancy Indentification Number",
        "control_number",
        "vacancy_id",
    ):
        val = clean_text(rec.get(key))
        if val:
            return val
    return ""


def _strip_fvra_person_note(raw: str) -> tuple[str, str]:
    note_parts = re.findall(r"\(([^)]+)\)", raw)
    cleaned = clean_text(_PAREN_NOTE_RE.sub(" ", raw))
    return cleaned, "; ".join(clean_text(n) for n in note_parts if clean_text(n))


def _iter_gao_fvra_zip(path: Path, pin_sha: str) -> Iterator[dict[str, Any]]:
    """Read Vacancy, Acting, and Confirmed Nominee CSVs from a GAO FVRA administration ZIP."""
    if not zipfile.is_zipfile(path):
        raise ValueError(f"GAO FVRA input must be a ZIP archive: {path.name}")

    vacancies: dict[str, dict[str, str]] = {}
    acting_rows: list[tuple[str, int, dict[str, str]]] = []
    nominee_rows: list[tuple[str, int, dict[str, str]]] = []

    label = f"gao_fvra:{path.name}"
    with zipfile.ZipFile(path, "r") as zf:
        infos = validate_zip_archive(zf, label=label)
        for info in sorted(infos, key=lambda i: i.filename):
            mp = Path(info.filename)
            if info.is_dir() or not mp.name.lower().endswith(".csv"):
                continue
            lname = mp.name.lower()
            with open_zip_member_bounded_text(zf, info, label=label) as txt:
                _ensure_csv_field_size_limit()
                reader = csv.DictReader(txt)
                for row_num, raw_row in enumerate(reader, start=2):
                    rec = {
                        clean_text(k): clean_text(v)
                        for k, v in raw_row.items()
                        if k is not None
                    }
                    if "vacancy" in lname:
                        cid = _fvra_control_key(rec)
                        if cid:
                            vacancies[cid] = rec
                    elif "acting" in lname:
                        acting_rows.append((mp.name, row_num, rec))
                    elif "nominee" in lname:
                        nominee_rows.append((mp.name, row_num, rec))

    for member_name, row_num, rec in acting_rows:
        cid = _fvra_control_key(rec)
        vac = vacancies.get(cid, {})
        name, note = _strip_fvra_person_note(rec.get("Name", ""))
        if not _is_plausible_person_name(name):
            continue
        start_dt = parse_fvra_date(rec.get("Start Date")) or parse_fvra_date(
            vac.get("Date Vacancy Began")
        )
        end_dt = parse_fvra_date(rec.get("End Date"))
        if start_dt is not None and end_dt is not None and end_dt < start_dt:
            end_dt = None
        yield {
            "record_type": "acting",
            "member_name": member_name,
            "row_num": row_num,
            "pin_sha": pin_sha,
            "control_number": cid,
            "administration": vac.get("Administration", ""),
            "agency": vac.get("Agency", ""),
            "sub_agency": vac.get("Sub-Agency", ""),
            "position_title": vac.get("Position Title", ""),
            "person_name": name,
            "note": note,
            "start_date": start_dt,
            "end_date": end_dt,
        }

    for member_name, row_num, rec in nominee_rows:
        status = rec.get("Nomination Status", "").lower()
        if "confirmed" not in status:
            continue
        cid = _fvra_control_key(rec)
        vac = vacancies.get(cid, {})
        name, note = _strip_fvra_person_note(rec.get("Nominee Name", ""))
        if not _is_plausible_person_name(name):
            continue
        nom_dt = parse_fvra_date(rec.get("Nomination Date")) or parse_fvra_date(
            vac.get("Date Vacancy Began")
        )
        yield {
            "record_type": "confirmed_nominee",
            "member_name": member_name,
            "row_num": row_num,
            "pin_sha": pin_sha,
            "control_number": cid,
            "administration": vac.get("Administration", ""),
            "agency": vac.get("Agency", ""),
            "sub_agency": vac.get("Sub-Agency", ""),
            "position_title": vac.get("Position Title", ""),
            "person_name": name,
            "note": note,
            "start_date": nom_dt,
            "end_date": None,
        }


def _fvra_person_anchor(year: int, norm_name: str, agency_anchor: tuple[str, str]) -> str:
    digest = hashlib.sha256(
        f"gao-fvra|{year}|{norm_name}|{agency_anchor[0]}:{agency_anchor[1]}".encode()
    ).hexdigest()[:16]
    return f"plum:{year}:{digest}"


def _probe_base_context_for_ferc_fed(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
    cand_org_ckeys: set[str],
) -> tuple[
    bool,
    set[tuple[str, str]],
    dict[str, list[tuple[str, str, str]]],
    dict[str, list[tuple[str, str, str]]],
    dict[str, set[str]],
    dict[str, set[str]],
]:
    """Probe base federal agencies, corroborated utilities, and non-judicial publishable people."""
    ids_path = base_tables.get("linked/entity-identifiers")
    orgs_path = base_tables.get("linked/organizations")
    people_path = base_tables.get("linked/people")
    redir_path = base_tables.get("linked/entity-redirects")
    rels_path = base_tables.get("linked/entity-relationships")
    if not ids_path or not Path(ids_path).is_file():
        return False, set(), {}, {}, {}, {}

    con = open_bounded_duckdb()
    try:
        register_parquet_view(con, "b_ids", Path(ids_path), reject_symlinks=True)
        if redir_path and Path(redir_path).is_file():
            register_parquet_view(con, "b_redir", Path(redir_path), reject_symlinks=True)
            org_redir = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            res_org = "COALESCE(r.current_id, i.org_id)"
            per_redir = "LEFT JOIN b_redir AS r ON r.superseded_id = i.person_id"
            res_per = "COALESCE(r.current_id, i.person_id)"
        else:
            org_redir = ""
            res_org = "i.org_id"
            per_redir = ""
            res_per = "i.person_id"

        base_fa_anchors: set[tuple[str, str]] = set()
        orgs_by_ckey: dict[str, list[tuple[str, str, str]]] = {}

        if orgs_path and Path(orgs_path).is_file():
            register_parquet_view(con, "b_orgs", Path(orgs_path), reject_symlinks=True)
            for ssys, sid in con.execute(
                f"""
                SELECT DISTINCT i.source_system, i.source_identifier
                FROM b_ids AS i
                {org_redir}
                JOIN b_orgs AS o ON o.org_id = {res_org}
                WHERE i.entity_kind = 'organization'
                  AND o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
                  AND i.source_system IN ('federal_agencies', 'federal_hierarchy_org')
                """
            ).fetchall():
                base_fa_anchors.add((str(ssys), str(sid)))

            if cand_org_ckeys:
                con.register(
                    "ferc_ckeys",
                    pa.table({"k": pa.array(sorted(cand_org_ckeys), type=pa.string())}),
                )
                o_ckey_sql = corp_match_key_sql("o.canonical_name")
                as_of_iso = as_of.isoformat()
                b_ids_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE b_ids").fetchall()}
                vf_sql = (
                    f"AND (i.valid_from IS NULL OR i.valid_from <= CAST('{as_of_iso}' AS DATE))"
                    if "valid_from" in b_ids_cols
                    else ""
                )
                vt_sql = (
                    f"AND (i.valid_through IS NULL OR i.valid_through >= CAST('{as_of_iso}' AS DATE))"
                    if "valid_through" in b_ids_cols
                    else ""
                )
                for oid_raw, cname, ssys, sid in con.execute(
                    f"""
                    SELECT DISTINCT o.org_id, o.canonical_name, i.source_system, i.source_identifier
                    FROM b_ids AS i
                    {org_redir}
                    JOIN b_orgs AS o ON o.org_id = {res_org}
                    WHERE i.entity_kind = 'organization'
                      AND i.is_primary = TRUE
                      AND o.status IN ('active', 'inactive')
                      AND o.audience = 'publishable'
                      AND i.source_system IN ('ferc_cid', 'sec', 'sam', 'lei')
                      {vf_sql} {vt_sql}
                      AND {o_ckey_sql} IN (SELECT k FROM ferc_ckeys)
                    """
                ).fetchall():
                    ck = corp_match_key(str(cname or ""))
                    if ck:
                        orgs_by_ckey.setdefault(ck, []).append(
                            (str(oid_raw), str(ssys), str(sid))
                        )

        all_people_by_name: dict[str, set[str]] = {}
        pub_non_jud_by_name: dict[str, list[tuple[str, str, str]]] = {}
        person_corroborated_tokens: dict[str, set[str]] = {}

        if people_path and Path(people_path).is_file():
            register_parquet_view(con, "b_people", Path(people_path), reject_symlinks=True)
            for pid, cname, nname in con.execute(
                "SELECT person_id, canonical_name, normalized_name FROM b_people WHERE status IN ('active', 'inactive')"
            ).fetchall():
                key = normalize_name(str(nname or cname or ""))
                if key:
                    all_people_by_name.setdefault(key, set()).add(str(pid))

            sys_in = ", ".join(f"'{s}'" for s in _ALLOWED_BASE_PERSON_SYSTEMS)
            for pid, cname, nname, ssys, sid in con.execute(
                f"""
                WITH resolved_ids AS (
                    SELECT i.source_system, i.source_identifier, i.is_primary,
                           {res_per} AS resolved_person_id
                    FROM b_ids AS i
                    {per_redir}
                    WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
                ),
                judicial_people AS (
                    SELECT person_id FROM b_people
                    WHERE primary_role IN ('judge', 'non_article_iii_judge')
                    UNION
                    SELECT resolved_person_id AS person_id FROM resolved_ids
                    WHERE source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
                )
                SELECT p.person_id, p.canonical_name, p.normalized_name,
                       ri.source_system, ri.source_identifier
                FROM b_people AS p
                JOIN resolved_ids AS ri ON ri.resolved_person_id = p.person_id AND ri.is_primary = TRUE
                WHERE p.status IN ('active', 'inactive')
                  AND p.audience = 'publishable'
                  AND p.person_id NOT IN (SELECT person_id FROM judicial_people)
                  AND ri.source_system IN ({sys_in})
                """
            ).fetchall():
                key = normalize_name(str(nname or cname or ""))
                if key and len(key.split()) >= 2:
                    pub_non_jud_by_name.setdefault(key, []).append(
                        (str(pid), str(ssys), str(sid))
                    )

            if rels_path and Path(rels_path).is_file():
                register_parquet_view(con, "b_rels", Path(rels_path), reject_symlinks=True)
                for rpid, osys, oid_val in con.execute(
                    f"""
                    WITH resolved_person_ids AS (
                        SELECT i.source_system, i.source_identifier, {res_per} AS resolved_person_id
                        FROM b_ids AS i
                        {per_redir}
                        WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
                    )
                    SELECT DISTINCT rp.resolved_person_id, rel.object_system, rel.object_identifier
                    FROM b_rels AS rel
                    JOIN resolved_person_ids AS rp
                      ON rp.source_system = rel.subject_system AND rp.source_identifier = rel.subject_identifier
                    WHERE rel.subject_kind = 'person' AND rel.object_kind = 'organization'
                    """
                ).fetchall():
                    person_corroborated_tokens.setdefault(str(rpid), set()).add(
                        f"{osys}:{oid_val}"
                    )

        return (
            True,
            base_fa_anchors,
            orgs_by_ckey,
            pub_non_jud_by_name,
            all_people_by_name,
            person_corroborated_tokens,
        )
    finally:
        con.close()


@dataclass(frozen=True, slots=True)
class Ferc561FedBoardsConnector:
    """Declarative Wave 3B connector for FERC Form 561, Federal Reserve Directors, and GAO FVRA."""

    name: str = "ferc_561_fed_boards"
    version: str = "73.1.0"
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
                "Reads public FERC Form 561 interlocking directorates, Federal Reserve regional/branch "
                "and FAC directors (dropping shifted 2026_current scrape rows), and GAO FVRA acting/"
                "confirmed officials with Daniel Anderl judicial exclusion and ss-dr3d CISA isolation."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-57ph",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3b/06-ferc561-fed-fvra.md",
            original_path="artifacts/spicyentities-greedy-goal-20261225/lane_g7_wave3_deep/data/public_release/ferc_form_561/ferc_form_561_2020_2026_parsed.csv.gz",
            original_sha256="eaaf211eedc2037fc96414208a365da5ee27bcf1e86de677f49751d18a333f70",
            locator_or_page="ferc_form_561_2020_2026_parsed.csv.gz#L1..L11;fed_regional_and_branch_directors_2019_2026_panel.csv;gao_fvra/*.zip",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3b/images/06_ferc561_fed_fvra.png",
            sample_limits=(
                "Full scan of 3,141 FERC Form 561 rows (dropped Form 566 row 0; handled acesssionNumber typo), "
                "2,481 Fed Reserve panel rows + 72 FAC rows (dropped all 268 shifted 2026_current rows), and "
                "all 12 CSVs across 4 GAO FVRA administration ZIPs (Clinton Indentification typo + mixed dates)."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#ferc-561-fed-boards-gao-fvra"
    identifier_systems: tuple[str, ...] = (
        "ferc_cid",
        "fed_rssd",
        "federal_agencies",
        "federal_hierarchy_org",
        "opm_plum_appointee",
        "bioguide",
        "senate_nomination",
        "lda_lobbyist",
        "ct_witness_appearance",
        "sec_person",
        "sec",
        "sam",
        "lei",
    )
    relationship_types: tuple[str, ...] = (
        "utility_interlock_director_of",
        "fed_reserve_director_of",
        "appointed_to",
    )
    asserters: tuple[str, ...] = (
        ASSERTER_FERC_561,
        ASSERTER_FED_DIRECTORS,
        ASSERTER_FVRA_ACTING,
        ASSERTER_FVRA_NOMINEE,
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract FERC 561, Federal Reserve Directors, and GAO FVRA entities and relationships."""
        ferc_pins: list[ConnectorInputPin] = []
        fed_pins: list[ConnectorInputPin] = []
        fvra_pins: list[ConnectorInputPin] = []

        for key, pin in sorted(ctx.input_pins.items()):
            kl = key.lower()
            fn = pin.path.name.lower()
            if "ferc" in kl or "561" in kl:
                validate_local_path(pin.path, label=f"ferc_561:{key}")
                verify_input_pin(pin)
                ferc_pins.append(pin)
            elif "fed_reserve" in kl or "fed_director" in kl or "fed_advisory" in kl or "fed_board" in kl:
                validate_local_path(pin.path, label=f"fed_directors:{key}")
                verify_input_pin(pin)
                fed_pins.append(pin)
            elif "fvra" in kl or "vacanc" in kl or "vacancies" in fn:
                validate_local_path(pin.path, label=f"gao_fvra:{key}")
                verify_input_pin(pin)
                fvra_pins.append(pin)

        used_pins = [*ferc_pins, *fed_pins, *fvra_pins]
        if not used_pins:
            raise ValueError(
                "Ferc561FedBoardsConnector requires at least one pinned input for FERC 561 "
                "('ferc_561'), Federal Reserve Directors ('fed_reserve_directors'), or GAO FVRA "
                "('gao_fvra_*') in ctx.input_pins"
            )

        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        # Parse all pinned inputs first so we can semi-join candidate org keys cleanly.
        ferc_rows: list[dict[str, Any]] = []
        cand_org_ckeys: set[str] = set()
        for pin in ferc_pins:
            for rec in _iter_ferc_561_rows(pin.path, pin.sha256):
                ferc_rows.append(rec)
                if rec["company_name"]:
                    ck = corp_match_key(rec["company_name"])
                    if ck:
                        cand_org_ckeys.add(ck)

        fed_rows: list[dict[str, Any]] = []
        for pin in fed_pins:
            fed_rows.extend(_iter_fed_directors_rows(pin.path, pin.sha256))

        fvra_rows: list[dict[str, Any]] = []
        for pin in fvra_pins:
            fvra_rows.extend(_iter_gao_fvra_zip(pin.path, pin.sha256))

        (
            has_base,
            base_fa_anchors,
            orgs_by_ckey,
            pub_non_jud_by_name,
            all_people_by_name,
            person_corroborated_tokens,
        ) = _probe_base_context_for_ferc_fed(
            ctx.base_tables, as_of=ctx.as_of, cand_org_ckeys=cand_org_ckeys
        )
        fa_index = load_federal_agency_index(ctx.base_tables)

        entity_obs_by_key: dict[str, dict[str, Any]] = {}
        rel_agg: dict[tuple[str, str, str, str, str, date], dict[str, Any]] = {}
        jq_rows: list[dict[str, Any]] = []
        queued_hints: set[tuple[str, str, str]] = set()

        def _add_rel(row: dict[str, Any]) -> None:
            rkey = (
                row["relationship_type"],
                row["subject_system"],
                row["subject_identifier"],
                row["object_system"],
                row["object_identifier"],
                row["valid_from"],
            )
            existing = rel_agg.get(rkey)
            if existing is None:
                rel_agg[rkey] = row
            else:
                existing["observation_count"] += 1
                if row["last_observed_on"] and (
                    existing["last_observed_on"] is None
                    or row["last_observed_on"] > existing["last_observed_on"]
                ):
                    existing["last_observed_on"] = row["last_observed_on"]

        def _resolve_person_or_mention(
            person_name: str,
            mention_family: str,
            scope_token: str,
            target_token: str,
            *,
            allowed_base_systems: tuple[str, ...],
            ev_locator: str,
            pin_sha: str,
            category: str,
        ) -> tuple[str, str, str | None]:
            norm = normalize_name(person_name)
            base_hits = [
                h for h in pub_non_jud_by_name.get(norm, []) if h[1] in allowed_base_systems
            ]
            total_cnt = len(all_people_by_name.get(norm, ()))
            corroborated = [
                h for h in base_hits if target_token in person_corroborated_tokens.get(h[0], set())
            ]
            if len(corroborated) == 1 and total_cnt == 1:
                _, bsys, bid = corroborated[0]
                return bsys, bid, None

            handle = mention_identifier(mention_family, f"{norm}|{scope_token}")
            if len(base_hits) == 1 and total_cnt == 1:
                _, bsys, bid = base_hits[0]
                hkey = (handle, bsys, bid)
                if hkey not in queued_hints:
                    queued_hints.add(hkey)
                    # Follow exact plum.py pattern: dedicated person_mention hint handle,
                    # right_source_system=None so base-person open_held_keys is never poisoned.
                    hint_handle = mention_identifier(
                        f"{mention_family}-hint", f"{handle}|{bsys}:{bid}"
                    )
                    jq_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "person",
                            "left_source_system": "person_mention",
                            "left_source_identifier": hint_handle,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "unsure",
                            "evidence_grade": None,
                            "method_version": FERC_FED_FVRA_METHOD_VERSION,
                            "actor": FERC_FED_FVRA_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"{category} person={person_name!r} "
                                f"(mention=person_mention:{handle}; "
                                f"candidate_base_anchor={bsys}:{bid}) matched by name; "
                                "held for corroborated revolving-door ER"
                            ),
                            "audience": "internal_evidence_only",
                            "category": category,
                            "reason": "revolving-door person matches publishable base person without target corroboration",
                            "locator": ev_locator,
                            "disposition": "held",
                            "ruling": RULING_HELD,
                            "source_sha256": pin_sha,
                        }
                    )
            return "person_mention", handle, person_name

        # --- 1. FERC Form 561 Interlocking Directorates ---
        ferc_allowed_person_sys = (
            "sec_person",
            "bioguide",
            "lda_lobbyist",
            "ct_witness_appearance",
            "opm_plum_appointee",
        )
        for rec in ferc_rows:
            pin_sha = rec["pin_sha"]
            ferc_cid = rec["ferc_cid"]
            company = rec["company_name"]
            docket_id = rec["docket_id"]
            cal_yr = rec["calendar_year"]
            filed_dt = rec["filed_date"]

            valid_from = (
                date(cal_yr, 1, 1)
                if cal_yr is not None
                else (filed_dt or ctx.as_of)
            )
            valid_through = (
                date(cal_yr, 12, 31)
                if cal_yr is not None
                else None
            )
            last_obs = max(valid_from, filed_dt or valid_through or valid_from)

            loc_meta: dict[str, Any] = {
                "row": rec["row_num"],
            }
            if rec["accession"]:
                loc_meta["accession_number"] = rec["accession"]
            if docket_id:
                loc_meta["docket"] = docket_id
            if ferc_cid:
                loc_meta["ferc_cid"] = ferc_cid
            if cal_yr is not None:
                loc_meta["calendar_year"] = cal_yr
            ev_locator = (
                f"ferc:ferc_form561_interlocks@sha256:{pin_sha}#{compact_json(loc_meta)}"
            )

            # Resolve target utility: explicit ferc_cid -> corroborated base org -> org_mention.
            obj_sys = ""
            obj_id = ""
            obj_mention: str | None = None
            if ferc_cid is not None:
                obj_sys, obj_id = "ferc_cid", ferc_cid
                obs_key = f"ferc-cid:{ferc_cid}"
                if obs_key not in entity_obs_by_key:
                    cname = company or f"FERC Utility {ferc_cid}"
                    entity_obs_by_key[obs_key] = {
                        "obs_key": obs_key,
                        "entity_kind": "organization",
                        "anchor_system": "ferc_cid",
                        "anchor_identifier": ferc_cid,
                        "canonical_name": cname,
                        "normalized_name": normalize_name(cname) or ferc_cid.lower(),
                        "role_or_kind": "regulated_utility",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": None,
                        "country": "US",
                        "birth_year": None,
                        "status": "active",
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": pin_sha,
                        "evidence_locator": ev_locator,
                    }
            elif company:
                ck = corp_match_key(company)
                matched_base = None
                if ck and is_safe_corporate_match_name(company):
                    hits = orgs_by_ckey.get(ck, [])
                    for tier_sys in ("ferc_cid", "sec", "sam", "lei"):
                        th = [h for h in hits if h[1] == tier_sys]
                        if len({h[0] for h in th}) == 1:
                            matched_base = (th[0][1], th[0][2])
                            break
                        if len({h[0] for h in th}) > 1:
                            break
                if matched_base is not None:
                    obj_sys, obj_id = matched_base
                else:
                    norm_co = normalize_name(company)
                    if not norm_co:
                        continue
                    obj_sys = "org_mention"
                    obj_id = mention_identifier("ferc-561-utility", norm_co)
                    obj_mention = company
            elif docket_id:
                label = f"FERC Form 561 Interlocking Directorate {docket_id}"
                obj_sys = "org_mention"
                obj_id = mention_identifier("ferc-561-docket", docket_id.lower())
                obj_mention = label
            else:
                continue

            target_tok = f"{obj_sys}:{obj_id}"
            for director in rec["directors"]:
                subj_sys, subj_id, subj_mention = _resolve_person_or_mention(
                    director,
                    "ferc-561-director",
                    docket_id or ferc_cid or obj_id,
                    target_tok,
                    allowed_base_systems=ferc_allowed_person_sys,
                    ev_locator=ev_locator,
                    pin_sha=pin_sha,
                    category="ferc-561-director-er-candidate",
                )
                assertion_basis = (
                    "publisher_stated_name_endpoint"
                    if (subj_sys == "person_mention" or obj_sys == "org_mention")
                    else "publisher_stated"
                )
                detail_parts = [
                    p
                    for p in (
                        f"docket={docket_id}" if docket_id else "",
                        f"utility={company}" if company else "",
                        f"calendar_year={cal_yr}" if cal_yr is not None else "",
                    )
                    if p
                ]
                _add_rel(
                    {
                        "relationship_type": "utility_interlock_director_of",
                        "subject_kind": "person",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": subj_mention,
                        "object_kind": "organization",
                        "object_system": obj_sys,
                        "object_identifier": obj_id,
                        "object_mention_text": obj_mention,
                        "valid_from": valid_from,
                        "valid_through": valid_through,
                        "validity_basis": "filing_period",
                        "first_observed_on": valid_from,
                        "last_observed_on": last_obs,
                        "observation_count": 1,
                        "role_detail": ";".join(detail_parts)[:500] if detail_parts else None,
                        "asserted_by": ASSERTER_FERC_561,
                        "method_version": FERC_FED_FVRA_METHOD_VERSION,
                        "evidence_locator": ev_locator,
                        "assertion_basis": assertion_basis,
                        "audience": "publishable",
                        "source_sha256": pin_sha,
                    }
                )

        # --- 2. Federal Reserve District/Branch Directors & Federal Advisory Council ---
        fed_allowed_person_sys = (
            "sec_person",
            "bioguide",
            "senate_nomination",
            "ct_witness_appearance",
            "opm_plum_appointee",
        )
        for rec in fed_rows:
            pin_sha = rec["pin_sha"]
            yr = rec["report_year"]
            valid_from = date(yr, 1, 1) if yr is not None else ctx.as_of
            valid_through = date(yr, 12, 31) if yr is not None else None
            last_obs = valid_through or valid_from

            if rec["fed_rssd"] is not None:
                obj_sys, obj_id, obj_mention = "fed_rssd", rec["fed_rssd"], None
            elif rec["kind"] == "fac":
                obj_sys, obj_id, obj_mention = "federal_agencies", "federal-reserve-system", None
            else:
                bank_name, dnum = _resolve_fed_district_bank_name(
                    rec["district"], rec["board_name"]
                )
                if dnum is None and bank_name == "Federal Reserve System":
                    obj_sys, obj_id, obj_mention = (
                        "federal_agencies",
                        "federal-reserve-system",
                        None,
                    )
                else:
                    obj_sys = "org_mention"
                    obj_id = mention_identifier(
                        "fed-reserve-bank",
                        f"district-{dnum:02d}" if dnum is not None else normalize_name(bank_name),
                    )
                    obj_mention = bank_name

            loc_meta = {
                "row": rec["row_num"],
                "kind": rec["kind"],
                "district": rec["district"],
                "report_year": yr,
            }
            ev_locator = (
                f"fed:fed_reserve_directors@sha256:{pin_sha}#{compact_json(loc_meta)}"
            )
            subj_sys, subj_id, subj_mention = _resolve_person_or_mention(
                rec["director_name"],
                "fed-reserve-director",
                obj_id,
                f"{obj_sys}:{obj_id}",
                allowed_base_systems=fed_allowed_person_sys,
                ev_locator=ev_locator,
                pin_sha=pin_sha,
                category="fed-reserve-director-er-candidate",
            )
            assertion_basis = (
                "publisher_stated_name_endpoint"
                if (subj_sys == "person_mention" or obj_sys == "org_mention")
                else "publisher_stated"
            )
            detail_parts = [
                p
                for p in (
                    f"class={rec['director_class']}" if rec["director_class"] else "",
                    f"board={rec['board_name']}" if rec["board_name"] else "",
                    f"affiliation={rec['affiliation']}" if rec["affiliation"] else "",
                )
                if p
            ]
            _add_rel(
                {
                    "relationship_type": "fed_reserve_director_of",
                    "subject_kind": "person",
                    "subject_system": subj_sys,
                    "subject_identifier": subj_id,
                    "subject_mention_text": subj_mention,
                    "object_kind": "organization",
                    "object_system": obj_sys,
                    "object_identifier": obj_id,
                    "object_mention_text": obj_mention,
                    "valid_from": valid_from,
                    "valid_through": valid_through,
                    "validity_basis": "filing_period",
                    "first_observed_on": valid_from,
                    "last_observed_on": last_obs,
                    "observation_count": 1,
                    "role_detail": ";".join(detail_parts)[:500] if detail_parts else None,
                    "asserted_by": ASSERTER_FED_DIRECTORS,
                    "method_version": FERC_FED_FVRA_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": assertion_basis,
                    "audience": "publishable",
                    "source_sha256": pin_sha,
                }
            )

        # --- 3. GAO FVRA Acting Officials & Confirmed Nominees ---
        fvra_allowed_person_sys = (
            "bioguide",
            "senate_nomination",
            "lda_lobbyist",
            "ct_witness_appearance",
            "opm_plum_appointee",
        )
        for rec in fvra_rows:
            pin_sha = rec["pin_sha"]
            person_name = rec["person_name"]
            norm_person = normalize_name(person_name)
            if not norm_person:
                continue

            sub_ag = clean_agency_text(rec["sub_agency"])
            # Handle colon-qualified sub-agency strings like "Department of Commerce : International Trade Administration"
            sub_tail = clean_agency_text(sub_ag.split(":")[-1]) if ":" in sub_ag else sub_ag
            ag_name = clean_agency_text(rec["agency"])
            ag_anchor = resolve_federal_agency_anchor(
                [sub_tail, sub_ag, ag_name],
                index=fa_index,
                base_anchors=base_fa_anchors,
                has_base=has_base,
                allow_oig_parent=True,
                allow_eop_suboffice_strip=True,
                allow_legislative_judicial=False,
            )
            if ag_anchor is not None:
                obj_sys, obj_id = ag_anchor
                obj_mention = None
            else:
                fallback_ag = sub_tail or ag_name
                norm_ag = normalize_name(fallback_ag)
                if not fallback_ag or not norm_ag:
                    continue
                obj_sys = "org_mention"
                obj_id = mention_identifier("gao-fvra-agency", norm_ag)
                obj_mention = fallback_ag

            valid_from = rec["start_date"] or ctx.as_of
            valid_through = rec["end_date"]
            if valid_through is not None and valid_through < valid_from:
                valid_through = None
            last_obs = max(valid_from, valid_through) if valid_through is not None else valid_from

            is_acting = rec["record_type"] == "acting"
            asserter = ASSERTER_FVRA_ACTING if is_acting else ASSERTER_FVRA_NOMINEE
            table_name = "opm_plum_positions" if is_acting else "nominations"
            loc_meta = {
                "source": f"gao_fvra_{rec['record_type']}",
                "member": rec["member_name"],
                "row": rec["row_num"],
                "control_number": rec["control_number"],
                "administration": rec["administration"],
            }
            ev_locator = (
                f"spicy-regs:{table_name}@sha256:{pin_sha}#{compact_json(loc_meta)}"
            )

            # Reuse unambiguous agency-corroborated non-judicial base person, else mint deterministic tier2_ref opm_plum_appointee!
            target_tok = f"{obj_sys}:{obj_id}"
            base_hits = [
                h for h in pub_non_jud_by_name.get(norm_person, []) if h[1] in fvra_allowed_person_sys
            ]
            total_cnt = len(all_people_by_name.get(norm_person, ()))
            corroborated = [
                h for h in base_hits if target_tok in person_corroborated_tokens.get(h[0], set())
            ]
            if len(corroborated) == 1 and total_cnt == 1:
                _, subj_sys, subj_id = corroborated[0]
            else:
                plum_id = _fvra_person_anchor(valid_from.year, norm_person, (obj_sys, obj_id))
                subj_sys, subj_id = "opm_plum_appointee", plum_id
                obs_key = f"gao-fvra:{plum_id}"
                if obs_key not in entity_obs_by_key:
                    entity_obs_by_key[obs_key] = {
                        "obs_key": obs_key,
                        "entity_kind": "person",
                        "anchor_system": "opm_plum_appointee",
                        "anchor_identifier": plum_id,
                        "canonical_name": person_name,
                        "normalized_name": norm_person,
                        "role_or_kind": "executive_official",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": None,
                        "country": "US",
                        "birth_year": None,
                        "status": "active",
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": pin_sha,
                        "evidence_locator": ev_locator,
                    }
                if len(base_hits) == 1 and total_cnt == 1:
                    _, bsys, bid = base_hits[0]
                    hkey = (plum_id, bsys, bid)
                    if hkey not in queued_hints:
                        queued_hints.add(hkey)
                        # Follow exact plum.py pattern: dedicated person_mention hint handle,
                        # right_source_system=None so newly minted opm_plum_appointee is never
                        # self-quarantined by open_held_obs_keys and base people are never poisoned!
                        hint_handle = mention_identifier(
                            "gao-fvra-crosslink",
                            f"{rec['control_number'] or valid_from.isoformat()}|{norm_person}|{plum_id}",
                        )
                        jq_rows.append(
                            {
                                "record_kind": "review_queue",
                                "entity_kind": "person",
                                "left_source_system": "person_mention",
                                "left_source_identifier": hint_handle,
                                "right_source_system": None,
                                "right_source_identifier": None,
                                "verdict_or_proposed": "unsure",
                                "evidence_grade": None,
                                "method_version": FERC_FED_FVRA_METHOD_VERSION,
                                "actor": FERC_FED_FVRA_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": (
                                    f"GAO FVRA {rec['record_type']} official={person_name!r} "
                                    f"(title={rec['position_title']}; "
                                    f"newly_minted=opm_plum_appointee:{plum_id}; "
                                    f"candidate_base_anchor={bsys}:{bid}) "
                                    "matches publishable base person by name; held for corroborated ER"
                                ),
                                "audience": "internal_evidence_only",
                                "category": "gao-fvra-revolving-door-candidate",
                                "reason": "GAO FVRA official matches publishable base person without agency corroboration",
                                "locator": ev_locator,
                                "disposition": "held",
                                "ruling": RULING_HELD,
                                "source_sha256": pin_sha,
                            }
                        )

            detail_parts = [
                f"role={rec['record_type']}",
                f"title={rec['position_title']}" if rec["position_title"] else "",
                f"admin={rec['administration']}" if rec["administration"] else "",
                f"note={rec['note']}" if rec["note"] else "",
            ]
            _add_rel(
                {
                    "relationship_type": "appointed_to",
                    "subject_kind": "person",
                    "subject_system": subj_sys,
                    "subject_identifier": subj_id,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": obj_sys,
                    "object_identifier": obj_id,
                    "object_mention_text": obj_mention,
                    "valid_from": valid_from,
                    "valid_through": valid_through,
                    "validity_basis": "stated" if rec["start_date"] is not None else "snapshot",
                    "first_observed_on": valid_from,
                    "last_observed_on": last_obs,
                    "observation_count": 1,
                    "role_detail": ";".join(p for p in detail_parts if p)[:500] or None,
                    "asserted_by": asserter,
                    "method_version": FERC_FED_FVRA_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": (
                        "publisher_stated"
                        if obj_sys != "org_mention"
                        else "publisher_stated_name_endpoint"
                    ),
                    "audience": "publishable",
                    "source_sha256": pin_sha,
                }
            )

        entity_obs_rows = [entity_obs_by_key[k] for k in sorted(entity_obs_by_key)]
        rel_rows = sorted(
            rel_agg.values(),
            key=lambda r: (
                r["relationship_type"],
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["valid_from"],
            ),
        )
        jq_rows.sort(key=lambda r: (r["left_source_identifier"], r["locator"]))

        out = ConnectorOutput(
            entity_obs=table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=table_from_rows(jq_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=tuple(used_pins),
        )
        validate_arrow_table_schema(
            out.entity_obs, ENTITY_OBS_SCHEMA, label="ferc_561_fed_boards.entity_obs"
        )
        validate_arrow_table_schema(
            out.id_claim, ID_CLAIM_SCHEMA, label="ferc_561_fed_boards.id_claim"
        )
        validate_arrow_table_schema(
            out.rel_claim, REL_CLAIM_SCHEMA, label="ferc_561_fed_boards.rel_claim"
        )
        validate_arrow_table_schema(
            out.label_claim, LABEL_CLAIM_SCHEMA, label="ferc_561_fed_boards.label_claim"
        )
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="ferc_561_fed_boards.judgement_or_queue",
        )
        return out


__all__ = [
    "ASSERTER_FED_DIRECTORS",
    "ASSERTER_FERC_561",
    "ASSERTER_FVRA_ACTING",
    "ASSERTER_FVRA_NOMINEE",
    "FED_DISTRICT_BANK_NAMES",
    "FED_RSSD_RE",
    "FERC_CID_RE",
    "FERC_FED_FVRA_METHOD_VERSION",
    "Ferc561FedBoardsConnector",
    "extract_ferc_561_company",
    "extract_ferc_561_directors",
    "normalize_fed_rssd",
    "normalize_ferc_cid",
    "parse_fvra_date",
]
