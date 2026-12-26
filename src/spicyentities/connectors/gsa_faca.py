"""Declarative Wave 3B connector for GSA FACA Advisory Committees & Members (FY2018–FY2025).

Consumes official GSA Federal Advisory Committee Act (FACA) exports across
FY2018–FY2025 (``FACAMembersList2019/2020.csv.gz``, ``FACAMemberList2021..2024.csv.gz``,
``FACAMemberList2025.xlsx``, and ``FACAData2018..2025.zip``), enforcing:

1. **Strict residential/contact PII stripping:** drops ``Member Zip Code``
   (present in FY2019), Designated Federal Officer phone/fax/email columns
   (present in ``Committee History``), and any residential/contact fields; scrubs
   emails and phone numbers from free-text affiliation/role fields.
2. **Cross-year format resilience & bounded archive safety:**
   - Validates every outer ZIP and XLSX container via ``_wave3b_zip`` against
     traversal, backslashes, symlinks, and decompression bombs.
   - Detects pipe-delimited ``|`` FY2024 exports and realigns rows with
     unescaped ``|`` inside ``Occupation Or Affiliation``.
   - Detects true XLSX workbooks by magic bytes (``PK\\x03\\x04``) even when
     upstream links labeled FY2025 as ``.csv``, normalizes ``Committee No``
     float values (``1294.0`` -> ``"1294"``), supports both ``agency abbr``
     and ``agency_abbr`` header variants, and joins ``FACAData*.zip``
     ``Committee History`` AND ``Sub-Committee History`` metadata onto
     ``Committee System ID`` (``COM-xxxxxx``).
3. **Bounded-memory streaming & Witness ER person pool:**
   - Two-pass streaming: Pass 1 loads ``Committee History`` and
     ``Sub-Committee History`` metadata; Pass 2 streams member rows directly
     into bounded on-disk SQLite scratch + streaming Arrow RecordBatches
     (no giant in-memory list).
   - Mints advisory committees as ``tier2_ref`` organizations anchored on
     ``faca_committee_id`` (``once_per_entity``, ``^[1-9][0-9]{0,7}$``).
   - Emits ``faca_committee_member_of`` (``asserted_by='gsa:faca-members'``),
     applying the Daniel Anderl judicial exclusion wall and emitting Witness ER
     review-queue hints strictly on dedicated ``person_mention`` handles
     (``right_source_system=None``, never poisoning base-person ``open_held_keys``).
"""

from __future__ import annotations

import csv
import gc
import gzip
import io
import re
import sqlite3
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
    open_bounded_xlsx,
    open_zip_member_bounded_text,
    read_zip_member_bounded,
    validate_local_path,
    validate_zip_archive,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import NO_VALUE_NAMES, mention_identifier

GSA_FACA_METHOD_VERSION = "gsa-faca-connector@1.0"
GSA_FACA_ACTOR = "connector:gsa-faca"
GSA_FACA_ASSERTER = "gsa:faca-members"
GSA_FACA_RULING_WITNESS_HINT = "e3-s13-held"

FACA_COMMITTEE_ID_RE = re.compile(r"^[1-9][0-9]{0,7}$")
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_PHONE_RE = re.compile(r"(?:\+?1[-.\s]?)?\(?\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}\b")
_ZIP_CODE_RE = re.compile(r"\b\d{5}(?:-\d{4})?\b")
_PII_COL_RE = re.compile(
    r"(?i)(?:zip|postal|phone|fax|e-?mail|address|street|residence|home|ssn|social\s+security|dob|birth)"
)
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES) | frozenset(
    {"vacant", "tbd", "tba", "open", "pending", "unknown", "~", "-", "--"}
)
_ALLOWED_BASE_PERSON_SYSTEMS: tuple[str, ...] = (
    "bioguide",
    "senate_nomination",
    "lda_lobbyist",
    "ct_witness_appearance",
    "opm_plum_appointee",
)
_MIN_FACA_DATE = date(1972, 1, 1)
_MAX_FACA_DATE = date(2100, 12, 31)
_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()
_SQLITE_BATCH_SIZE = 20_000
_ARROW_BATCH_SIZE = 25_000
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)


def _ensure_csv_field_size_limit() -> None:
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)


_ensure_csv_field_size_limit()


def _date_to_days(d: date | None) -> int | None:
    return (d.toordinal() - _EPOCH_ORDINAL) if d is not None else None


def _is_zip_magic(head: bytes) -> bool:
    return head.startswith(b"PK\x03\x04")


def _scrub_contact_pii(value: object) -> str:
    """Remove accidental email addresses and telephone numbers from public role/affiliation text."""
    text = clean_agency_text(value)
    if not text:
        return ""
    text = _EMAIL_RE.sub("", text)
    text = _PHONE_RE.sub("", text)
    return clean_text(text)


def normalize_faca_committee_id(raw: object) -> str | None:
    """Normalize a GSA FACA numeric Committee Number (stripping exact ``.0`` Excel float suffix)."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        val = str(raw)
    elif isinstance(raw, float):
        if not raw.is_integer():
            return None
        val = str(int(raw))
    else:
        val = clean_text(raw)
        if val.endswith(".0"):
            val = val[:-2]
    if not FACA_COMMITTEE_ID_RE.fullmatch(val):
        return None
    return val


def _normalize_fiscal_year(raw: object) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        yr = raw
    elif isinstance(raw, float):
        if not raw.is_integer():
            return None
        yr = int(raw)
    else:
        s = clean_text(raw)
        if s.endswith(".0"):
            s = s[:-2]
        if len(s) != 4 or not s.isdigit():
            return None
        yr = int(s)
    return yr if 1972 <= yr <= 2100 else None


def _build_person_name(first: object, middle: object, last: object) -> str:
    """Assemble clean human name (First [Middle] Last), stripping placeholders and contact PII."""
    f = _scrub_contact_pii(first)
    m = _scrub_contact_pii(middle)
    l_name = _scrub_contact_pii(last)
    if not f or not l_name:
        return ""
    if f.lower() in _NO_VALUE_SET or l_name.lower() in _NO_VALUE_SET:
        return ""
    parts = [f]
    if m and m.lower() not in _NO_VALUE_SET:
        parts.append(m)
    parts.append(l_name)
    full = clean_text(" ".join(parts))
    if not full or full.lower() in _NO_VALUE_SET:
        return ""
    if _EMAIL_RE.search(full) or _PHONE_RE.search(full) or _ZIP_CODE_RE.search(full):
        return ""
    return full


def _strip_pii_columns_from_header(headers: list[str]) -> dict[str, int]:
    """Map normalized non-PII column names -> indices; drop ALL residential/contact PII columns.

    Collapses whitespace and underscores so both ``Agency Abbr`` and ``agency_abbr``
    (and ``Committee No`` / ``committee_no``) resolve identically.
    """
    col_map: dict[str, int] = {}
    for idx, raw_col in enumerate(headers):
        col = re.sub(r"[\s_]+", " ", clean_text(raw_col).lower().rstrip("*")).strip()
        if not col or _PII_COL_RE.search(col):
            continue
        if col not in col_map:
            col_map[col] = idx
    return col_map


def _parse_pipe_row_realigned(
    line: str, expected_cols: int, affil_idx: int | None
) -> list[str]:
    """Parse a FY2024 pipe-delimited row, safely absorbing stray unescaped ``|`` in affiliation."""
    raw = line.rstrip("\r\n")
    parts = raw.split("|")
    if len(parts) == expected_cols:
        return parts
    if len(parts) > expected_cols and affil_idx is not None and 0 <= affil_idx < expected_cols:
        extra = len(parts) - expected_cols
        merged = " / ".join(parts[affil_idx : affil_idx + extra + 1])
        return [*parts[:affil_idx], merged, *parts[affil_idx + extra + 1 :]]
    return parts


def _iter_csv_text_rows(text_stream: io.TextIOBase) -> Iterator[tuple[dict[str, int], list[str]]]:
    first_line = text_stream.readline()
    if not first_line:
        return
    stripped_header = first_line.lstrip("\ufeff").rstrip("\r\n")
    is_pipe = stripped_header.count("|") > stripped_header.count(",")
    if is_pipe:
        headers = [clean_text(c) for c in stripped_header.split("|")]
        col_map = _strip_pii_columns_from_header(headers)
        affil_idx = col_map.get("occupation or affiliation")
        expected = len(headers)
        for line in text_stream:
            if not line.strip():
                continue
            yield col_map, _parse_pipe_row_realigned(line, expected, affil_idx)
    else:
        _ensure_csv_field_size_limit()
        headers = [clean_text(c) for c in next(csv.reader([stripped_header]))]
        col_map = _strip_pii_columns_from_header(headers)
        reader = csv.reader(text_stream)
        for row in reader:
            if not row:
                continue
            yield col_map, row


def _iter_xlsx_rows(
    source: Path | bytes, *, label: str
) -> Iterator[tuple[dict[str, int], list[Any]]]:
    wb = open_bounded_xlsx(source, label=label)
    try:
        ws = wb[wb.sheetnames[0]]
        rows_iter = ws.iter_rows(values_only=True)
        header_raw = next(rows_iter, None)
        if not header_raw:
            return
        headers = [clean_text(c) for c in header_raw]
        col_map = _strip_pii_columns_from_header(headers)
        for row in rows_iter:
            if not row:
                continue
            yield col_map, list(row)
    finally:
        wb.close()


def _is_subcommittee_history_name(lname: str) -> bool:
    return "subcommittee history" in lname or "sub-committee history" in lname


def _is_committee_history_name(lname: str) -> bool:
    return "committee history" in lname and not _is_subcommittee_history_name(lname)


def _is_member_history_name(lname: str) -> bool:
    return (
        "committee member" in lname
        or "sub-committee member" in lname
        or "subcommittee member" in lname
    )


def _extract_committee_meta_from_rows(
    rows_iter: Iterator[tuple[dict[str, int], list[Any]]],
    committees_by_id: dict[str, dict[str, Any]],
    sys_id_to_num: dict[str, str],
    *,
    pin_sha: str | None = None,
    committee_pin_sha: dict[str, str] | None = None,
) -> None:
    """Extract non-PII committee metadata from a ``Committee History`` CSV or XLSX."""
    for col_map, row in rows_iter:

        def _get(col: str) -> Any:
            idx = col_map.get(col)
            return row[idx] if (idx is not None and idx < len(row)) else None

        cid = normalize_faca_committee_id(
            _get("committee number") or _get("committee no")
        )
        if cid is None:
            continue
        sys_id = clean_text(_get("committee: committee system id"))
        if sys_id:
            sys_id_to_num[sys_id] = cid
        cname = clean_agency_text(_get("committee name"))
        ag_abbr = clean_text(_get("agency abbr")).upper()
        ag_name = clean_agency_text(_get("agency name"))
        fy = _normalize_fiscal_year(_get("fiscal year"))
        est_date = parse_date(
            _get("original establishment date"),
            min_date=_MIN_FACA_DATE,
            max_date=_MAX_FACA_DATE,
        )
        term_date = parse_date(
            _get("actual termination date"),
            min_date=_MIN_FACA_DATE,
            max_date=_MAX_FACA_DATE,
        )

        existing = committees_by_id.get(cid)
        if existing is None or (fy is not None and (existing.get("fy") or 0) <= fy):
            committees_by_id[cid] = {
                "committee_number": cid,
                "committee_name": cname or (existing["committee_name"] if existing else ""),
                "agency_abbr": ag_abbr or (existing["agency_abbr"] if existing else ""),
                "agency_name": ag_name or (existing["agency_name"] if existing else ""),
                "fy": fy if fy is not None else (existing["fy"] if existing else None),
                "established": est_date or (existing["established"] if existing else None),
                "terminated": term_date or (existing["terminated"] if existing else None),
            }
            if pin_sha is not None and committee_pin_sha is not None:
                committee_pin_sha[cid] = pin_sha


def _extract_subcommittee_meta_from_rows(
    rows_iter: Iterator[tuple[dict[str, int], list[Any]]],
    sub_sys_id_to_parent: dict[str, tuple[str, str]],
) -> None:
    """Extract ``Committee: Committee System ID -> (Parent Committee, Subcommittee Name)``."""
    for col_map, row in rows_iter:

        def _get(col: str) -> Any:
            idx = col_map.get(col)
            return row[idx] if (idx is not None and idx < len(row)) else None

        sub_sys_id = clean_text(_get("committee: committee system id"))
        if not sub_sys_id:
            continue
        parent_raw = clean_text(_get("parent committee"))
        sub_name = clean_agency_text(_get("subcommittee name"))
        if not parent_raw and not sub_name:
            continue
        prev = sub_sys_id_to_parent.get(sub_sys_id)
        if prev is None:
            sub_sys_id_to_parent[sub_sys_id] = (parent_raw, sub_name)
        else:
            sub_sys_id_to_parent[sub_sys_id] = (
                parent_raw or prev[0],
                sub_name or prev[1],
            )


def _resolve_subcommittee_maps(
    sys_id_to_num: Mapping[str, str],
    sub_sys_id_to_parent: Mapping[str, tuple[str, str]],
) -> tuple[dict[str, str], dict[str, str]]:
    """Resolve subcommittee ``COM-*`` IDs onto parent numeric ``faca_committee_id`` and names."""
    sub_sys_id_to_num: dict[str, str] = {}
    sub_sys_id_to_name: dict[str, str] = {}
    for sub_id, (parent_raw, sub_name) in sub_sys_id_to_parent.items():
        if sub_name:
            sub_sys_id_to_name[sub_id] = sub_name
        cur = parent_raw
        resolved: str | None = None
        for _ in range(4):
            if not cur:
                break
            direct = normalize_faca_committee_id(cur)
            if direct is not None:
                resolved = direct
                break
            mapped = sys_id_to_num.get(cur)
            if mapped is not None:
                resolved = mapped
                break
            nxt = sub_sys_id_to_parent.get(cur)
            if nxt is None or nxt[0] == cur:
                break
            cur = nxt[0]
        if resolved is not None:
            sub_sys_id_to_num[sub_id] = resolved
    return sub_sys_id_to_num, sub_sys_id_to_name


def _load_faca_zip_history(
    path: Path,
    *,
    pin_sha: str,
    committees_by_id: dict[str, dict[str, Any]],
    sys_id_to_num: dict[str, str],
    committee_pin_sha: dict[str, str],
    sub_sys_id_to_parent: dict[str, tuple[str, str]],
) -> None:
    """Pass 1: read ``Committee History`` & ``Sub-Committee History`` from a ``FACAData*.zip``."""
    label = f"gsa_faca:{path.name}"
    with zipfile.ZipFile(path, "r") as zf:
        infos = validate_zip_archive(zf, label=label)
        if any(i.filename == "xl/workbook.xml" for i in infos):
            return  # Standalone XLSX workbook, not a FACAData*.zip archive.

        committee_hist_infos = sorted(
            (
                info
                for info in infos
                if not info.is_dir()
                and "__MACOSX" not in info.filename
                and _is_committee_history_name(Path(info.filename).name.lower())
            ),
            key=lambda i: i.filename,
        )
        subcommittee_hist_infos = sorted(
            (
                info
                for info in infos
                if not info.is_dir()
                and "__MACOSX" not in info.filename
                and _is_subcommittee_history_name(Path(info.filename).name.lower())
            ),
            key=lambda i: i.filename,
        )

        for info in committee_hist_infos:
            if info.filename.lower().endswith(".xlsx"):
                raw_bytes = read_zip_member_bounded(zf, info, label=label)
                _extract_committee_meta_from_rows(
                    _iter_xlsx_rows(raw_bytes, label=f"{label}:{Path(info.filename).name}"),
                    committees_by_id,
                    sys_id_to_num,
                    pin_sha=pin_sha,
                    committee_pin_sha=committee_pin_sha,
                )
            else:
                with open_zip_member_bounded_text(zf, info, label=label) as txt:
                    _extract_committee_meta_from_rows(
                        _iter_csv_text_rows(txt),
                        committees_by_id,
                        sys_id_to_num,
                        pin_sha=pin_sha,
                        committee_pin_sha=committee_pin_sha,
                    )

        for info in subcommittee_hist_infos:
            if info.filename.lower().endswith(".xlsx"):
                raw_bytes = read_zip_member_bounded(zf, info, label=label)
                _extract_subcommittee_meta_from_rows(
                    _iter_xlsx_rows(raw_bytes, label=f"{label}:{Path(info.filename).name}"),
                    sub_sys_id_to_parent,
                )
            else:
                with open_zip_member_bounded_text(zf, info, label=label) as txt:
                    _extract_subcommittee_meta_from_rows(
                        _iter_csv_text_rows(txt),
                        sub_sys_id_to_parent,
                    )


def _extract_member_rows_from_iter(
    rows_iter: Iterator[tuple[dict[str, int], list[Any]]],
    *,
    sys_id_to_num: Mapping[str, str],
    sub_sys_id_to_num: Mapping[str, str],
    sub_sys_id_to_name: Mapping[str, str],
    committees_by_id: dict[str, dict[str, Any]],
    pin_sha: str,
    source_label: str,
    committee_pin_sha: dict[str, str] | None = None,
) -> Iterator[dict[str, Any]]:
    for row_num, (col_map, row) in enumerate(rows_iter, start=2):

        def _get(col: str) -> Any:
            idx = col_map.get(col)
            return row[idx] if (idx is not None and idx < len(row)) else None

        full_name = _build_person_name(
            _get("first name"), _get("middle name"), _get("last name")
        )
        if not full_name:
            continue

        sys_id = clean_text(_get("committee: committee system id"))
        cid = normalize_faca_committee_id(
            _get("committee number") or _get("committee no")
        )
        if cid is None and sys_id:
            cid = sys_id_to_num.get(sys_id) or sub_sys_id_to_num.get(sys_id)

        ag_abbr = clean_text(_get("agency abbr")).upper()
        ag_name = clean_agency_text(_get("agency name"))
        subcommittee = clean_agency_text(_get("subcommittee name"))
        if not subcommittee and sys_id:
            subcommittee = sub_sys_id_to_name.get(sys_id, "")
        fy = _normalize_fiscal_year(_get("fiscal year"))
        chair = clean_text(_get("chairperson"))
        affiliation = _scrub_contact_pii(_get("occupation or affiliation"))
        rep_group = _scrub_contact_pii(_get("represented group"))
        designation = _scrub_contact_pii(_get("member designation"))
        appt_type = _scrub_contact_pii(_get("appointment type"))
        start_dt = parse_date(
            _get("appointment start date"),
            min_date=_MIN_FACA_DATE,
            max_date=_MAX_FACA_DATE,
        )
        end_dt = parse_date(
            _get("appointment end date"),
            min_date=_MIN_FACA_DATE,
            max_date=_MAX_FACA_DATE,
        )
        if start_dt is not None and end_dt is not None and end_dt < start_dt:
            end_dt = None

        if cid is not None and cid not in committees_by_id:
            committees_by_id[cid] = {
                "committee_number": cid,
                "committee_name": "",
                "agency_abbr": ag_abbr,
                "agency_name": ag_name,
                "fy": fy,
                "established": None,
                "terminated": None,
            }
            if committee_pin_sha is not None and cid not in committee_pin_sha:
                committee_pin_sha[cid] = pin_sha
        elif cid is not None:
            meta = committees_by_id[cid]
            if not meta.get("agency_abbr") and ag_abbr:
                meta["agency_abbr"] = ag_abbr
            if not meta.get("agency_name") and ag_name:
                meta["agency_name"] = ag_name

        yield {
            "row_num": row_num,
            "source_label": source_label,
            "pin_sha": pin_sha,
            "full_name": full_name,
            "committee_number": cid,
            "agency_abbr": ag_abbr
            or (committees_by_id[cid]["agency_abbr"] if cid in committees_by_id else ""),
            "agency_name": ag_name
            or (committees_by_id[cid]["agency_name"] if cid in committees_by_id else ""),
            "subcommittee_name": subcommittee,
            "fiscal_year": fy,
            "chairperson": chair,
            "affiliation": affiliation,
            "represented_group": rep_group,
            "designation": designation,
            "appointment_type": appt_type,
            "start_date": start_dt,
            "end_date": end_dt,
        }


def _iter_faca_members_from_file(
    source_path: Path | str,
    *,
    pin_sha: str,
    committees_by_id: dict[str, dict[str, Any]],
    sys_id_to_num: dict[str, str],
    sub_sys_id_to_num: Mapping[str, str],
    sub_sys_id_to_name: Mapping[str, str],
    committee_pin_sha: dict[str, str] | None = None,
    load_inline_history: bool = False,
) -> Iterator[dict[str, Any]]:
    path = validate_local_path(source_path, label="gsa_faca")
    if not path.is_file():
        raise FileNotFoundError(f"GSA FACA input missing: {path}")

    with path.open("rb") as probe:
        magic = probe.read(4)

    label = f"gsa_faca:{path.name}"
    if _is_zip_magic(magic):
        with zipfile.ZipFile(path, "r") as zf:
            infos = validate_zip_archive(zf, label=label)
            is_xlsx = any(i.filename == "xl/workbook.xml" for i in infos)

        if is_xlsx:
            yield from _extract_member_rows_from_iter(
                _iter_xlsx_rows(path, label=label),
                sys_id_to_num=sys_id_to_num,
                sub_sys_id_to_num=sub_sys_id_to_num,
                sub_sys_id_to_name=sub_sys_id_to_name,
                committees_by_id=committees_by_id,
                pin_sha=pin_sha,
                source_label=path.name,
                committee_pin_sha=committee_pin_sha,
            )
            return

        effective_sub_num: Mapping[str, str] = sub_sys_id_to_num
        effective_sub_name: Mapping[str, str] = sub_sys_id_to_name
        if load_inline_history:
            sub_parent_local: dict[str, tuple[str, str]] = {}
            pin_map = committee_pin_sha if committee_pin_sha is not None else {}
            _load_faca_zip_history(
                path,
                pin_sha=pin_sha,
                committees_by_id=committees_by_id,
                sys_id_to_num=sys_id_to_num,
                committee_pin_sha=pin_map,
                sub_sys_id_to_parent=sub_parent_local,
            )
            local_num, local_name = _resolve_subcommittee_maps(sys_id_to_num, sub_parent_local)
            if local_num:
                effective_sub_num = {**sub_sys_id_to_num, **local_num}
            if local_name:
                effective_sub_name = {**sub_sys_id_to_name, **local_name}

        with zipfile.ZipFile(path, "r") as zf:
            infos = validate_zip_archive(zf, label=label)
            member_hist_infos = sorted(
                (
                    info
                    for info in infos
                    if not info.is_dir()
                    and "__MACOSX" not in info.filename
                    and _is_member_history_name(Path(info.filename).name.lower())
                ),
                key=lambda i: i.filename,
            )
            for info in member_hist_infos:
                m_label = f"{path.name}:{Path(info.filename).name}"
                if info.filename.lower().endswith(".xlsx"):
                    raw_bytes = read_zip_member_bounded(zf, info, label=label)
                    yield from _extract_member_rows_from_iter(
                        _iter_xlsx_rows(raw_bytes, label=f"{label}:{Path(info.filename).name}"),
                        sys_id_to_num=sys_id_to_num,
                        sub_sys_id_to_num=effective_sub_num,
                        sub_sys_id_to_name=effective_sub_name,
                        committees_by_id=committees_by_id,
                        pin_sha=pin_sha,
                        source_label=m_label,
                        committee_pin_sha=committee_pin_sha,
                    )
                else:
                    with open_zip_member_bounded_text(zf, info, label=label) as txt:
                        yield from _extract_member_rows_from_iter(
                            _iter_csv_text_rows(txt),
                            sys_id_to_num=sys_id_to_num,
                            sub_sys_id_to_num=effective_sub_num,
                            sub_sys_id_to_name=effective_sub_name,
                            committees_by_id=committees_by_id,
                            pin_sha=pin_sha,
                            source_label=m_label,
                            committee_pin_sha=committee_pin_sha,
                        )
        return

    if path.name.lower().endswith(".gz") or magic[:2] == b"\x1f\x8b":
        with gzip.open(path, "rt", encoding="utf-8-sig", errors="replace") as txt:
            yield from _extract_member_rows_from_iter(
                _iter_csv_text_rows(txt),
                sys_id_to_num=sys_id_to_num,
                sub_sys_id_to_num=sub_sys_id_to_num,
                sub_sys_id_to_name=sub_sys_id_to_name,
                committees_by_id=committees_by_id,
                pin_sha=pin_sha,
                source_label=path.name,
                committee_pin_sha=committee_pin_sha,
            )
        return

    with path.open("r", encoding="utf-8-sig", errors="replace") as txt:
        yield from _extract_member_rows_from_iter(
            _iter_csv_text_rows(txt),
            sys_id_to_num=sys_id_to_num,
            sub_sys_id_to_num=sub_sys_id_to_num,
            sub_sys_id_to_name=sub_sys_id_to_name,
            committees_by_id=committees_by_id,
            pin_sha=pin_sha,
            source_label=path.name,
            committee_pin_sha=committee_pin_sha,
        )


def iter_faca_source_file(
    source_path: Path | str,
    *,
    pin_sha: str,
    committees_by_id: dict[str, dict[str, Any]],
    sys_id_to_num: dict[str, str],
) -> Iterator[dict[str, Any]]:
    """Stream PII-stripped committee & member records from a FACA ``.csv``, ``.csv.gz``, ``.xlsx``, or ``.zip``."""
    yield from _iter_faca_members_from_file(
        source_path,
        pin_sha=pin_sha,
        committees_by_id=committees_by_id,
        sys_id_to_num=sys_id_to_num,
        sub_sys_id_to_num={},
        sub_sys_id_to_name={},
        load_inline_history=True,
    )


def _probe_base_context_for_faca(
    base_tables: Mapping[str, Path],
) -> tuple[
    bool,
    set[tuple[str, str]],
    dict[str, list[tuple[str, str, str]]],
    dict[str, set[str]],
    dict[str, set[str]],
]:
    """Probe base federal agencies & non-judicial publishable people (Daniel Anderl compliant)."""
    ids_path = base_tables.get("linked/entity-identifiers")
    people_path = base_tables.get("linked/people")
    orgs_path = base_tables.get("linked/organizations")
    redir_path = base_tables.get("linked/entity-redirects")
    rels_path = base_tables.get("linked/entity-relationships")
    if not ids_path or not Path(ids_path).is_file():
        return False, set(), {}, {}, {}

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
            pub_non_jud_by_name,
            all_people_by_name,
            person_corroborated_tokens,
        )
    finally:
        con.close()


def _sqlite_rel_rows_to_arrow_table(cur: sqlite3.Cursor) -> pa.Table:
    """Stream aggregated SQLite rows into ``REL_CLAIM_SCHEMA`` RecordBatches at minimal peak RSS."""
    batches: list[pa.RecordBatch] = []
    while True:
        chunk = cur.fetchmany(_ARROW_BATCH_SIZE)
        if not chunk:
            break
        n = len(chunk)
        cols = list(zip(*chunk, strict=True))
        batches.append(
            pa.RecordBatch.from_arrays(
                [
                    pa.array(["faca_committee_member_of"] * n, type=pa.string()),
                    pa.array(["person"] * n, type=pa.string()),
                    pa.array(cols[0], type=pa.string()),
                    pa.array(cols[1], type=pa.string()),
                    pa.array(cols[2], type=pa.string()),
                    pa.array(["organization"] * n, type=pa.string()),
                    pa.array(cols[3], type=pa.string()),
                    pa.array(cols[4], type=pa.string()),
                    pa.array(cols[5], type=pa.string()),
                    pa.array(cols[6], type=pa.date32()),
                    pa.array(cols[7], type=pa.date32()),
                    pa.array(cols[8], type=pa.string()),
                    pa.array(cols[9], type=pa.date32()),
                    pa.array(cols[10], type=pa.date32()),
                    pa.array(cols[11], type=pa.int64()),
                    pa.array(cols[12], type=pa.string()),
                    pa.array([GSA_FACA_ASSERTER] * n, type=pa.string()),
                    pa.array([GSA_FACA_METHOD_VERSION] * n, type=pa.string()),
                    pa.array(cols[13], type=pa.string()),
                    pa.array(cols[14], type=pa.string()),
                    pa.array(["publishable"] * n, type=pa.string()),
                    pa.array(cols[15], type=pa.string()),
                ],
                schema=REL_CLAIM_SCHEMA,
            )
        )
    if not batches:
        return REL_CLAIM_SCHEMA.empty_table()
    return pa.Table.from_batches(batches, schema=REL_CLAIM_SCHEMA)


@dataclass(frozen=True, slots=True)
class GsaFacaConnector:
    """Declarative Wave 3B connector for GSA FACA advisory committees and members (FY18–FY25)."""

    name: str = "gsa_faca"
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
                "Reads official GSA FACA FY18-25 committee & member exports; strips Member Zip Code "
                "and DFO phone/fax/email contact PII; mints advisory committees on faca_committee_id; "
                "emits faca_committee_member_of with Daniel Anderl judicial exclusion and feeds public "
                "member observations into the catalog for Witness ER."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-57ph",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3b/04-gsa-faca.md",
            original_path="artifacts/spicyentities-greedy-goal-20261225/lane_g3_revolving_door/gsa_faca/FACAMemberList2025.xlsx",
            original_sha256="0be7b1c6560747ececee58dab9eec4efd55296267313fac9d36d58f9f41464a7",
            locator_or_page="FACAMemberList2025.xlsx#row[0..2];FACAMemberList2024.csv.gz#L1..L2;FACAMembersList2019.csv.gz#L1..L2;FACAData2025.zip",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3b/images/04_gsa_faca.png",
            sample_limits=(
                "Inspected headers across all FY19-25 member lists, FY24 89,982-row pipe-delimiter "
                "width distribution (31 extra-pipe rows realigned), FY19 Member Zip Code PII strip, "
                "FY25 XLSX Committee No float coercion, and FACAData2018-2025 Committee History DFO PII strip."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#gsa-faca-advisory-committees"
    identifier_systems: tuple[str, ...] = (
        "faca_committee_id",
        "federal_agencies",
        "bioguide",
        "senate_nomination",
        "lda_lobbyist",
        "ct_witness_appearance",
        "opm_plum_appointee",
    )
    relationship_types: tuple[str, ...] = ("faca_committee_member_of",)
    asserters: tuple[str, ...] = (GSA_FACA_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract FACA committee ``entity_obs`` and ``faca_committee_member_of`` edges."""
        pins: list[ConnectorInputPin] = []
        for key, pin in sorted(ctx.input_pins.items()):
            if key == "gsa_faca" or key.startswith("gsa_faca"):
                validate_local_path(pin.path, label=f"gsa_faca:{key}")
                verify_input_pin(pin)
                pins.append(pin)

        if not pins:
            raise ValueError(
                "GsaFacaConnector requires at least one pinned input starting with 'gsa_faca' "
                "in ctx.input_pins"
            )

        # Sort so FACAData*.zip archives (carrying Committee/Sub-Committee History) load chronologically first.
        pins.sort(key=lambda p: (0 if p.path.name.lower().startswith("facadata") else 1, p.path.name))
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        (
            has_base,
            base_fa_anchors,
            pub_non_jud_by_name,
            all_people_by_name,
            person_corroborated_tokens,
        ) = _probe_base_context_for_faca(ctx.base_tables)
        fa_index = load_federal_agency_index(ctx.base_tables)

        committees_by_id: dict[str, dict[str, Any]] = {}
        sys_id_to_num: dict[str, str] = {}
        sub_sys_id_to_parent: dict[str, tuple[str, str]] = {}
        committee_pin_sha: dict[str, str] = {}

        # Pass 1: load Committee History & Sub-Committee History metadata across all FACAData*.zip pins.
        for pin in pins:
            with pin.path.open("rb") as probe:
                magic = probe.read(4)
            if _is_zip_magic(magic):
                _load_faca_zip_history(
                    pin.path,
                    pin_sha=pin.sha256,
                    committees_by_id=committees_by_id,
                    sys_id_to_num=sys_id_to_num,
                    committee_pin_sha=committee_pin_sha,
                    sub_sys_id_to_parent=sub_sys_id_to_parent,
                )

        sub_sys_id_to_num, sub_sys_id_to_name = _resolve_subcommittee_maps(
            sys_id_to_num, sub_sys_id_to_parent
        )
        sub_sys_id_to_parent.clear()

        committee_agency_anchor: dict[str, tuple[str, str] | None] = {}

        def _get_committee_agency_anchor(cid: str) -> tuple[str, str] | None:
            if cid in committee_agency_anchor:
                return committee_agency_anchor[cid]
            meta = committees_by_id.get(cid, {})
            ag_anchor = resolve_federal_agency_anchor(
                [meta.get("agency_name") or "", meta.get("agency_abbr") or ""],
                index=fa_index,
                base_anchors=base_fa_anchors,
                has_base=has_base,
                allow_oig_parent=True,
                allow_eop_suboffice_strip=True,
                allow_legislative_judicial=False,
            )
            committee_agency_anchor[cid] = ag_anchor
            return ag_anchor

        # Pass 2: stream member files directly into an on-disk SQLite scratch DB (~16 MiB RAM,
        # no giant RAM list and no DuckDB buffer-pool overlap with PyArrow!).
        ctx.scratch_dir.mkdir(parents=True, exist_ok=True)
        stage_db = ctx.scratch_dir / "gsa_faca_rel_stage.sqlite"
        if stage_db.is_symlink():
            raise ValueError(f"gsa_faca: refusing symlink scratch database: {stage_db}")
        stage_db.unlink(missing_ok=True)
        jq_rows: list[dict[str, Any]] = []
        queued_hints: set[tuple[str, str, str]] = set()
        sql_con = sqlite3.connect(str(stage_db))
        try:
            sql_con.execute("PRAGMA journal_mode = OFF")
            sql_con.execute("PRAGMA synchronous = OFF")
            sql_con.execute("PRAGMA temp_store = FILE")
            sql_con.execute("PRAGMA cache_size = -16000")
            sql_con.execute(
                """
                CREATE TABLE rel_stage (
                    seq INTEGER PRIMARY KEY,
                    subject_system TEXT NOT NULL,
                    subject_identifier TEXT NOT NULL,
                    subject_mention_text TEXT,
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
                    "INSERT INTO rel_stage VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    pending,
                )
                pending.clear()

            for pin in pins:
                for mrow in _iter_faca_members_from_file(
                    pin.path,
                    pin_sha=pin.sha256,
                    committees_by_id=committees_by_id,
                    sys_id_to_num=sys_id_to_num,
                    sub_sys_id_to_num=sub_sys_id_to_num,
                    sub_sys_id_to_name=sub_sys_id_to_name,
                    committee_pin_sha=committee_pin_sha,
                    load_inline_history=False,
                ):
                    full_name = mrow["full_name"]
                    norm_person = normalize_name(full_name)
                    if not norm_person:
                        continue

                    cid = mrow["committee_number"]
                    if cid is not None:
                        ag_anchor = _get_committee_agency_anchor(cid)
                        if ag_anchor is None and (mrow["agency_name"] or mrow["agency_abbr"]):
                            ag_anchor = resolve_federal_agency_anchor(
                                [mrow["agency_name"], mrow["agency_abbr"]],
                                index=fa_index,
                                base_anchors=base_fa_anchors,
                                has_base=has_base,
                                allow_oig_parent=True,
                                allow_eop_suboffice_strip=True,
                                allow_legislative_judicial=False,
                            )
                            if ag_anchor is not None:
                                committee_agency_anchor[cid] = ag_anchor
                    else:
                        ag_anchor = resolve_federal_agency_anchor(
                            [mrow["agency_name"], mrow["agency_abbr"]],
                            index=fa_index,
                            base_anchors=base_fa_anchors,
                            has_base=has_base,
                            allow_oig_parent=True,
                            allow_eop_suboffice_strip=True,
                            allow_legislative_judicial=False,
                        )

                    if cid is not None:
                        obj_sys = "faca_committee_id"
                        obj_id = cid
                        obj_mention: str | None = None
                    elif ag_anchor is not None and ag_anchor[0] == "federal_agencies":
                        obj_sys, obj_id = ag_anchor
                        obj_mention = None
                    else:
                        sub_text = (
                            mrow["subcommittee_name"]
                            or mrow["agency_name"]
                            or mrow["agency_abbr"]
                        )
                        norm_sub = normalize_name(sub_text)
                        if not sub_text or not norm_sub:
                            continue
                        obj_sys = "org_mention"
                        obj_id = mention_identifier("faca-subcommittee", norm_sub)
                        obj_mention = sub_text

                    ag_token = f"{ag_anchor[0]}:{ag_anchor[1]}" if ag_anchor is not None else None
                    base_hits = pub_non_jud_by_name.get(norm_person, [])
                    total_name_count = len(all_people_by_name.get(norm_person, ()))
                    corroborated = [
                        hit
                        for hit in base_hits
                        if ag_token is not None
                        and ag_token in person_corroborated_tokens.get(hit[0], set())
                    ]

                    fy = mrow["fiscal_year"]
                    fallback_start = date(fy, 1, 1) if fy is not None else ctx.as_of
                    valid_from = mrow["start_date"] or fallback_start
                    valid_through = mrow["end_date"]
                    if valid_through is not None and valid_through < valid_from:
                        valid_through = None
                    validity_basis = "stated" if mrow["start_date"] is not None else "filing_period"
                    first_obs = valid_from
                    last_obs = (
                        max(valid_from, valid_through)
                        if valid_through is not None
                        else max(valid_from, fallback_start)
                    )

                    ev_locator = (
                        f"gsa-faca:gsa_faca_members@sha256:{mrow['pin_sha']}"
                        f"#{mrow['source_label']}:r{mrow['row_num']}"
                    )

                    if len(corroborated) == 1 and total_name_count == 1:
                        _, subj_sys, subj_id = corroborated[0]
                        subj_mention: str | None = None
                        assertion_basis = (
                            "publisher_stated"
                            if obj_sys != "org_mention"
                            else "publisher_stated_name_endpoint"
                        )
                    else:
                        subj_sys = "person_mention"
                        subj_id = mention_identifier(
                            "faca-member", f"{norm_person}|{cid or mrow['agency_abbr']}"
                        )
                        subj_mention = full_name
                        assertion_basis = "publisher_stated_name_endpoint"
                        # Witness ER hint strictly uses dedicated person_mention handle & right=None
                        # (exact plum.py pattern — never poisons base person open_held_keys!).
                        if len(base_hits) == 1 and total_name_count == 1:
                            _, bsys, bid = base_hits[0]
                            hint_key = (subj_id, bsys, bid)
                            if hint_key not in queued_hints:
                                queued_hints.add(hint_key)
                                hint_handle = mention_identifier(
                                    "gsa-faca-witness-hint", f"{subj_id}|{bsys}:{bid}"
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
                                        "method_version": GSA_FACA_METHOD_VERSION,
                                        "actor": GSA_FACA_ACTOR,
                                        "created_at": now_utc,
                                        "retracted_at": None,
                                        "rationale_or_detail": (
                                            f"GSA FACA member={full_name!r} "
                                            f"(mention=person_mention:{subj_id}; "
                                            f"committee={cid or mrow['agency_abbr']}; "
                                            f"affiliation={mrow['affiliation']!r}; "
                                            f"candidate_base_anchor={bsys}:{bid}) "
                                            "matches publishable base person by name; "
                                            "held for Witness ER corroboration"
                                        ),
                                        "audience": "internal_evidence_only",
                                        "category": "gsa-faca-witness-er-candidate",
                                        "reason": "FACA advisory-committee member name matches publishable base person without agency corroboration",
                                        "locator": ev_locator,
                                        "disposition": "held",
                                        "ruling": GSA_FACA_RULING_WITNESS_HINT,
                                        "source_sha256": mrow["pin_sha"],
                                    }
                                )

                    detail_parts = [
                        p
                        for p in (
                            f"affiliation={mrow['affiliation']}" if mrow["affiliation"] else "",
                            "chairperson=Yes" if mrow["chairperson"].lower() == "yes" else "",
                            f"designation={mrow['designation']}" if mrow["designation"] else "",
                            f"represented_group={mrow['represented_group']}"
                            if mrow["represented_group"]
                            else "",
                            f"subcommittee={mrow['subcommittee_name']}"
                            if mrow["subcommittee_name"]
                            else "",
                        )
                        if p
                    ]
                    role_detail = ";".join(detail_parts)[:500] if detail_parts else None

                    seq_num += 1
                    pending.append(
                        (
                            seq_num,
                            subj_sys,
                            subj_id,
                            subj_mention,
                            obj_sys,
                            obj_id,
                            obj_mention,
                            _date_to_days(valid_from),
                            _date_to_days(valid_through),
                            validity_basis,
                            _date_to_days(first_obs),
                            _date_to_days(last_obs),
                            role_detail,
                            ev_locator,
                            assertion_basis,
                            mrow["pin_sha"],
                        )
                    )
                    if len(pending) >= _SQLITE_BATCH_SIZE:
                        _flush_pending()

            _flush_pending()
            sql_con.commit()

            if seq_num == 0:
                rel_table = REL_CLAIM_SCHEMA.empty_table()
            else:
                sql_con.execute(
                    """
                    CREATE TABLE rel_agg_keys AS
                    SELECT
                        MIN(seq) AS first_seq,
                        COUNT(*) AS observation_count,
                        MAX(valid_through) AS valid_through,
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
                        s.subject_mention_text,
                        s.object_system,
                        s.object_identifier,
                        s.object_mention_text,
                        s.valid_from,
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
                        s.valid_from
                    """
                )
                rel_table = _sqlite_rel_rows_to_arrow_table(cur)
                cur.close()
        finally:
            sql_con.close()
            stage_db.unlink(missing_ok=True)
            gc.collect()

        # Build committee entity_obs (keyed on once_per_entity faca_committee_id).
        entity_obs_rows: list[dict[str, Any]] = []
        for cid in sorted(committees_by_id):
            meta = committees_by_id[cid]
            ag_name = meta.get("agency_name") or ""
            ag_abbr = meta.get("agency_abbr") or ""
            ag_anchor = _get_committee_agency_anchor(cid)
            parent_sys: str | None = None
            parent_id: str | None = None
            if ag_anchor is not None and ag_anchor[0] == "federal_agencies":
                parent_sys, parent_id = ag_anchor

            cname = clean_agency_text(meta.get("committee_name"))
            if not cname:
                prefix = ag_name or ag_abbr or "Federal"
                cname = f"{prefix} Advisory Committee #{cid}"
            norm_cname = normalize_name(cname) or cname.lower()
            c_sha = committee_pin_sha.get(cid, pins[0].sha256)
            c_loc = (
                f"gsa-faca:gsa_faca_members@sha256:{c_sha}"
                f"#{compact_json({'faca_committee_id': cid, 'agency_abbr': ag_abbr})}"
            )
            entity_obs_rows.append(
                {
                    "obs_key": f"gsa-faca-committee:{cid}",
                    "entity_kind": "organization",
                    "anchor_system": "faca_committee_id",
                    "anchor_identifier": cid,
                    "canonical_name": cname,
                    "normalized_name": norm_cname,
                    "role_or_kind": "federal_advisory_committee",
                    "parent_anchor_system": parent_sys,
                    "parent_anchor_identifier": parent_id,
                    "state": None,
                    "country": "US",
                    "birth_year": None,
                    "status": "inactive" if meta.get("terminated") is not None else "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": c_sha,
                    "evidence_locator": c_loc,
                }
            )

        jq_rows.sort(key=lambda r: (r["left_source_identifier"], r["locator"]))

        out = ConnectorOutput(
            entity_obs=table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=rel_table,
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=table_from_rows(jq_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=tuple(pins),
        )
        validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="gsa_faca.entity_obs")
        validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="gsa_faca.id_claim")
        validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="gsa_faca.rel_claim")
        validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="gsa_faca.label_claim")
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="gsa_faca.judgement_or_queue",
        )
        return out


__all__ = [
    "FACA_COMMITTEE_ID_RE",
    "GSA_FACA_ASSERTER",
    "GSA_FACA_METHOD_VERSION",
    "GsaFacaConnector",
    "iter_faca_source_file",
    "normalize_faca_committee_id",
]
