"""Declarative Wave 3D connector for EPA TRI parent-company -> facility links.

Hard invariants:
1. HARD ENDPOINT GUARD: refuses any input pin citing ``mv_tri_basic_download``.
2. Keeps chemical poundage strictly in ``spicy-regs``: refuses any
   ``epa_tri_releases`` pin or chemical release columns in ``epa_tri_facilities``.
3. NEVER mints factories as Tier-1 ``organizations`` (``mint_tier = 'tier2_ref'``
   ONLY, anchored on source-scoped ``epa_tri_org`` while keeping
   ``epa_tri_facility`` and ``epa_frs`` strictly as non-primary
   ``NON_MERGE_KEY_SYSTEMS`` attributes!).
4. Emits ONLY ``epa_tri_parent_of`` (Tier-2 ``ref_org`` facility -> corroborated
   spine ``sam`` / ``sec`` parent via standardized parent name + state/DUNS
   corroboration; zero bare fuzzy parent merges!).
"""

from __future__ import annotations

import csv
import io
import math
import re
import struct
import sys
import tempfile
import xml.etree.ElementTree as ET
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa

from spicyentities import guards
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
    stream_file_sha256_and_size,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors._federal_agencies import (
    corp_match_key,
    corp_match_key_sql,
    corp_stem_key,
    corp_stem_key_sql,
    is_safe_corporate_match_name,
    load_federal_agency_index,
    resolve_federal_agency_anchor,
)
from spicyentities.connectors._io import (
    compact_json as _compact_json,
)
from spicyentities.connectors._io import (
    open_bounded_duckdb as _open_duckdb,
)
from spicyentities.connectors._io import (
    register_parquet_view as _register_parquet_literal,
)
from spicyentities.connectors._io import (
    table_from_rows,
)
from spicyentities.connectors._wave3a_zip import (
    DEFAULT_MAX_MEMORY_MEMBER_BYTES,
    DEFAULT_MAX_XLSB_TOTAL_BYTES,
    DEFAULT_MAX_ZENODO_MEMBER_BYTES,
    DEFAULT_MAX_ZENODO_TOTAL_BYTES,
    extract_zip_member_to_file,
    open_bounded_zip_member,
    open_safe_zip,
    read_zip_member_bytes,
    validate_zip_member_name,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

EPA_TRI_METHOD_VERSION = "epa-tri-connector@1.0"
EPA_TRI_ACTOR = "connector:epa-tri"
EPA_TRI_RULING_UNCORROBORATED = "epa-tri-parent-uncorroborated-held"
_EPA_TRI_BASE_ID_SYSTEMS: tuple[str, ...] = (
    "epa_tri_org",
    "epa_tri_facility",
    "epa_frs",
    "sam",
    "sec",
)
_EPA_TRI_EXTENDED_PARENT_SYSTEMS: tuple[str, ...] = (
    "lei",
    "pudl_ex21_sub",
    "federal_agencies",
)

EPA_TRI_FACILITY_RE = re.compile(r"^[0-9]{4}[0-9A-Z][A-Z0-9]{10}$")
EPA_FRS_RE = re.compile(r"^1100[0-9]{8}$")
_DUNS_RE = re.compile(r"^[0-9]{9}$")
_SEC_CIK_RE = re.compile(r"^[0-9]{10}$")
_LEI_RE = re.compile(r"^[A-Z0-9]{18}[0-9]{2}$")
_STATE_US_RE = re.compile(r"^[A-Z]{2}$")
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)


def _ensure_csv_field_size_limit() -> None:
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)


_ensure_csv_field_size_limit()
_ZIP5_RE = re.compile(r"^[0-9]{5}$")
_REMOTE_SCHEME_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+:/{1,2}|(?:md|motherduck):)")
_EXACT_ZENODO_EDGAR_TIERS: frozenset[str] = frozenset(
    {"uspto_own_assignee_exact", "company_name_exact_edgar"}
)
_EXACT_ZENODO_GLEIF_TIERS: frozenset[str] = frozenset(
    {"edgar_name_exact_gleif", "uspto_own_exact_gleif"}
)
_FORBIDDEN_CHEMICAL_COLS = frozenset(
    {
        "chemical_name",
        "total_releases",
        "onsite_releases",
        "offsite_releases",
        "unit_of_measure",
    }
)


@dataclass(frozen=True, slots=True)
class GhgpParentRecord:
    """Single EPA GHGRP facility -> parent company HQ ownership record."""

    frs_id: str
    reporting_year: int
    parent_name: str
    parent_hq_state: str | None
    parent_hq_zip5: str | None
    ownership_pct: float | None


def _assert_safe_local_aux_path(path: Path | str, *, label: str) -> Path:
    raw = str(path)
    if _REMOTE_SCHEME_RE.match(raw):
        raise ValueError(f"EpaTriConnector refuses remote URI path on {label}: {raw!r}")
    resolved = Path(raw)
    if resolved.is_symlink():
        raise ValueError(f"EpaTriConnector refuses symlink path on {label}: {resolved}")
    if not resolved.is_file():
        raise FileNotFoundError(f"EpaTriConnector missing {label} file: {resolved}")
    return resolved


def _read_biff12_records(data: bytes) -> list[tuple[int, bytes]]:
    records: list[tuple[int, bytes]] = []
    pos = 0
    n = len(data)
    while pos < n:
        b = data[pos]
        pos += 1
        rec_id = b & 0x7F
        if b & 0x80:
            if pos >= n:
                raise ValueError("Truncated BIFF12 record ID varint")
            b2 = data[pos]
            pos += 1
            if b2 & 0x80:
                raise ValueError("Invalid multi-byte BIFF12 record ID varint")
            rec_id |= (b2 & 0x7F) << 7
        rec_len = 0
        shift = 0
        terminated = False
        for _ in range(4):
            if pos >= n:
                raise ValueError("Truncated BIFF12 record length varint")
            lb = data[pos]
            pos += 1
            rec_len |= (lb & 0x7F) << shift
            if not (lb & 0x80):
                terminated = True
                break
            shift += 7
        if not terminated:
            raise ValueError("Unterminated BIFF12 record length varint")
        if pos + rec_len > n:
            raise ValueError(
                f"Truncated BIFF12 record payload: need {rec_len} bytes at offset {pos}, only {n - pos} remain"
            )
        records.append((rec_id, data[pos : pos + rec_len]))
        pos += rec_len
    return records


def _read_xlwidestring(buf: bytes, off: int) -> tuple[str, int]:
    if off < 0 or off + 4 > len(buf):
        raise ValueError(f"Truncated BIFF12 XLWideString header at offset {off} (len={len(buf)})")
    cch = struct.unpack_from("<I", buf, off)[0]
    off += 4
    byte_len = cch * 2
    if off + byte_len > len(buf):
        raise ValueError(
            f"Truncated BIFF12 XLWideString payload: cch={cch} requires {byte_len} bytes at offset {off} (len={len(buf)})"
        )
    return buf[off : off + byte_len].decode("utf-16-le", errors="replace"), off + byte_len


def _decode_rk(val: int) -> float:
    is_int = bool(val & 2)
    div100 = bool(val & 1)
    if is_int:
        num: float = float((val >> 2) - (0x40000000 if (val & 0x80000000) else 0))
    else:
        num = struct.unpack("<d", struct.pack("<Q", (val & 0xFFFFFFFC) << 32))[0]
    return num / 100.0 if div100 else num


def _normalize_ghgp_frs(raw: Any) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        if not math.isfinite(raw) or raw < 0:
            return None
        s = str(int(raw))
    else:
        s = str(raw).strip()
        if s.endswith(".0") and s[:-2].isdigit():
            s = s[:-2]
    return s if EPA_FRS_RE.fullmatch(s) else None


def _normalize_ghgp_zip5(raw: Any) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        if not math.isfinite(raw) or raw < 0:
            return None
        digits = str(int(raw)).zfill(5)
    else:
        digits = re.sub(r"[^0-9]", "", str(raw).strip())
    if not digits:
        return None
    zip5 = digits[:5].zfill(5) if len(digits) < 5 else digits[:5]
    return zip5 if _ZIP5_RE.fullmatch(zip5) and zip5 != "00000" else None


def _normalize_ghgp_pct(raw: Any) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        return float(raw) if math.isfinite(raw) else None
    s = str(raw).strip().rstrip("%").strip()
    if not s:
        return None
    try:
        parsed = float(s)
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _add_ghgp_record(
    index: dict[str, list[GhgpParentRecord]],
    *,
    frs_raw: Any,
    year_raw: Any,
    parent_raw: Any,
    state_raw: Any,
    zip_raw: Any,
    pct_raw: Any,
    fallback_year: int | None = None,
) -> None:
    frs_id = _normalize_ghgp_frs(frs_raw)
    parent_name = str(parent_raw or "").strip()
    if not frs_id or not parent_name:
        return
    year: int | None = None
    if isinstance(year_raw, (int, float)) and not isinstance(year_raw, bool):
        if math.isfinite(year_raw):
            year = int(year_raw)
    else:
        ys = str(year_raw or "").strip()
        if ys.endswith(".0") and ys[:-2].isdigit():
            ys = ys[:-2]
        if ys.isdigit():
            year = int(ys)
    if year is None:
        year = fallback_year
    if year is None or not (1990 <= year <= 2035):
        return
    st_s = str(state_raw or "").strip().upper()
    hq_state = st_s if _STATE_US_RE.fullmatch(st_s) else None
    hq_zip5 = _normalize_ghgp_zip5(zip_raw)
    pct = _normalize_ghgp_pct(pct_raw)
    index.setdefault(frs_id, []).append(
        GhgpParentRecord(
            frs_id=frs_id,
            reporting_year=year,
            parent_name=parent_name,
            parent_hq_state=hq_state,
            parent_hq_zip5=hq_zip5,
            ownership_pct=pct,
        )
    )


def load_ghgp_parent_index(path: Path) -> dict[str, list[GhgpParentRecord]]:
    """Read EPA GHGRP parent-company workbook (``.xlsb``, ``.parquet``, or ``.csv``) keyed by ``epa_frs``.

    Implements a zero-dependency pure-stdlib BIFF12 reader for ``.xlsb`` workbooks
    (such as ``epa_ghgp_data_parent_company.xlsb``) with strict bounded ZIP and
    binary-record bounds checking, refusing symlinks, remote URIs, traversal,
    zip bombs, and malformed records fail-closed with ``ValueError``.
    """
    safe_path = _assert_safe_local_aux_path(path, label="ghgp_parent_path")
    index: dict[str, list[GhgpParentRecord]] = {}
    suffix = safe_path.suffix.lower()

    if suffix == ".xlsb":
        with open_safe_zip(
            safe_path,
            max_member_bytes=DEFAULT_MAX_MEMORY_MEMBER_BYTES,
            max_total_bytes=DEFAULT_MAX_XLSB_TOTAL_BYTES,
        ) as zf:
            total_budget = [DEFAULT_MAX_XLSB_TOTAL_BYTES]
            names_set = set(zf.namelist())
            wb_bytes = read_zip_member_bytes(
                zf,
                "xl/workbook.bin",
                max_bytes=DEFAULT_MAX_MEMORY_MEMBER_BYTES,
                total_budget=total_budget,
            )
            sheets: list[tuple[str, str]] = []
            for rec_id, payload in _read_biff12_records(wb_bytes):
                if rec_id == 0x009C:  # BrtBundleSh
                    if len(payload) < 12:
                        raise ValueError(f"Truncated BIFF12 BrtBundleSh record (len={len(payload)})")
                    rel_id, off = _read_xlwidestring(payload, 8)
                    sname, _ = _read_xlwidestring(payload, off)
                    sheets.append((rel_id, sname))

            rels_bytes = read_zip_member_bytes(
                zf,
                "xl/_rels/workbook.bin.rels",
                max_bytes=DEFAULT_MAX_MEMORY_MEMBER_BYTES,
                total_budget=total_budget,
            )
            try:
                rels_root = ET.fromstring(rels_bytes)
            except ET.ParseError as exc:
                raise ValueError(
                    f"Malformed XLSB relationships XML in {safe_path.name!r}: {exc}"
                ) from exc
            rel_map = {
                el.attrib.get("Id", ""): el.attrib.get("Target", "")
                for el in rels_root
            }

            sst: list[str] = []
            if "xl/sharedStrings.bin" in names_set:
                sst_bytes = read_zip_member_bytes(
                    zf,
                    "xl/sharedStrings.bin",
                    max_bytes=DEFAULT_MAX_MEMORY_MEMBER_BYTES,
                    total_budget=total_budget,
                )
                for rec_id, payload in _read_biff12_records(sst_bytes):
                    if rec_id == 0x0013:  # BrtSSTItem
                        if len(payload) < 5:
                            raise ValueError(f"Truncated BIFF12 BrtSSTItem record (len={len(payload)})")
                        s, _ = _read_xlwidestring(payload, 1)
                        sst.append(s)

            for rel_id, sname in sheets:
                target_rel = rel_map.get(rel_id, "").strip()
                if not target_rel:
                    continue
                if target_rel.startswith("/"):
                    target_rel = target_rel.lstrip("/")
                target = target_rel if target_rel.startswith("xl/") else f"xl/{target_rel}"
                validate_zip_member_name(target, archive_name=safe_path.name)
                if target not in names_set:
                    continue
                fallback_yr = int(sname.strip()) if sname.strip().isdigit() else None
                cur_row = -1
                headers: dict[str, int] = {}
                row_cells: dict[int, Any] = {}

                def _flush(r_idx: int, cells: dict[int, Any], hdrs: dict[str, int], fb_yr: int | None) -> None:
                    if r_idx == 0:
                        for c_idx, val in cells.items():
                            hdrs[str(val or "").strip().upper()] = c_idx
                        return
                    frs_c = hdrs.get("FRS ID (FACILITY)")
                    if frs_c is None:
                        frs_c = hdrs.get("FRS ID")
                    pname_c = hdrs.get("PARENT COMPANY NAME")
                    if frs_c is None or pname_c is None:
                        return
                    yr_c = hdrs.get("REPORTING YEAR")
                    st_c = hdrs.get("PARENT CO. STATE")
                    zip_c = hdrs.get("PARENT CO. ZIP")
                    pct_c = hdrs.get("PARENT CO. PERCENT OWNERSHIP")
                    _add_ghgp_record(
                        index,
                        frs_raw=cells.get(frs_c),
                        year_raw=cells.get(yr_c) if yr_c is not None else fb_yr,
                        parent_raw=cells.get(pname_c),
                        state_raw=cells.get(st_c) if st_c is not None else None,
                        zip_raw=cells.get(zip_c) if zip_c is not None else None,
                        pct_raw=cells.get(pct_c) if pct_c is not None else None,
                        fallback_year=fb_yr,
                    )

                sheet_bytes = read_zip_member_bytes(
                    zf,
                    target,
                    max_bytes=DEFAULT_MAX_MEMORY_MEMBER_BYTES,
                    total_budget=total_budget,
                )
                for rec_id, payload in _read_biff12_records(sheet_bytes):
                    if rec_id == 0x0000:  # BrtRowHdr
                        if len(payload) < 4:
                            raise ValueError(f"Truncated BIFF12 BrtRowHdr record (len={len(payload)})")
                        if cur_row >= 0:
                            _flush(cur_row, row_cells, headers, fallback_yr)
                        cur_row = struct.unpack_from("<I", payload, 0)[0]
                        row_cells = {}
                    elif cur_row >= 0 and rec_id in (0x0002, 0x0005, 0x0006, 0x0007, 0x0008, 0x0009):
                        if rec_id in (0x0005, 0x0009):
                            if len(payload) < 16:
                                raise ValueError(
                                    f"Truncated BIFF12 numeric cell record 0x{rec_id:04X} (len={len(payload)})"
                                )
                        elif len(payload) < 12:
                            raise ValueError(
                                f"Truncated BIFF12 cell record 0x{rec_id:04X} (len={len(payload)})"
                            )
                        col = struct.unpack_from("<I", payload, 0)[0]
                        if rec_id == 0x0007:  # BrtCellIsst
                            isst = struct.unpack_from("<I", payload, 8)[0]
                            if isst >= len(sst):
                                raise ValueError(
                                    f"BIFF12 shared string index {isst} out of range (len={len(sst)})"
                                )
                            val: Any = sst[isst]
                        elif rec_id == 0x0002:  # BrtCellRk
                            val = _decode_rk(struct.unpack_from("<I", payload, 8)[0])
                        elif rec_id in (0x0005, 0x0009):  # BrtCellReal / BrtFmlaNum
                            val = struct.unpack_from("<d", payload, 8)[0]
                        else:  # BrtCellSt / BrtFmlaString
                            val, _ = _read_xlwidestring(payload, 8)
                        row_cells[col] = val
                if cur_row >= 0:
                    _flush(cur_row, row_cells, headers, fallback_yr)
    elif suffix == ".parquet":
        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "ghgp_src", safe_path, reject_symlinks=True)
            cols = {str(r[0]).upper(): str(r[0]) for r in con.execute("DESCRIBE ghgp_src").fetchall()}
            frs_c = cols.get("FRS ID (FACILITY)") or cols.get("FRS_ID") or cols.get("FRS ID")
            yr_c = cols.get("REPORTING YEAR") or cols.get("REPORTING_YEAR")
            pn_c = cols.get("PARENT COMPANY NAME") or cols.get("PARENT_COMPANY_NAME")
            st_c = cols.get("PARENT CO. STATE") or cols.get("PARENT_HQ_STATE") or cols.get("PARENT_STATE")
            zp_c = cols.get("PARENT CO. ZIP") or cols.get("PARENT_HQ_ZIP") or cols.get("PARENT_ZIP")
            pc_c = cols.get("PARENT CO. PERCENT OWNERSHIP") or cols.get("OWNERSHIP_PCT")
            if frs_c and pn_c:
                sel = [
                    f'"{frs_c}"',
                    f'"{yr_c}"' if yr_c else "NULL",
                    f'"{pn_c}"',
                    f'"{st_c}"' if st_c else "NULL",
                    f'"{zp_c}"' if zp_c else "NULL",
                    f'"{pc_c}"' if pc_c else "NULL",
                ]
                for row in con.execute(f"SELECT {', '.join(sel)} FROM ghgp_src").fetchall():
                    _add_ghgp_record(
                        index,
                        frs_raw=row[0],
                        year_raw=row[1],
                        parent_raw=row[2],
                        state_raw=row[3],
                        zip_raw=row[4],
                        pct_raw=row[5],
                    )
        finally:
            con.close()
    elif suffix == ".csv":
        _ensure_csv_field_size_limit()
        with safe_path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
            reader = csv.DictReader(fh)
            if reader.fieldnames:
                reader.fieldnames = [f.strip().upper() for f in reader.fieldnames]
                for rec in reader:
                    _add_ghgp_record(
                        index,
                        frs_raw=rec.get("FRS ID (FACILITY)") or rec.get("FRS_ID") or rec.get("FRS ID"),
                        year_raw=rec.get("REPORTING YEAR") or rec.get("REPORTING_YEAR"),
                        parent_raw=rec.get("PARENT COMPANY NAME") or rec.get("PARENT_COMPANY_NAME"),
                        state_raw=rec.get("PARENT CO. STATE") or rec.get("PARENT_HQ_STATE") or rec.get("PARENT_STATE"),
                        zip_raw=rec.get("PARENT CO. ZIP") or rec.get("PARENT_HQ_ZIP") or rec.get("PARENT_ZIP"),
                        pct_raw=rec.get("PARENT CO. PERCENT OWNERSHIP") or rec.get("OWNERSHIP_PCT"),
                    )
    else:
        raise ValueError(f"Unsupported GHGRP parent file format (expected .xlsb, .parquet, or .csv): {safe_path.name}")

    for frs_id, recs in index.items():
        recs.sort(
            key=lambda r: (
                -r.reporting_year,
                -(r.ownership_pct if r.ownership_pct is not None else -1.0),
                r.parent_name,
            )
        )
    return index


def load_zenodo_parent_bridge(path: Path) -> dict[str, set[tuple[str, str]]]:
    """Load exact Zenodo 25470584 ``corp_match_key -> {(sec/lei, id)}`` bridge for EPA GHGRP corroboration."""
    safe_path = _assert_safe_local_aux_path(path, label="zenodo_crosswalk_path")
    raw_rows: list[tuple[str, str, str, str, str, str]] = []

    def _from_parquet(pq_path: Path) -> None:
        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "z_dir", pq_path, reject_symlinks=True)
            cols = {str(r[0]).lower(): str(r[0]) for r in con.execute("DESCRIBE z_dir").fetchall()}
            req = ("edgar_cik_10", "edgar_official_name", "edgar_match_tier", "gleif_lei", "gleif_legal_name", "gleif_match_tier")
            sel = [f'CAST("{cols[c]}" AS VARCHAR)' if c in cols else "CAST(NULL AS VARCHAR)" for c in req]
            for row in con.execute(f"SELECT {', '.join(sel)} FROM z_dir").fetchall():
                raw_rows.append(tuple(str(x or "").strip() for x in row))  # type: ignore[arg-type]
        finally:
            con.close()

    if safe_path.suffix.lower() == ".zip":
        with open_safe_zip(
            safe_path,
            max_member_bytes=DEFAULT_MAX_ZENODO_MEMBER_BYTES,
            max_total_bytes=DEFAULT_MAX_ZENODO_TOTAL_BYTES,
        ) as zf:
            pq_mems = sorted(
                m for m in zf.namelist() if m.endswith("01_firm_directory.parquet") and not m.startswith("__MACOSX/")
            )
            if pq_mems:
                with tempfile.TemporaryDirectory() as td:
                    ext = Path(td) / "01_firm_directory.parquet"
                    extract_zip_member_to_file(
                        zf,
                        pq_mems[0],
                        ext,
                        max_bytes=DEFAULT_MAX_ZENODO_MEMBER_BYTES,
                    )
                    _from_parquet(ext)
            else:
                csv_mems = sorted(
                    m for m in zf.namelist() if m.endswith("01_firm_directory.csv") and not m.startswith("__MACOSX/")
                )
                if csv_mems:
                    _ensure_csv_field_size_limit()
                    with open_bounded_zip_member(
                        zf, csv_mems[0], max_bytes=DEFAULT_MAX_ZENODO_MEMBER_BYTES
                    ) as fh:
                        rd = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace", newline=""))
                        for rec in rd:
                            raw_rows.append(
                                (
                                    (rec.get("edgar_cik_10") or "").strip(),
                                    (rec.get("edgar_official_name") or "").strip(),
                                    (rec.get("edgar_match_tier") or "").strip(),
                                    (rec.get("gleif_lei") or "").strip(),
                                    (rec.get("gleif_legal_name") or "").strip(),
                                    (rec.get("gleif_match_tier") or "").strip(),
                                )
                            )
    elif safe_path.suffix.lower() == ".parquet":
        _from_parquet(safe_path)
    elif safe_path.suffix.lower() == ".csv":
        _ensure_csv_field_size_limit()
        with safe_path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
            for rec in csv.DictReader(fh):
                raw_rows.append(
                    (
                        (rec.get("edgar_cik_10") or "").strip(),
                        (rec.get("edgar_official_name") or "").strip(),
                        (rec.get("edgar_match_tier") or "").strip(),
                        (rec.get("gleif_lei") or "").strip(),
                        (rec.get("gleif_legal_name") or "").strip(),
                        (rec.get("gleif_match_tier") or "").strip(),
                    )
                )

    ckey_to_ids: dict[str, set[tuple[str, str]]] = {}
    for cik_r, e_name, e_tier, lei_r, g_name, g_tier in raw_rows:
        if e_tier not in _EXACT_ZENODO_EDGAR_TIERS or g_tier not in _EXACT_ZENODO_GLEIF_TIERS:
            continue
        cik_digits = re.sub(r"[^0-9]", "", cik_r)
        cik = cik_digits.zfill(10) if cik_digits and len(cik_digits) <= 10 and int(cik_digits) > 0 else None
        lei = lei_r.upper() if _LEI_RE.fullmatch(lei_r.upper()) else None
        if not cik and not lei:
            continue
        for nm in (e_name, g_name):
            if not is_safe_corporate_match_name(nm):
                continue
            ck = corp_match_key(nm)
            if not ck:
                continue
            if cik and _SEC_CIK_RE.fullmatch(cik):
                ckey_to_ids.setdefault(ck, set()).add(("sec", cik))
            if lei:
                ckey_to_ids.setdefault(ck, set()).add(("lei", lei))
    return ckey_to_ids


def _names_agree_for_ghgp(tri_parent: str, ghgp_parent: str) -> bool:
    """Return True when EPA TRI parent and EPA GHGRP parent describe the same corporate parent."""
    t_ck = corp_match_key(tri_parent)
    g_ck = corp_match_key(ghgp_parent)
    if not t_ck or not g_ck:
        return False
    if t_ck == g_ck:
        return True
    t_stem = corp_stem_key(tri_parent)
    g_stem = corp_stem_key(ghgp_parent)
    if t_stem and g_stem and t_stem == g_stem and (len(t_stem.split()) >= 2 or len(t_stem) >= 6):
        return True
    # Handles TRI parenthetical abbreviations like "GENERAL ELECTRIC CO (GE CO)" vs GHGRP "GENERAL ELECTRIC CO".
    t_toks = t_ck.split()
    g_toks = g_ck.split()
    if len(g_toks) >= 2 and len(t_toks) > len(g_toks) and t_toks[: len(g_toks)] == g_toks:
        return True
    if len(t_toks) >= 2 and len(g_toks) > len(t_toks) and g_toks[: len(t_toks)] == t_toks:
        return True
    return False


def _select_ghgp_parent(
    records: list[GhgpParentRecord] | None,
    *,
    tri_year: int,
    tri_parent: str,
) -> GhgpParentRecord | None:
    """Pick the most relevant controlling GHGRP parent record for ``(frs_id, tri_year)``."""
    if not records:
        return None
    # 1. Exact TRI parent agreement (newest year first, controlling ownership preferred).
    if tri_parent:
        agreeing = [r for r in records if _names_agree_for_ghgp(tri_parent, r.parent_name)]
        if agreeing:
            exact_yr = [r for r in agreeing if r.reporting_year == tri_year]
            return exact_yr[0] if exact_yr else agreeing[0]
    # 2. Recent controlling owner (within <= 2 years of TRI reporting year, majority >= 50% ownership).
    recent = [
        r
        for r in records
        if abs(tri_year - r.reporting_year) <= 2
        and (r.ownership_pct is None or r.ownership_pct >= 50.0)
    ]
    if recent:
        recent.sort(
            key=lambda r: (
                abs(tri_year - r.reporting_year),
                -(r.ownership_pct if r.ownership_pct is not None else -1.0),
                -r.reporting_year,
            )
        )
        return recent[0]
    return None


def _allowed_epa_parent_systems() -> tuple[str, ...]:
    rel_sig = guards.RELATIONSHIP_TYPES.get("epa_tri_parent_of")
    sig_objs = set(rel_sig[1]) if rel_sig is not None else {"sam", "sec"}
    allowed = ["sam", "sec"]
    for sys_name in _EPA_TRI_EXTENDED_PARENT_SYSTEMS:
        if sys_name in guards.SYSTEM_DEFINITIONS and sys_name in sig_objs:
            allowed.append(sys_name)
    return tuple(allowed)


def _probe_base_spine_parents(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
    allowed_systems: tuple[str, ...],
    cand_ckeys: set[str],
    cand_stems: set[str],
    cand_duns: set[str],
    duns_crosswalk_path: Path | None = None,
) -> tuple[
    dict[str, list[tuple[str, str, str, str, bool]]],
    dict[str, list[tuple[str, str, str, str, bool]]],
    dict[tuple[str, str], list[tuple[str, str, str]]],
    dict[str, set[str]],
    dict[str, set[str]],
    set[tuple[str, str]],
]:
    """Index redirect-resolved active publishable parent orgs across allowed systems by
    ``corp_match_key``, SEC canonical ``corp_stem_key``, ``(corp_match_key, state)``, and
    verified 9-digit DUNS crosswalk using bounded-memory DuckDB SQL SEMI JOINs.

    Hardening invariants (P0-1, P1-2, P2-3):
    - Semi-joins ``base_orgs``, ``base_labels``, and ``sam-entities-ref`` in DuckDB SQL against
      the candidate keys/DUNS observed in TRI before ``.fetchall()`` (zero multi-million-row OOM).
    - Filters ``base_ids`` by ``valid_from`` / ``valid_through`` / ``audience = 'publishable'``.
    - Excludes ``former`` and ``short`` labels from cross-state matching (canonical/dba/alias only).
    - Restricts stem fallback strictly to ``sec`` canonical names (exact ``corp_match_key`` elsewhere).
    - Resolves secondary ``sam`` UEIs on ``sec``-anchored orgs so verified SAM DUNS maps onto them too!
    """
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    labels_path = base_tables.get("linked/entity-labels")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not orgs_path
        or not ids_path
        or not Path(orgs_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, {}, {}, {}, {}, set()
    con = _open_duckdb()
    try:
        _register_parquet_literal(con, "b_orgs", Path(orgs_path))
        _register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            _register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            resolved_org = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            resolved_org = "i.org_id"

        b_ids_cols = {
            str(r[0]).lower() for r in con.execute("DESCRIBE b_ids").fetchall()
        }
        as_of_iso = as_of.isoformat()
        id_aud_clause = (
            "AND i.audience = 'publishable'" if "audience" in b_ids_cols else ""
        )
        id_vf_clause = (
            f"AND (i.valid_from IS NULL OR i.valid_from <= CAST('{as_of_iso}' AS DATE))"
            if "valid_from" in b_ids_cols
            else ""
        )
        id_vt_clause = (
            f"AND (i.valid_through IS NULL OR i.valid_through >= CAST('{as_of_iso}' AS DATE))"
            if "valid_through" in b_ids_cols
            else ""
        )

        con.register(
            "cand_ckeys",
            pa.table({"k": pa.array(sorted(cand_ckeys), type=pa.string())}),
        )
        con.register(
            "cand_stems",
            pa.table({"k": pa.array(sorted(cand_stems), type=pa.string())}),
        )
        con.register(
            "cand_duns",
            pa.table({"duns": pa.array(sorted(cand_duns), type=pa.string())}),
        )

        sys_in_sql = ", ".join(f"'{s}'" for s in allowed_systems)
        o_ckey_sql = corp_match_key_sql("o.canonical_name")
        o_stem_sql = corp_stem_key_sql("o.canonical_name")

        # 1. Fetch active publishable federal_agencies anchors (tiny: ~500 rows).
        base_fa_anchors: set[tuple[str, str]] = set()
        if "federal_agencies" in allowed_systems:
            for (sid_raw,) in con.execute(
                f"""
                SELECT DISTINCT i.source_identifier
                FROM b_ids AS i
                {redir_join}
                JOIN b_orgs AS o ON o.org_id = {resolved_org}
                WHERE i.entity_kind = 'organization'
                  AND i.is_primary = TRUE
                  AND i.source_system = 'federal_agencies'
                  AND o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
                  {id_aud_clause}
                  {id_vf_clause}
                  {id_vt_clause}
                """
            ).fetchall():
                if sid_raw:
                    base_fa_anchors.add(("federal_agencies", str(sid_raw)))

        # 2. Semi-join candidate corporate parent names in SQL before .fetchall() (P0-1).
        rows = con.execute(
            f"""
            SELECT o.org_id, o.canonical_name, UPPER(COALESCE(o.state, '')) AS st,
                   i.source_system, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.entity_kind = 'organization'
              AND i.is_primary = TRUE
              AND o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
              AND i.source_system IN ({sys_in_sql})
              AND i.source_system <> 'federal_agencies'
              {id_aud_clause}
              {id_vf_clause}
              {id_vt_clause}
              AND (
                  {o_ckey_sql} IN (SELECT k FROM cand_ckeys)
                  OR (i.source_system = 'sec' AND {o_stem_sql} IN (SELECT k FROM cand_stems))
              )
            """
        ).fetchall()

        matched_org_ids: set[str] = set()
        anchor_to_org: dict[tuple[str, str], str] = {}
        by_ckey: dict[str, list[tuple[str, str, str, str, bool]]] = {}
        by_sec_canon_stem: dict[str, list[tuple[str, str, str, str, bool]]] = {}
        by_ckey_state: dict[tuple[str, str], list[tuple[str, str, str]]] = {}

        seen_ckey: set[tuple[str, str, str]] = set()
        seen_stem: set[tuple[str, str, str]] = set()
        seen_ckey_state: set[tuple[str, str, str]] = set()

        def _index_name(
            raw_name: str,
            oid: str,
            ssys: str,
            sid: str,
            st: str,
            is_t1: bool,
            *,
            is_sec_canonical: bool,
        ) -> None:
            ckey = corp_match_key(raw_name)
            if not ckey:
                return
            if (ckey, ssys, oid) not in seen_ckey:
                seen_ckey.add((ckey, ssys, oid))
                by_ckey.setdefault(ckey, []).append((oid, ssys, sid, st, is_t1))
            if st and (ckey, st, oid) not in seen_ckey_state:
                seen_ckey_state.add((ckey, st, oid))
                by_ckey_state.setdefault((ckey, st), []).append((oid, ssys, sid))
            if is_sec_canonical and ssys == "sec":
                stem = corp_stem_key(raw_name)
                if stem and (stem, ssys, oid) not in seen_stem:
                    seen_stem.add((stem, ssys, oid))
                    by_sec_canon_stem.setdefault(stem, []).append(
                        (oid, ssys, sid, st, is_t1)
                    )

        for oid_raw, cname, st_raw, ssys_raw, sid_raw in rows:
            oid = str(oid_raw)
            ssys = str(ssys_raw)
            sid = str(sid_raw)
            st = str(st_raw or "")
            is_t1 = not oid.startswith("ref_org:")
            matched_org_ids.add(oid)
            anchor_to_org[(ssys, sid)] = oid
            _index_name(
                str(cname or ""), oid, ssys, sid, st, is_t1, is_sec_canonical=True
            )

        # 3. Semi-join base_labels strictly on canonical/dba/alias (NEVER former/short per P1-2!).
        if labels_path and Path(labels_path).is_file() and cand_ckeys:
            _register_parquet_literal(con, "b_labels", Path(labels_path))
            l_ckey_sql = corp_match_key_sql("l.label")
            lbl_cols = {
                str(r[0]).lower() for r in con.execute("DESCRIBE b_labels").fetchall()
            }
            lbl_vf = (
                f"AND (l.valid_from IS NULL OR l.valid_from <= CAST('{as_of_iso}' AS DATE))"
                if "valid_from" in lbl_cols
                else ""
            )
            lbl_vt = (
                f"AND (l.valid_through IS NULL OR l.valid_through >= CAST('{as_of_iso}' AS DATE))"
                if "valid_through" in lbl_cols
                else ""
            )
            for oid_raw, lbl, st_raw, ssys_raw, sid_raw in con.execute(
                f"""
                SELECT o.org_id, l.label, UPPER(COALESCE(o.state, '')) AS st,
                       i.source_system, i.source_identifier
                FROM b_labels AS l
                JOIN b_orgs AS o ON o.org_id = l.entity_id
                JOIN b_ids AS i ON i.org_id = o.org_id AND i.entity_kind = 'organization' AND i.is_primary = TRUE
                WHERE l.entity_kind = 'organization'
                  AND l.label_kind IN ('canonical', 'dba', 'alias')
                  AND o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
                  AND i.source_system IN ({sys_in_sql})
                  AND i.source_system <> 'federal_agencies'
                  {id_aud_clause}
                  {id_vf_clause}
                  {id_vt_clause}
                  {lbl_vf}
                  {lbl_vt}
                  AND {l_ckey_sql} IN (SELECT k FROM cand_ckeys)
                """
            ).fetchall():
                oid = str(oid_raw)
                ssys = str(ssys_raw)
                sid = str(sid_raw)
                st = str(st_raw or "")
                is_t1 = not oid.startswith("ref_org:")
                matched_org_ids.add(oid)
                anchor_to_org[(ssys, sid)] = oid
                _index_name(
                    str(lbl or ""), oid, ssys, sid, st, is_t1, is_sec_canonical=False
                )

        # 4. Build verified 9-digit DUNS maps via SQL SEMI JOIN (P0-1 + P2-3):
        #    Include ALL active SAM UEIs (including secondary SAM IDs on SEC-anchored orgs!)
        #    for matched_org_ids, plus any org whose DUNS appears in cand_duns.
        verified_duns_orgs: dict[str, set[str]] = {}
        org_verified_duns: dict[str, set[str]] = {}
        con.register(
            "matched_orgs",
            pa.table({"org_id": pa.array(sorted(matched_org_ids), type=pa.string())}),
        )
        sam_ref_path = base_tables.get("source/sam-entities-ref")
        for candidate_path in (sam_ref_path, duns_crosswalk_path):
            if not candidate_path or not Path(candidate_path).is_file():
                continue
            _register_parquet_literal(
                con,
                "duns_src",
                Path(candidate_path),
                reject_symlinks=(candidate_path == duns_crosswalk_path),
            )
            cols = {
                str(r[0]).lower(): str(r[0])
                for r in con.execute("DESCRIBE duns_src").fetchall()
            }
            duns_col = next(
                (cols[c] for c in ("duns", "duns_number", "parent_duns") if c in cols),
                None,
            )
            if not duns_col:
                continue
            duns_clean_sql = f"regexp_replace(COALESCE(CAST(d.{duns_col} AS VARCHAR), ''), '[^0-9]', '', 'g')"
            if "uei" in cols:
                for oid_raw, digits_raw in con.execute(
                    f"""
                    SELECT DISTINCT {resolved_org} AS resolved_oid, {duns_clean_sql} AS duns_digits
                    FROM duns_src AS d
                    JOIN b_ids AS i
                      ON i.entity_kind = 'organization'
                     AND i.source_system = 'sam'
                     AND i.source_identifier = TRIM(CAST(d.{cols['uei']} AS VARCHAR))
                    {redir_join}
                    JOIN b_orgs AS o ON o.org_id = {resolved_org}
                    WHERE o.status IN ('active', 'inactive')
                      AND o.audience = 'publishable'
                      {id_aud_clause}
                      {id_vf_clause}
                      {id_vt_clause}
                      AND regexp_full_match({duns_clean_sql}, '^[0-9]{{9}}$')
                      AND {duns_clean_sql} <> '000000000'
                      AND (
                          {resolved_org} IN (SELECT org_id FROM matched_orgs)
                          OR {duns_clean_sql} IN (SELECT duns FROM cand_duns)
                      )
                    """
                ).fetchall():
                    oid = str(oid_raw)
                    digits = str(digits_raw)
                    verified_duns_orgs.setdefault(digits, set()).add(oid)
                    org_verified_duns.setdefault(oid, set()).add(digits)
            elif "source_system" in cols and "source_identifier" in cols:
                for oid_raw, digits_raw in con.execute(
                    f"""
                    SELECT DISTINCT {resolved_org} AS resolved_oid, {duns_clean_sql} AS duns_digits
                    FROM duns_src AS d
                    JOIN b_ids AS i
                      ON i.entity_kind = 'organization'
                     AND i.source_system = TRIM(CAST(d.{cols['source_system']} AS VARCHAR))
                     AND i.source_identifier = TRIM(CAST(d.{cols['source_identifier']} AS VARCHAR))
                    {redir_join}
                    JOIN b_orgs AS o ON o.org_id = {resolved_org}
                    WHERE o.status IN ('active', 'inactive')
                      AND o.audience = 'publishable'
                      {id_aud_clause}
                      {id_vf_clause}
                      {id_vt_clause}
                      AND regexp_full_match({duns_clean_sql}, '^[0-9]{{9}}$')
                      AND {duns_clean_sql} <> '000000000'
                      AND (
                          {resolved_org} IN (SELECT org_id FROM matched_orgs)
                          OR {duns_clean_sql} IN (SELECT duns FROM cand_duns)
                      )
                    """
                ).fetchall():
                    oid = str(oid_raw)
                    digits = str(digits_raw)
                    verified_duns_orgs.setdefault(digits, set()).add(oid)
                    org_verified_duns.setdefault(oid, set()).add(digits)

        return (
            by_ckey,
            by_sec_canon_stem,
            by_ckey_state,
            verified_duns_orgs,
            org_verified_duns,
            base_fa_anchors,
        )
    finally:
        con.close()


def _resolve_cross_state_parent(
    std_parent: str,
    *,
    duns: str | None,
    by_ckey: Mapping[str, list[tuple[str, str, str, str, bool]]],
    by_sec_canon_stem: Mapping[str, list[tuple[str, str, str, str, bool]]],
    org_verified_duns: Mapping[str, set[str]],
    allowed_systems: tuple[str, ...],
) -> tuple[tuple[str, str], str] | None:
    """Resolve an unambiguous Fortune 500 / multi-state corporate parent across tiered authoritative registries.

    Enforces (P1-2):
    1. ``is_safe_corporate_match_name(std_parent)`` (blocks generic tokens & family offices/trusts).
    2. Strict tier priority (``sec`` -> all ``sam`` -> ``lei`` -> ``pudl_ex21_sub``); uniqueness is
       checked across ALL orgs within each registry (no Tier-1 SAM shadowing multiple Tier-2 SAMs!),
       and multi-org ambiguity within ANY authoritative tier fails closed (never falls through!).
    3. Stem matching is restricted strictly to ``sec`` canonical names; all other tiers and labels
       require exact ``corp_match_key`` equality.
    4. DUNS non-contradiction: if TRI reports a 9-digit DUNS and the candidate org carries verified
       SAM DUNS record(s) that exclude it, reject fail-closed!
    """
    if not is_safe_corporate_match_name(std_parent):
        return None
    ckey = corp_match_key(std_parent)
    stem = corp_stem_key(std_parent)
    if not ckey:
        return None

    def _check_duns_ok(oid: str) -> bool:
        if duns is None:
            return True
        known = org_verified_duns.get(oid)
        if not known:
            return True
        return duns in known

    ckey_hits = by_ckey.get(ckey, [])
    sec_stem_hits = by_sec_canon_stem.get(stem, []) if stem else []
    stem_distinctive = bool(stem) and (len(stem.split()) >= 2 or len(stem) >= 6)

    tiers: list[tuple[str, str, bool]] = [
        ("sec", "cross_state_unique_sec", True),
        ("sam", "cross_state_unique_sam", False),
    ]
    if "lei" in allowed_systems:
        tiers.append(("lei", "cross_state_unique_lei", False))
    if "pudl_ex21_sub" in allowed_systems:
        tiers.append(("pudl_ex21_sub", "cross_state_unique_pudl", False))

    for sys_name, mode_label, allow_stem in tiers:
        exact_tier = [h for h in ckey_hits if h[1] == sys_name]
        exact_oids = {h[0] for h in exact_tier}
        if len(exact_oids) == 1:
            oid, tsys, tid, _hq_st, _t1 = exact_tier[0]
            if _check_duns_ok(oid):
                return (tsys, tid), mode_label
            return None
        if len(exact_oids) > 1:
            return None  # Ambiguous within authoritative tier -> hold fail-closed!

        if allow_stem and stem_distinctive:
            stem_tier = [h for h in sec_stem_hits if h[1] == sys_name]
            stem_oids = {h[0] for h in stem_tier}
            if len(stem_oids) == 1:
                oid, tsys, tid, _hq_st, _t1 = stem_tier[0]
                if _check_duns_ok(oid):
                    return (tsys, tid), f"{mode_label}_stem"
                return None
            if len(stem_oids) > 1:
                return None

    return None


@dataclass(frozen=True, slots=True)
class EpaTriConnector:
    """Declarative Wave 3D connector for EPA TRI facility -> corroborated SAM/SEC parent links."""

    name: str = "epa_tri"
    version: str = "3d.1.0"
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
                "Reads public EPA TRI Basic Data Files facility metadata only (forbidding broken "
                "mv_tri_basic_download and keeping chemical poundage strictly in spicy-regs); never "
                "mints factories as Tier-1 organizations; parent links require standardized parent + "
                "state/DUNS corroboration."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-8ap4",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3a/epa_ghgp_parent_review.md",
            original_path="raw/epa-ghgp/epa_ghgp_data_parent_company.xlsb",
            original_sha256="5613dd8454b08deb160e3f1dec18c1a9b45464bc0ef8453c97989ea0d4fdbce2",
            locator_or_page="xl/workbook.bin;xl/worksheets/sheet1.bin#row=0-6;epa_tri_facilities.parquet",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3a/plates/wave3a_epa_ghgp_parent.svg",
            sample_limits=(
                "Full 14-sheet BIFF12 parse (136,585 rows, 13,043 distinct FRS IDs) of "
                "epa_ghgp_data_parent_company.xlsb + verbatim inspection of 2023 sheet rows 0-6 "
                "(FRS ID, parent HQ state/ZIP, ownership %) and EPA TRI facility metadata contract."
            ),
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#epa-tri"
    relationship_types: tuple[str, ...] = ("epa_tri_parent_of",)
    asserters: tuple[str, ...] = ("epa:tri-basic",)
    ghgp_parent_path: Path | None = None
    zenodo_crosswalk_path: Path | None = None
    ghgp_parent_pin: ConnectorInputPin | None = None
    zenodo_crosswalk_pin: ConnectorInputPin | None = None

    def __post_init__(self) -> None:
        # Eagerly validate auxiliary paths and bind content-hashed ConnectorInputPins so
        # connector_engine.compute_phase_key() and _scan_embedded_pins_and_receipts
        # automatically invalidate phase_cache_dir on any content change and block symlinks!
        if self.ghgp_parent_path is not None:
            resolved_ghgp = _assert_safe_local_aux_path(
                self.ghgp_parent_path, label="ghgp_parent_path"
            )
            if self.ghgp_parent_pin is None:
                ghgp_sha, _ = stream_file_sha256_and_size(resolved_ghgp)
                object.__setattr__(
                    self,
                    "ghgp_parent_pin",
                    ConnectorInputPin(
                        system="epa_frs",
                        provenance="retained",
                        path=resolved_ghgp,
                        sha256=ghgp_sha,
                        observed_at="1970-01-01T00:00:00Z",
                        scope="epa:ghgp-parent-company",
                    ),
                )
        if self.ghgp_parent_pin is not None:
            _assert_safe_local_aux_path(self.ghgp_parent_pin.path, label="ghgp_parent_pin")

        if self.zenodo_crosswalk_path is not None:
            resolved_zen = _assert_safe_local_aux_path(
                self.zenodo_crosswalk_path, label="zenodo_crosswalk_path"
            )
            if self.zenodo_crosswalk_pin is None:
                zen_sha, _ = stream_file_sha256_and_size(resolved_zen)
                object.__setattr__(
                    self,
                    "zenodo_crosswalk_pin",
                    ConnectorInputPin(
                        system="lei",
                        provenance="retained",
                        path=resolved_zen,
                        sha256=zen_sha,
                        observed_at="1970-01-01T00:00:00Z",
                        scope="zenodo:25470584-cik-lei",
                    ),
                )
        if self.zenodo_crosswalk_pin is not None:
            _assert_safe_local_aux_path(
                self.zenodo_crosswalk_pin.path, label="zenodo_crosswalk_pin"
            )

    @property
    def identifier_systems(self) -> tuple[str, ...]:
        extra = tuple(
            s for s in _allowed_epa_parent_systems() if s not in _EPA_TRI_BASE_ID_SYSTEMS
        )
        return (*_EPA_TRI_BASE_ID_SYSTEMS, *extra)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if "epa_tri_releases" in ctx.input_pins:
            raise ValueError(
                "EpaTriConnector refuses 'epa_tri_releases': chemical poundage must remain strictly in spicy-regs"
            )
        if "epa_tri_facilities" not in ctx.input_pins:
            raise ValueError(
                "EpaTriConnector requires pinned input 'epa_tri_facilities' in ctx.input_pins"
            )

        pin = ctx.input_pins["epa_tri_facilities"]
        if pin.source_url and "mv_tri_basic_download" in pin.source_url.lower():
            raise ValueError(
                "EpaTriConnector hard endpoint guard: forbidden broken 500 mv_tri_basic_download URL"
            )
        safe_fac_path = _assert_safe_local_aux_path(pin.path, label="epa_tri_facilities")
        pin_sha, _ = verify_input_pin(pin)

        duns_pin = ctx.input_pins.get("sam_duns_crosswalk")
        ghgp_pin = ctx.input_pins.get("epa_ghgp_parents")
        zenodo_pin = ctx.input_pins.get("zenodo_corporate_crosswalk")
        used_pins = [pin]
        safe_duns_path: Path | None = None
        if duns_pin is not None:
            safe_duns_path = _assert_safe_local_aux_path(
                duns_pin.path, label="sam_duns_crosswalk"
            )
            verify_input_pin(duns_pin)
            used_pins.append(duns_pin)

        resolved_ghgp_path: Path | None = None
        if ghgp_pin is not None:
            resolved_ghgp_path = _assert_safe_local_aux_path(
                ghgp_pin.path, label="epa_ghgp_parents"
            )
            verify_input_pin(ghgp_pin)
            used_pins.append(ghgp_pin)
        elif self.ghgp_parent_pin is not None:
            resolved_ghgp_path = _assert_safe_local_aux_path(
                self.ghgp_parent_pin.path, label="ghgp_parent_pin"
            )
            verify_input_pin(self.ghgp_parent_pin)
            used_pins.append(self.ghgp_parent_pin)

        resolved_zenodo_path: Path | None = None
        if zenodo_pin is not None:
            resolved_zenodo_path = _assert_safe_local_aux_path(
                zenodo_pin.path, label="zenodo_corporate_crosswalk"
            )
            verify_input_pin(zenodo_pin)
            used_pins.append(zenodo_pin)
        elif self.zenodo_crosswalk_pin is not None:
            resolved_zenodo_path = _assert_safe_local_aux_path(
                self.zenodo_crosswalk_pin.path, label="zenodo_crosswalk_pin"
            )
            verify_input_pin(self.zenodo_crosswalk_pin)
            used_pins.append(self.zenodo_crosswalk_pin)

        ghgp_by_frs: dict[str, list[GhgpParentRecord]] = (
            load_ghgp_parent_index(resolved_ghgp_path)
            if resolved_ghgp_path is not None
            else {}
        )
        zenodo_ckey_to_ids: dict[str, set[tuple[str, str]]] = (
            load_zenodo_parent_bridge(resolved_zenodo_path)
            if resolved_zenodo_path is not None
            else {}
        )

        # P0-1: Read TRI facilities FIRST to collect candidate parent keys/DUNS before
        # querying base tables via DuckDB SQL SEMI JOIN (eliminates multi-million-row OOM).
        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "tri_fac", safe_fac_path, reject_symlinks=True)
            cols = {
                str(r[0]).lower() for r in con.execute("DESCRIBE tri_fac").fetchall()
            }
            leaked_chem = cols & _FORBIDDEN_CHEMICAL_COLS
            if leaked_chem:
                raise ValueError(
                    f"EpaTriConnector refuses chemical release column(s) {sorted(leaked_chem)}; keep poundage in spicy-regs"
                )
            rows = con.execute(
                """
                SELECT reporting_year, tri_facility_id, frs_id, facility_name,
                       city, state, naics_primary,
                       standardized_parent_company_name, parent_company_db_num
                FROM tri_fac
                ORDER BY tri_facility_id ASC, reporting_year ASC
                """
            ).fetchall()
        finally:
            con.close()

        cand_ckeys: set[str] = set()
        cand_stems: set[str] = set()
        cand_duns: set[str] = set()
        for row in rows:
            sp = str(row[7] or "").strip()
            if sp:
                ck = corp_match_key(sp)
                if ck:
                    cand_ckeys.add(ck)
                st_k = corp_stem_key(sp)
                if st_k:
                    cand_stems.add(st_k)
            frs_v = str(row[2] or "").strip()
            if frs_v and frs_v in ghgp_by_frs:
                for grec in ghgp_by_frs[frs_v]:
                    g_ck = corp_match_key(grec.parent_name)
                    if g_ck:
                        cand_ckeys.add(g_ck)
                    g_st = corp_stem_key(grec.parent_name)
                    if g_st:
                        cand_stems.add(g_st)
            dv = str(row[8] or "").strip()
            if dv and _DUNS_RE.fullmatch(dv) and int(dv) > 0:
                cand_duns.add(dv)

        allowed_systems = _allowed_epa_parent_systems()
        (
            by_ckey,
            by_sec_canon_stem,
            by_ckey_state,
            verified_duns_orgs,
            org_verified_duns,
            base_fa_anchors,
        ) = _probe_base_spine_parents(
            ctx.base_tables,
            as_of=ctx.as_of,
            allowed_systems=allowed_systems,
            cand_ckeys=cand_ckeys,
            cand_stems=cand_stems,
            cand_duns=cand_duns,
            duns_crosswalk_path=safe_duns_path,
        )
        # Optional direct base anchor lookup for Zenodo CIK/LEI corroboration (bounded to Zenodo IDs).
        base_zenodo_anchors: dict[tuple[str, str], tuple[str, str, str, str]] = {}
        if zenodo_ckey_to_ids:
            orgs_p = ctx.base_tables.get("linked/organizations")
            ids_p = ctx.base_tables.get("linked/entity-identifiers")
            redir_p = ctx.base_tables.get("linked/entity-redirects")
            cand_z_ids = sorted(
                {
                    sid
                    for ck in cand_ckeys
                    for _sys, sid in zenodo_ckey_to_ids.get(ck, ())
                }
            )
            if (
                cand_z_ids
                and orgs_p
                and ids_p
                and Path(orgs_p).is_file()
                and Path(ids_p).is_file()
            ):
                zcon = _open_duckdb()
                try:
                    _register_parquet_literal(zcon, "zb_orgs", Path(orgs_p), reject_symlinks=True)
                    _register_parquet_literal(zcon, "zb_ids", Path(ids_p), reject_symlinks=True)
                    zcon.register(
                        "cand_z_ids",
                        pa.table({"sid": pa.array(cand_z_ids, type=pa.string())}),
                    )
                    if redir_p and Path(redir_p).is_file():
                        _register_parquet_literal(zcon, "zb_redir", Path(redir_p), reject_symlinks=True)
                        z_rj = "LEFT JOIN zb_redir AS r ON r.superseded_id = i.org_id"
                        z_oid = "COALESCE(r.current_id, i.org_id)"
                    else:
                        z_rj = ""
                        z_oid = "i.org_id"
                    zb_cols = {str(r[0]).lower() for r in zcon.execute("DESCRIBE zb_ids").fetchall()}
                    z_as_of_iso = ctx.as_of.isoformat()
                    z_aud_sql = "AND i.audience = 'publishable'" if "audience" in zb_cols else ""
                    z_vf_sql = (
                        f"AND (i.valid_from IS NULL OR i.valid_from <= CAST('{z_as_of_iso}' AS DATE))"
                        if "valid_from" in zb_cols
                        else ""
                    )
                    z_vt_sql = (
                        f"AND (i.valid_through IS NULL OR i.valid_through >= CAST('{z_as_of_iso}' AS DATE))"
                        if "valid_through" in zb_cols
                        else ""
                    )
                    for ssys, sid, oid, st_r, p_sys, p_id in zcon.execute(
                        f"""
                        WITH active_ids AS (
                            SELECT {z_oid} AS org_id, i.source_system, i.source_identifier, i.is_primary
                            FROM zb_ids AS i
                            {z_rj}
                            JOIN zb_orgs AS o ON o.org_id = {z_oid}
                            WHERE i.entity_kind = 'organization'
                              AND o.status IN ('active', 'inactive')
                              AND o.audience = 'publishable'
                              {z_aud_sql}
                              {z_vf_sql}
                              {z_vt_sql}
                        ),
                        prim AS (
                            SELECT org_id, source_system AS p_sys, source_identifier AS p_id
                            FROM active_ids
                            WHERE is_primary = TRUE
                        )
                        SELECT a.source_system, a.source_identifier, a.org_id,
                               UPPER(COALESCE(o.state, '')) AS st, p.p_sys, p.p_id
                        FROM active_ids AS a
                        JOIN prim AS p ON p.org_id = a.org_id
                        JOIN zb_orgs AS o ON o.org_id = a.org_id
                        WHERE a.source_system IN ('sec', 'lei')
                          AND a.source_identifier IN (SELECT sid FROM cand_z_ids)
                        """
                    ).fetchall():
                        if str(p_sys) in allowed_systems:
                            base_zenodo_anchors[(str(ssys), str(sid))] = (
                                str(oid),
                                str(p_sys),
                                str(p_id),
                                str(st_r or ""),
                            )
                finally:
                    zcon.close()

        fa_index = (
            load_federal_agency_index(ctx.base_tables)
            if "federal_agencies" in allowed_systems
            else None
        )
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        # Group observations by (tri_facility_id, corroborated parent) so multi-year filings collapse cleanly.
        entity_obs_by_tri: dict[str, dict[str, Any]] = {}
        id_claims_seen: set[tuple[str, str, str]] = set()
        id_claim_rows: list[dict[str, Any]] = []
        rel_agg: dict[tuple[str, str, str], dict[str, Any]] = {}
        jq_rows: list[dict[str, Any]] = []
        queued_parents: set[str] = set()

        for (
            year_raw,
            tri_raw,
            frs_raw,
            fac_name_raw,
            _city,
            st_raw,
            naics_raw,
            std_parent_raw,
            duns_raw,
        ) in rows:
            tri_id = str(tri_raw or "").strip().upper()
            fac_name = str(fac_name_raw or "").strip()
            if not EPA_TRI_FACILITY_RE.fullmatch(tri_id) or not fac_name:
                continue
            if year_raw is None or isinstance(year_raw, bool):
                continue
            if isinstance(year_raw, float):
                if not math.isfinite(year_raw) or not year_raw.is_integer():
                    continue
                year = int(year_raw)
            elif isinstance(year_raw, int):
                year = year_raw
            else:
                ys = str(year_raw).strip()
                if ys.endswith(".0"):
                    ys = ys[:-2]
                if not ys.isascii() or not ys.isdigit():
                    continue
                year = int(ys)
            if not (1900 <= year <= 2100):
                continue
            frs_id = str(frs_raw or "").strip() or None
            if frs_id and not EPA_FRS_RE.fullmatch(frs_id):
                frs_id = None
            st = str(st_raw or "").strip().upper() or None
            if st and not re.fullmatch(r"[A-Z]{2}", st):
                st = None
            std_parent = str(std_parent_raw or "").strip()
            duns = str(duns_raw or "").strip() or None
            if duns and (not _DUNS_RE.fullmatch(duns) or int(duns) == 0):
                duns = None

            ghgp_rec = (
                _select_ghgp_parent(
                    ghgp_by_frs.get(frs_id) if frs_id else None,
                    tri_year=year,
                    tri_parent=std_parent,
                )
                if ghgp_by_frs
                else None
            )
            if not std_parent and ghgp_rec is None:
                continue

            effective_parent = std_parent or (ghgp_rec.parent_name if ghgp_rec is not None else "")
            norm_parent = normalize_name(effective_parent)
            ckey_parent = corp_match_key(effective_parent)
            if not norm_parent or not ckey_parent:
                continue

            # J0-5 + ss-8ap4 KILL-5 Tiered Parent Resolution:
            # 0) Authoritative federal agency match (e.g. US DEPARTMENT OF DEFENSE -> defense-department).
            # 1) Exact normalized corporate name + facility state match.
            # 2) Exact normalized corporate name + verified DUNS crosswalk match.
            # 3) Unambiguous cross-state Fortune 500 / multi-state corporate parent across
            #    SEC -> Tier-1 SAM -> all-tier SAM -> LEI -> PUDL (guarded by generic-token
            #    rejection + DUNS non-contradiction so conflicting DUNS still hold!).
            # 4) ss-8ap4 GHGRP FRS parent HQ state/ZIP & legal name corroboration (plus optional Zenodo CIK<->LEI).
            matched_target: tuple[str, str] | None = None
            corroboration_mode = ""
            ghgp_meta_tag = ""

            if std_parent:
                if "federal_agencies" in allowed_systems and base_fa_anchors:
                    fa_hit = resolve_federal_agency_anchor(
                        [std_parent],
                        index=fa_index,
                        base_anchors=base_fa_anchors,
                        has_base=True,
                        allow_oig_parent=False,
                        allow_eop_suboffice_strip=False,
                        allow_legislative_judicial=False,
                    )
                    if fa_hit is not None and fa_hit[0] == "federal_agencies":
                        matched_target = fa_hit
                        corroboration_mode = "exact_federal_agency_parent"

                if matched_target is None:
                    state_hits = by_ckey_state.get((ckey_parent, st), []) if st else []
                    if len(state_hits) == 1:
                        s_oid, tsys, tid = state_hits[0]
                        # P1-2: Enforce DUNS non-contradiction on Tier 1 exact+state match too!
                        known_duns = org_verified_duns.get(s_oid)
                        if duns is None or not known_duns or duns in known_duns:
                            matched_target = (tsys, tid)
                            corroboration_mode = "exact_standardized_parent+state"

                if matched_target is None and duns is not None and duns in verified_duns_orgs:
                    duns_orgs = verified_duns_orgs[duns]
                    duns_confirmed = [
                        h for h in by_ckey.get(ckey_parent, []) if h[0] in duns_orgs
                    ]
                    if len({h[0] for h in duns_confirmed}) == 1:
                        _oid, tsys, tid, _hq_st, _t1 = duns_confirmed[0]
                        matched_target = (tsys, tid)
                        corroboration_mode = "exact_standardized_parent+verified_duns"

                if matched_target is None:
                    cross_hit = _resolve_cross_state_parent(
                        std_parent,
                        duns=duns,
                        by_ckey=by_ckey,
                        by_sec_canon_stem=by_sec_canon_stem,
                        org_verified_duns=org_verified_duns,
                        allowed_systems=allowed_systems,
                    )
                    if cross_hit is not None:
                        matched_target, corroboration_mode = cross_hit

            # Tier 4 (ss-8ap4 KILL-5): EPA GHGRP parent HQ State/ZIP + clean legal name corroboration!
            if matched_target is None and ghgp_rec is not None:
                g_ckey = corp_match_key(ghgp_rec.parent_name)
                g_hq_st = ghgp_rec.parent_hq_state
                g_hq_zip = ghgp_rec.parent_hq_zip5
                tag_parts = [f"ghgp_year={ghgp_rec.reporting_year}"]
                if g_hq_st:
                    tag_parts.append(f"ghgp_hq_state={g_hq_st}")
                if g_hq_zip:
                    tag_parts.append(f"ghgp_hq_zip={g_hq_zip}")
                if ghgp_rec.ownership_pct is not None:
                    tag_parts.append(f"ghgp_pct={ghgp_rec.ownership_pct:g}")
                ghgp_tag_candidate = ";".join(tag_parts)

                # 4a) Exact TRI standardized parent + GHGRP parent HQ state (solves facility-state != HQ-state!)
                if std_parent and g_hq_st:
                    hq_hits = by_ckey_state.get((ckey_parent, g_hq_st), [])
                    if len(hq_hits) == 1:
                        s_oid, tsys, tid = hq_hits[0]
                        known_duns = org_verified_duns.get(s_oid)
                        if duns is None or not known_duns or duns in known_duns:
                            matched_target = (tsys, tid)
                            corroboration_mode = "ghgp_frs+std_parent+hq_state"
                            ghgp_meta_tag = ghgp_tag_candidate

                # 4b) Exact GHGRP parent legal name + GHGRP parent HQ state
                if matched_target is None and g_ckey and g_hq_st:
                    ghq_hits = by_ckey_state.get((g_ckey, g_hq_st), [])
                    if len(ghq_hits) == 1:
                        s_oid, tsys, tid = ghq_hits[0]
                        known_duns = org_verified_duns.get(s_oid)
                        if duns is None or not known_duns or duns in known_duns:
                            matched_target = (tsys, tid)
                            corroboration_mode = "ghgp_frs+ghgp_parent+hq_state"
                            ghgp_meta_tag = ghgp_tag_candidate

                # 4c) Zenodo 25470584 exact CIK/LEI bridge corroborated by GHGRP parent HQ state (non-contradictory)
                if matched_target is None and zenodo_ckey_to_ids:
                    z_cands: dict[str, tuple[str, str, str]] = {}
                    for probe_ck in (g_ckey, ckey_parent):
                        if not probe_ck:
                            continue
                        for z_sys, z_id in zenodo_ckey_to_ids.get(probe_ck, ()):
                            hit = base_zenodo_anchors.get((z_sys, z_id))
                            if hit is None:
                                continue
                            z_oid, p_sys, p_id, b_st = hit
                            if g_hq_st and b_st and b_st != g_hq_st:
                                continue
                            known_duns = org_verified_duns.get(z_oid)
                            if duns is not None and known_duns and duns not in known_duns:
                                continue
                            z_cands[z_oid] = (p_sys, p_id, b_st)
                    if len(z_cands) == 1:
                        p_sys, p_id, _b_st = next(iter(z_cands.values()))
                        matched_target = (p_sys, p_id)
                        corroboration_mode = "ghgp_frs+zenodo_cik_lei"
                        ghgp_meta_tag = ghgp_tag_candidate

                # 4d) Unambiguous cross-state SEC/SAM/LEI on clean GHGRP legal name (with HQ state non-contradiction!)
                if matched_target is None and g_ckey and g_ckey != ckey_parent:
                    cross_g = _resolve_cross_state_parent(
                        ghgp_rec.parent_name,
                        duns=duns,
                        by_ckey=by_ckey,
                        by_sec_canon_stem=by_sec_canon_stem,
                        org_verified_duns=org_verified_duns,
                        allowed_systems=allowed_systems,
                    )
                    if cross_g is not None:
                        (tsys, tid), cmode = cross_g
                        # Require HQ-state non-contradiction across BOTH by_ckey and by_sec_canon_stem!
                        hq_ok = True
                        if g_hq_st:
                            g_stem = corp_stem_key(ghgp_rec.parent_name)
                            check_hits = list(by_ckey.get(g_ckey, []))
                            if g_stem:
                                check_hits.extend(by_sec_canon_stem.get(g_stem, []))
                            for _oid, h_sys, h_id, h_st, _t1 in check_hits:
                                if (h_sys, h_id) == (tsys, tid) and h_st and h_st != g_hq_st:
                                    hq_ok = False
                                    break
                        if hq_ok:
                            matched_target = (tsys, tid)
                            corroboration_mode = f"ghgp_frs+{cmode}"
                            ghgp_meta_tag = ghgp_tag_candidate

            if matched_target is None:
                qkey = f"{tri_id}|{norm_parent}"
                if qkey not in queued_parents:
                    queued_parents.add(qkey)
                    handle = mention_identifier("epa-tri-parent", qkey)
                    loc = f"spicy-regs:epa_tri_facilities@sha256:{pin_sha}#{_compact_json({'tri_facility_id': tri_id, 'year': year})}"
                    jq_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": handle,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "positive",
                            "evidence_grade": None,
                            "method_version": EPA_TRI_METHOD_VERSION,
                            "actor": EPA_TRI_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"tri_facility_id={tri_id}; standardized_parent={effective_parent}; "
                                f"state={st}; duns={duns}; no unique state/DUNS corroborated SAM/SEC match"
                            ),
                            "audience": "internal_evidence_only",
                            "category": "epa-tri-parent-uncorroborated",
                            "reason": "EPA TRI standardized parent lacks unique state/DUNS corroborated SAM/SEC parent",
                            "locator": loc,
                            "disposition": "held",
                            "ruling": EPA_TRI_RULING_UNCORROBORATED,
                            "source_sha256": pin_sha,
                        }
                    )
                continue

            anchor_id = f"tri-fac:{tri_id}"
            fac_loc = f"spicy-regs:epa_tri_facilities@sha256:{pin_sha}#{_compact_json({'tri_facility_id': tri_id, 'year': year, 'corroboration': corroboration_mode})}"

            if tri_id not in entity_obs_by_tri:
                entity_obs_by_tri[tri_id] = {
                    "obs_key": f"epa-tri:{tri_id}",
                    "entity_kind": "organization",
                    "anchor_system": "epa_tri_org",
                    "anchor_identifier": anchor_id,
                    "canonical_name": fac_name,
                    "normalized_name": normalize_name(fac_name) or fac_name.lower(),
                    "role_or_kind": "epa_tri_facility",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": st,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin_sha,
                    "evidence_locator": fac_loc,
                }

            # Attach epa_tri_facility and epa_frs strictly as NON-PRIMARY secondary id_claims!
            for ssys, sid in (
                ("epa_tri_facility", tri_id),
                *([("epa_frs", frs_id)] if frs_id else []),
            ):
                ckey = (anchor_id, ssys, sid)
                if ckey not in id_claims_seen:
                    id_claims_seen.add(ckey)
                    id_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": "epa_tri_org",
                            "anchor_identifier": anchor_id,
                            "source_system": ssys,
                            "source_identifier": sid,
                            "is_primary": False,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                            "evidence_grade": "E1",
                            "method_version": EPA_TRI_METHOD_VERSION,
                            "source_sha256": pin_sha,
                            "evidence_locator": fac_loc,
                        }
                    )

            tsys, tid = matched_target
            rkey = (anchor_id, tsys, tid)
            if rkey not in rel_agg:
                rel_agg[rkey] = {
                    "min_year": year,
                    "max_year": year,
                    "count": 1,
                    "naics": str(naics_raw or "").strip() or None,
                    "corroboration": corroboration_mode,
                    "ghgp_meta": ghgp_meta_tag,
                    "locator": fac_loc,
                }
            else:
                rel_agg[rkey]["min_year"] = min(rel_agg[rkey]["min_year"], year)
                rel_agg[rkey]["max_year"] = max(rel_agg[rkey]["max_year"], year)
                rel_agg[rkey]["count"] += 1

        rel_claim_rows: list[dict[str, Any]] = []
        for (anchor_id, tsys, tid), agg in sorted(rel_agg.items()):
            valid_from = date(agg["min_year"], 1, 1)
            valid_through = date(agg["max_year"], 12, 31)
            detail = f"corroboration={agg['corroboration']}" + (
                f";{agg['ghgp_meta']}" if agg.get("ghgp_meta") else ""
            ) + (
                f";naics={agg['naics']}" if agg["naics"] else ""
            )
            rel_claim_rows.append(
                {
                    "relationship_type": "epa_tri_parent_of",
                    "subject_kind": "organization",
                    "subject_system": "epa_tri_org",
                    "subject_identifier": anchor_id,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": tsys,
                    "object_identifier": tid,
                    "object_mention_text": None,
                    "valid_from": valid_from,
                    "valid_through": valid_through,
                    "validity_basis": "filing_period",
                    "first_observed_on": valid_from,
                    "last_observed_on": valid_through,
                    "observation_count": agg["count"],
                    "role_detail": detail,
                    "asserted_by": "epa:tri-basic",
                    "method_version": EPA_TRI_METHOD_VERSION,
                    "evidence_locator": agg["locator"],
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": pin_sha,
                }
            )

        entity_obs_list = [entity_obs_by_tri[k] for k in sorted(entity_obs_by_tri)]
        entity_obs = table_from_rows(entity_obs_list, ENTITY_OBS_SCHEMA)
        id_claim = table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA)
        rel_claim = table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA)
        label_claim = LABEL_CLAIM_SCHEMA.empty_table()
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
