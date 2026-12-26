"""Wave 3C connector for IL 2026 / IA / LA / RI regional charters & pre-stripped CT corporate managers.

Implements the exact verified zero-copy Ring-1 / Ring-2 sidecar and phase-cache
contract from ``spicyentities.connectors.state_charters``:
- ``CACHE_KEY_EXCLUDED_CONFIG_FIELDS = ("ring2_export_dir",)``
- ``external_sidecar_targets()`` declaring the atomic external Ring-2 Parquet &
  manifest files for ``connector_engine`` phase-cache verification
- ``RING2_STATE_CHARTERS_REF_SCHEMA`` (ZERO ``org_id`` / ``person_id``, ZERO
  residential/officer PII, strict Ring-1 / Ring-2 disjointness)
- 100% Tier-2 ``ref_org`` identity (ZERO Tier-1 ledger bloat)
- Strict natural-person privacy wall (``guard:state-charter-no-private-individuals``):
  drops all individual members, officers, registered agents, and residential
  street addresses across IL COBOL files, IA CSVs, LA weekly filings, RI weekly
  TSVs, and pre-stripped CT corporate manager Parquets
- Corporate-only ``state_corporate_manager_of`` edges filtered by
  ``is_strictly_corporate_manager``, ``statutory_agent_stoplist``, and Tarjan SCC
  cycle quarantine (``tarjan_scc_cycle_map``).
"""

from __future__ import annotations

import csv
import io
import json
import os
import re
import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, ClassVar
from uuid import uuid4

import pyarrow.compute as pc
import pyarrow.parquet as pq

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
    iter_safe_tar_members,
    iter_safe_zip_members,
)
from spicyentities.relationships import mention_identifier
from spicyentities.connectors.ror_rels import tarjan_scc_cycle_map
from spicyentities.connectors.state_charters import (
    FLOAT_COERCED_CHARTER_RE,
    RING2_STATE_CHARTERS_REF_SCHEMA,
    RULING_AGENT_COLLISION,
    RULING_MANAGER_AMBIGUOUS,
    RULING_MANAGER_CYCLE,
    STATE_CHARTER_ID_RE,
    STATE_CHARTERS_ASSERTER,
    is_strictly_corporate_manager,
)
from spicyentities.guards import NON_MERGE_KEY_SYSTEMS
from spicyentities.names import normalize_name, registered_key
from spicyentities.statutory_agent_stoplist import (
    StoplistLookup,
    load_stoplist_parquet,
)

REGIONAL_CHARTERS_METHOD_VERSION = "regional-state-charters@1.0"
REGIONAL_CHARTERS_ACTOR = "connector:regional_state_charters"

RING2_REGIONAL_CHARTERS_REF_FILENAME = "regional-state-charters-ref.parquet"
RING2_REGIONAL_CHARTERS_MANIFEST_FILENAME = "regional-ring2-manifest.json"
RING2_REGIONAL_CHARTERS_STATS_FILENAME = "regional_state_charters_ring2_stats.json"
RING2_REGIONAL_CHARTERS_MANIFEST_SCHEMA_VERSION = "spicyentities.ring2_regional_state_charters_ref.v1"

# Verified against live GLEIF gleif_ra_entity identifiers in seed-v72:
#   US-IL = RA000608 (Illinois SOS), US-IA = RA000606 (Iowa SOS),
#   US-LA = RA000612 (Louisiana SOS), US-RI = RA000633 (Rhode Island DOS),
#   US-CT = RA000600 (Connecticut SOS).
REGIONAL_GLEIF_RA_CODES: Mapping[str, frozenset[str]] = {
    "US-IL": frozenset({"RA000608"}),
    "US-IA": frozenset({"RA000606"}),
    "US-LA": frozenset({"RA000612"}),
    "US-RI": frozenset({"RA000633"}),
    "US-CT": frozenset({"RA000600"}),
}

_BIDI_AND_WS_RE = re.compile(r"[\u200e\u200f\u202a-\u202e\u2066-\u2069\ufeff\s]+")
_IL_LLC_ACTIVE_STATUSES: frozenset[str] = frozenset({"00", "01", "02", "03", "04"})
_IL_CORP_ACTIVE_STATUSES: frozenset[str] = frozenset({"00", "01", "02"})
_IL_CORP_SEC_TRANS_STATUSES: frozenset[str] = frozenset({"04", "06", "07", "08", "09", "10", "12"})
_IL_CORP_SEC_MM_DD_YY_RE = re.compile(r"^\s*(\d{2})\s+(\d{2})\s+(\d{2})\s*$")
_LA_CHARTER_LINE_RE = re.compile(
    r"^\s*([0-9]{6,10}[A-Z]?)\s+([0-9]{2}/[0-9]{2}/[0-9]{4})\s+(.+?)(?:\s{2,}.*)?$"
)
_LA_MANAGER_LINE_RE = re.compile(
    r"^\s*(?:Member/Manager|Manager|Officer)\s*:\s*(.+?)(?:\s{2,}.*)?$",
    re.I,
)
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_ENCLAVE_OR_CORPFAM_RE = re.compile(
    r"(?i)(?:corpfam|corp[\s_-]*fam|local_validation|opendatafoundation|pslf|littlesis|icij|discern)"
)
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)
_PARQUET_STREAM_BATCH_ROWS = 10_000


def _ensure_csv_field_size_limit() -> None:
    """Safely raise Python's CSV field-size ceiling to 10 MiB before reading wide CSV fields."""
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        try:
            csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)
        except OverflowError:
            csv.field_size_limit(min(_CSV_FIELD_SIZE_LIMIT, (1 << 31) - 1))


def normalize_regional_charter_match(jurisdiction: str, raw_id: object) -> str:
    """Normalize a regional charter number solely for exact GLEIF state-SOS RA matching."""
    jur = clean_text(jurisdiction).upper()
    cleaned = _BIDI_AND_WS_RE.sub("", clean_text(raw_id)).upper()
    if not cleaned:
        return ""
    if jur == "US-LA":
        # Louisiana RA codes look like 00102630N vs 102630N; strip leading zeros on numeric prefix only.
        return re.sub(r"^0+(?=[0-9])", "", cleaned)
    if cleaned.isdigit():
        return cleaned.lstrip("0") or "0"
    return cleaned


def _validate_local_dir(raw_dir: object, *, label: str = "ring2_export_dir") -> Path:
    """Validate a local output directory fail-closed (no remote URI, no symlinks or symlink ancestors)."""
    return assert_safe_local_path(raw_dir, label=label, require_dir=True)  # type: ignore[arg-type]


def _assert_safe_local_input_pin(pin_key: str, pin: ConnectorInputPin) -> Path:
    p = assert_safe_local_path(pin.path, label=f"regional_state_charters[{pin_key}]")
    for probe in (pin_key, pin.system, pin.scope, str(p), str(p.resolve())):
        if _ENCLAVE_OR_CORPFAM_RE.search(probe):
            raise ValueError(
                f"RegionalStateChartersConnector refused enclave/CorpFam input {pin_key!r}: {probe!r}"
            )
    verify_input_pin(pin)
    return p


def _fsync_file(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _clean_legal_name(value: object) -> str:
    txt = clean_text(value)
    # Strip spurious triple-quote wrappers observed in IA SOS CSV (e.g. '""" THE WOOD DOCTOR, L. C. """')
    while len(txt) >= 2 and txt[0] == '"' and txt[-1] == '"':
        txt = txt[1:-1].strip()
    return txt


def _parse_cobol_date(raw: str) -> date | None:
    s = raw.strip()
    if not s or len(s) != 8 or not s.isdigit() or s == "00000000" or s.startswith("9999"):
        return None
    return parse_iso_date(s, allow_compact_yyyymmdd=True, min_year=1800, max_year=2100)


def _parse_il_corp_sec_trans_date(raw: str, *, inc_dt: date | None, as_of: date) -> date | None:
    """Parse ``MM DD YY`` transaction date from positions 25-32 of ``CORP-SEC-NAME-ADDR`` on dissolved/revoked corps."""
    m = _IL_CORP_SEC_MM_DD_YY_RE.match(raw)
    if not m:
        return None
    mm, dd, yy = int(m.group(1)), int(m.group(2)), int(m.group(3))
    # Prefer 2000+yy when <= as_of.year, otherwise 1900+yy (never earlier than inc_dt if known).
    cand_2000 = 2000 + yy
    year = cand_2000 if cand_2000 <= as_of.year else 1900 + yy
    if inc_dt is not None and year < inc_dt.year and cand_2000 >= inc_dt.year:
        year = cand_2000
    try:
        return date(year, mm, dd)
    except ValueError:
        return None


def _iter_zip_or_text_lines(path: Path) -> Iterator[str]:
    if path.name.lower().endswith(".zip"):
        for _member, text_fh in iter_safe_zip_members(
            path,
            allowed_suffixes=(".txt", ".csv"),
            encoding="latin-1",
        ):
            for ln in text_fh:
                yield ln.rstrip("\r\n")
        return
    with path.open("rt", encoding="latin-1", errors="replace") as fh:
        for ln in fh:
            yield ln.rstrip("\r\n")


def _parse_il_cobol_charters(
    *,
    llc_master_pin: ConnectorInputPin | None,
    llc_names_pin: ConnectorInputPin | None,
    llc_managers_pin: ConnectorInputPin | None,
    corp_master_pin: ConnectorInputPin | None,
    corp_names_pin: ConnectorInputPin | None,
    max_rows: int | None,
    as_of: date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse IL SOS 2026 COBOL fixed-width LLC & Corp files per official proc_llc_data/proc_corp_data specs.

    - ``LL-MASTER``: ``001-008`` file number, ``015-016`` status code, ``017-024``
      ``LL-STATUS-DATE`` (actual status/dissolution date on dissolved LLCs),
      ``025-032`` ``LL-ORGANIZED-DATE``; ``033-040`` is planned 50-year duration
      expiration and is NOT treated as actual dissolution date.
    - ``CORP-MASTER``: ``001-008`` file number, ``009-016`` ``CORP-INCORP-DATE``,
      ``030-031`` ``CORP-STATUS``, ``033-040`` ``CORP-TRANS-DATE`` (falling back on
      revoked/dissolved statuses ``04,06,07,08,09,10,12`` strictly to the numeric
      ``MM DD YY`` date in positions 25-32 of ``CORP-SEC-NAME-ADDR`` per
      ``proc_corp_data.pdf``).
    - Strictly strips President/Secretary residential addresses, LLC office street
      addresses, and manager street/city/zip fields.
    """
    charters: list[dict[str, Any]] = []
    managers: list[dict[str, Any]] = []

    # --- IL LLCs ---
    if llc_names_pin is not None or llc_master_pin is not None:
        llc_names: dict[str, str] = {}
        if llc_names_pin is not None:
            for ln in _iter_zip_or_text_lines(Path(llc_names_pin.path)):
                if not ln or ln.startswith(("RUN DATE", "END OF FILE")) or len(ln) < 9:
                    continue
                fnum = ln[0:8].strip()
                nm = _clean_legal_name(ln[8:128])
                if fnum.isdigit() and nm:
                    llc_names.setdefault(fnum, nm)
                    if max_rows is not None and len(llc_names) >= max_rows:
                        break
        if llc_master_pin is not None:
            count = 0
            for ln in _iter_zip_or_text_lines(Path(llc_master_pin.path)):
                if not ln or ln.startswith(("RUN DATE", "END OF FILE")) or len(ln) < 40:
                    continue
                fnum = ln[0:8].strip()
                if not fnum.isdigit():
                    continue
                status_cd = ln[14:16].strip()
                # Per proc_llc_data.pdf: 017-024 (ln[16:24]) is LL-STATUS-DATE (actual dissolution date),
                # 025-032 (ln[24:32]) is LL-ORGANIZED-DATE, while 033-040 is planned 50-year duration!
                status_dt = _parse_cobol_date(ln[16:24])
                org_dt = _parse_cobol_date(ln[24:32])
                legal_name = llc_names.get(fnum, "")
                if not legal_name:
                    continue
                cid = f"US-IL|{fnum}"
                status_norm = "active" if status_cd in _IL_LLC_ACTIVE_STATUSES else "dissolved"
                charters.append(
                    {
                        "state_charter_id": cid,
                        "jurisdiction": "US-IL",
                        "charter_number_raw": fnum,
                        "charter_number_match": normalize_regional_charter_match("US-IL", fnum),
                        "legal_name": legal_name,
                        "norm_name": normalize_name(legal_name) or legal_name.lower(),
                        "status_norm": status_norm,
                        "status_raw": f"IL-LLC-{status_cd}",
                        "formation_date": org_dt,
                        "dissolution_date": None if status_norm == "active" else status_dt,
                        "release_date": None,
                        "source_sha256": llc_master_pin.sha256,
                    }
                )
                count += 1
                if max_rows is not None and count >= max_rows:
                    break

        if llc_managers_pin is not None:
            mcount = 0
            for ln in _iter_zip_or_text_lines(Path(llc_managers_pin.path)):
                if not ln or ln.startswith(("RUN DATE", "END OF FILE")) or len(ln) < 68:
                    continue
                fnum = ln[0:8].strip()
                mgr_name = _clean_legal_name(ln[8:68])
                # Skip street/city/state/zip at cols 68..154 (100% PII stripped!)
                file_dt = _parse_cobol_date(ln[154:162]) if len(ln) >= 162 else None
                type_cd = ln[162:163].strip() if len(ln) >= 163 else "1"
                if not fnum.isdigit() or not mgr_name:
                    continue
                if not is_strictly_corporate_manager(mgr_name):
                    continue
                role_label = {"1": "MANAGER", "2": "MEMBER", "3": "MANAGER_MEMBER"}.get(type_cd, "MANAGER")
                managers.append(
                    {
                        "charter_id": f"US-IL|{fnum}",
                        "jurisdiction": "US-IL",
                        "manager_name_raw": mgr_name,
                        "manager_role_raw": role_label,
                        "manager_charter_id_optional": None,
                        "observed_date": file_dt,
                        "source_sha256": llc_managers_pin.sha256,
                    }
                )
                mcount += 1
                if max_rows is not None and mcount >= max_rows:
                    break

    # --- IL Corporations ---
    if corp_names_pin is not None or corp_master_pin is not None:
        corp_names: dict[str, str] = {}
        if corp_names_pin is not None:
            for ln in _iter_zip_or_text_lines(Path(corp_names_pin.path)):
                if not ln or ln.startswith(("RUN DATE", "END OF FILE")) or len(ln) < 9:
                    continue
                fnum = ln[0:8].strip()
                nm = _clean_legal_name(ln[8:197])
                if fnum.isdigit() and nm:
                    corp_names.setdefault(fnum, nm)
                    if max_rows is not None and len(corp_names) >= max_rows:
                        break
        if corp_master_pin is not None:
            count = 0
            for ln in _iter_zip_or_text_lines(Path(corp_master_pin.path)):
                if not ln or ln.startswith(("RUN DATE", "END OF FILE")) or len(ln) < 40:
                    continue
                fnum = ln[0:8].strip()
                if not fnum.isdigit():
                    continue
                inc_dt = _parse_cobol_date(ln[8:16])
                status_cd = ln[29:31].strip()
                trans_dt = _parse_cobol_date(ln[32:40])
                # Skip President & Secretary residential names/addresses at cols 40..160 (100% PII stripped!).
                # For dissolved/revoked statuses (04,06,07,08,09,10,12) where CORP-TRANS-DATE is 00000000,
                # parse strictly the numeric MM DD YY date at positions 25-32 of CORP-SEC-NAME-ADDR (ln[124:132]).
                if trans_dt is None and status_cd in _IL_CORP_SEC_TRANS_STATUSES and len(ln) >= 132:
                    trans_dt = _parse_il_corp_sec_trans_date(ln[124:132], inc_dt=inc_dt, as_of=as_of)
                legal_name = corp_names.get(fnum, "")
                if not legal_name:
                    continue
                cid = f"US-IL|{fnum}"
                status_norm = "active" if status_cd in _IL_CORP_ACTIVE_STATUSES else "dissolved"
                charters.append(
                    {
                        "state_charter_id": cid,
                        "jurisdiction": "US-IL",
                        "charter_number_raw": fnum,
                        "charter_number_match": normalize_regional_charter_match("US-IL", fnum),
                        "legal_name": legal_name,
                        "norm_name": normalize_name(legal_name) or legal_name.lower(),
                        "status_norm": status_norm,
                        "status_raw": f"IL-CORP-{status_cd}",
                        "formation_date": inc_dt,
                        "dissolution_date": None if status_norm == "active" else trans_dt,
                        "release_date": None,
                        "source_sha256": corp_master_pin.sha256,
                    }
                )
                count += 1
                if max_rows is not None and count >= max_rows:
                    break

    return charters, managers


def _parse_ia_charters(pin: ConnectorInputPin, *, max_rows: int | None) -> list[dict[str, Any]]:
    """Parse Iowa active business entities CSV/ZIP, stripping registered agent & street addresses."""
    p = Path(pin.path)
    out: list[dict[str, Any]] = []

    def _consume_csv(fh: io.TextIOBase) -> None:
        _ensure_csv_field_size_limit()
        reader = csv.DictReader(fh)
        for row in reader:
            ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
            cnum = clean_text(ci.get("corp_number") or ci.get("charter_number_raw"))
            lname = _clean_legal_name(ci.get("legal_name"))
            if not cnum or not lname:
                continue
            cid = f"US-IA|{cnum}"
            if not STATE_CHARTER_ID_RE.fullmatch(cid) or FLOAT_COERCED_CHARTER_RE.fullmatch(cid):
                continue
            fdt = parse_iso_date(ci.get("effective_date"), min_year=1800, max_year=2100) or parse_date(
                ci.get("effective_date"),
                min_date=date(1800, 1, 1),
                max_date=date(2100, 12, 31),
            )
            out.append(
                {
                    "state_charter_id": cid,
                    "jurisdiction": "US-IA",
                    "charter_number_raw": cnum,
                    "charter_number_match": normalize_regional_charter_match("US-IA", cnum),
                    "legal_name": lname,
                    "norm_name": normalize_name(lname) or lname.lower(),
                    "status_norm": "active",
                    "status_raw": clean_text(ci.get("corporation_type")) or "ACTIVE",
                    "formation_date": fdt,
                    "dissolution_date": None,
                    "release_date": None,
                    "source_sha256": pin.sha256,
                }
            )
            if max_rows is not None and len(out) >= max_rows:
                return

    if p.name.lower().endswith(".zip"):
        for _member, text_fh in iter_safe_zip_members(
            p,
            allowed_suffixes=(".csv",),
            encoding="utf-8-sig",
        ):
            _consume_csv(text_fh)
            if max_rows is not None and len(out) >= max_rows:
                break
    else:
        with p.open("rt", encoding="utf-8-sig", errors="replace", newline="") as fh:
            _consume_csv(fh)
    return out


def _parse_la_charters(
    pin: ConnectorInputPin, *, max_rows: int | None
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse Louisiana weekly NewCorp text/tar.gz filings, stripping all addresses and natural-person agents."""
    p = Path(pin.path)
    charters: list[dict[str, Any]] = []
    managers: list[dict[str, Any]] = []

    def _consume_text(text_fh: io.TextIOBase) -> None:
        current_cid: str | None = None
        current_date: date | None = None
        for raw_line in text_fh:
            line = raw_line.rstrip("\r\n")
            if not line.strip():
                current_cid = None
                continue
            m = _LA_CHARTER_LINE_RE.match(line)
            if m:
                cnum = m.group(1).strip().upper()
                fdt = parse_date(
                    m.group(2).strip(),
                    formats=("%m/%d/%Y",),
                    min_date=date(1800, 1, 1),
                    max_date=date(2100, 12, 31),
                )
                lname = _clean_legal_name(m.group(3))
                cid = f"US-LA|{cnum}"
                if lname and STATE_CHARTER_ID_RE.fullmatch(cid) and not FLOAT_COERCED_CHARTER_RE.fullmatch(cid):
                    current_cid = cid
                    current_date = fdt
                    charters.append(
                        {
                            "state_charter_id": cid,
                            "jurisdiction": "US-LA",
                            "charter_number_raw": cnum,
                            "charter_number_match": normalize_regional_charter_match("US-LA", cnum),
                            "legal_name": lname,
                            "norm_name": normalize_name(lname) or lname.lower(),
                            "status_norm": "active",
                            "status_raw": "ACTIVE",
                            "formation_date": fdt,
                            "dissolution_date": None,
                            "release_date": None,
                            "source_sha256": pin.sha256,
                        }
                    )
                    if max_rows is not None and len(charters) >= max_rows:
                        return
                continue
            if current_cid is not None:
                mm = _LA_MANAGER_LINE_RE.match(line)
                if mm:
                    mgr_name = _clean_legal_name(mm.group(1))
                    if mgr_name and is_strictly_corporate_manager(mgr_name):
                        managers.append(
                            {
                                "charter_id": current_cid,
                                "jurisdiction": "US-LA",
                                "manager_name_raw": mgr_name,
                                "manager_role_raw": "MANAGER",
                                "manager_charter_id_optional": None,
                                "observed_date": current_date,
                                "source_sha256": pin.sha256,
                            }
                        )

    if p.name.lower().endswith((".tar.gz", ".tgz")):
        for _member, text_fh in iter_safe_tar_members(
            p,
            allowed_suffixes=(".txt",),
            encoding="utf-8",
        ):
            _consume_text(text_fh)
            if max_rows is not None and len(charters) >= max_rows:
                break
    else:
        with p.open("rt", encoding="utf-8", errors="replace") as fh:
            _consume_text(fh)
    return charters, managers


def _parse_ri_charters(pin: ConnectorInputPin, *, max_rows: int | None) -> list[dict[str, Any]]:
    """Parse Rhode Island weekly tab-delimited corp exports, deduplicating corp_id and stripping agent PII."""
    p = Path(pin.path)
    out: list[dict[str, Any]] = []

    def _consume_tsv(text_fh: io.TextIOBase) -> None:
        _ensure_csv_field_size_limit()
        reader = csv.DictReader(text_fh, delimiter="\t")
        for row in reader:
            ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
            cnum = clean_text(ci.get("corp_id") or ci.get("charter_number_raw"))
            lname = _clean_legal_name(ci.get("corp_name") or ci.get("legal_name"))
            if not cnum or not lname:
                continue
            cid = f"US-RI|{cnum}"
            if not STATE_CHARTER_ID_RE.fullmatch(cid) or FLOAT_COERCED_CHARTER_RE.fullmatch(cid):
                continue
            fdt = parse_iso_date(ci.get("incorp_dt") or ci.get("effect_dt"), min_year=1800, max_year=2100) or parse_date(
                ci.get("incorp_dt") or ci.get("effect_dt"),
                min_date=date(1800, 1, 1),
                max_date=date(2100, 12, 31),
            )
            out.append(
                {
                    "state_charter_id": cid,
                    "jurisdiction": "US-RI",
                    "charter_number_raw": cnum,
                    "charter_number_match": normalize_regional_charter_match("US-RI", cnum),
                    "legal_name": lname,
                    "norm_name": normalize_name(lname) or lname.lower(),
                    "status_norm": "active",
                    "status_raw": clean_text(ci.get("charter")) or "ACTIVE",
                    "formation_date": fdt,
                    "dissolution_date": None,
                    "release_date": None,
                    "source_sha256": pin.sha256,
                }
            )
            if max_rows is not None and len(out) >= max_rows:
                return

    if p.name.lower().endswith((".tar.gz", ".tgz")):
        for _member, text_fh in iter_safe_tar_members(
            p,
            allowed_suffixes=(".txt", ".tsv"),
            encoding="utf-8-sig",
        ):
            _consume_tsv(text_fh)
            if max_rows is not None and len(out) >= max_rows:
                break
    else:
        with p.open("rt", encoding="utf-8-sig", errors="replace", newline="") as fh:
            _consume_tsv(fh)
    return out


def _load_staged_parquet_charters(
    pin: ConnectorInputPin, *, max_rows: int | None
) -> list[dict[str, Any]]:
    con = open_bounded_duckdb(preserve_insertion_order=True)
    try:
        register_parquet_view(con, "reg_ch", Path(pin.path), reject_symlinks=True, require_file=True)
        desc = con.execute("DESCRIBE reg_ch").fetchall()
        cols = {str(r[0]).lower(): str(r[0]) for r in desc}
        col_types = {str(r[0]).lower(): str(r[1]).upper() for r in desc}
        for req in ("state_charter_id", "jurisdiction", "charter_number_raw", "legal_name"):
            if req not in cols:
                raise ValueError(f"regional_charters Parquet missing required column {req!r}")
        if col_types.get("charter_number_raw") != "VARCHAR":
            raise ValueError(
                f"regional_charters.charter_number_raw MUST be VARCHAR, got {col_types.get('charter_number_raw')}"
            )
        sql = "SELECT * FROM reg_ch" + (f" LIMIT {int(max_rows)}" if max_rows is not None else "")
        out: list[dict[str, Any]] = []
        reader = con.execute(sql).to_arrow_reader(batch_size=_PARQUET_STREAM_BATCH_ROWS)
        try:
            for batch in reader:
                for raw_rec in batch.to_pylist():
                    rec = {k.lower(): v for k, v in raw_rec.items()}
                    cid = clean_text(rec.get("state_charter_id"))
                    jur = clean_text(rec.get("jurisdiction")).upper()
                    cnum = clean_text(rec.get("charter_number_raw"))
                    lname = _clean_legal_name(rec.get("legal_name"))
                    if not cid or not jur or not cnum or not lname:
                        continue
                    if not STATE_CHARTER_ID_RE.fullmatch(cid) or FLOAT_COERCED_CHARTER_RE.fullmatch(cid):
                        raise ValueError(f"Invalid state_charter_id in regional_charters: {cid!r}")
                    st_norm = clean_text(rec.get("status_norm") or "active").lower() or "active"
                    out.append(
                        {
                            "state_charter_id": cid,
                            "jurisdiction": jur,
                            "charter_number_raw": cnum,
                            "charter_number_match": normalize_regional_charter_match(jur, cnum),
                            "legal_name": lname,
                            "norm_name": normalize_name(lname) or lname.lower(),
                            "status_norm": st_norm,
                            "status_raw": clean_text(rec.get("status_raw")) or None,
                            "formation_date": parse_iso_date(rec.get("formation_date"), min_year=1700, max_year=2100),
                            "dissolution_date": parse_iso_date(rec.get("dissolution_date"), min_year=1700, max_year=2100),
                            "release_date": parse_iso_date(rec.get("release_date"), min_year=1700, max_year=2100),
                            "source_sha256": pin.sha256,
                        }
                    )
        finally:
            reader.close()
        return out
    finally:
        con.close()


def _load_prestripped_ct_managers(
    pin: ConnectorInputPin, *, max_rows: int | None
) -> list[dict[str, Any]]:
    """Load pre-stripped CT corporate managers Parquet (re-validating corporate-only invariant fail-closed)."""
    con = open_bounded_duckdb(preserve_insertion_order=True)
    try:
        register_parquet_view(con, "ct_mgr", Path(pin.path), reject_symlinks=True, require_file=True)
        sql = "SELECT * FROM ct_mgr" + (f" LIMIT {int(max_rows)}" if max_rows is not None else "")
        out: list[dict[str, Any]] = []
        reader = con.execute(sql).to_arrow_reader(batch_size=_PARQUET_STREAM_BATCH_ROWS)
        try:
            for batch in reader:
                for raw_rec in batch.to_pylist():
                    rec = {k.lower(): v for k, v in raw_rec.items()}
                    cid = clean_text(rec.get("charter_id") or rec.get("state_charter_id"))
                    mname = _clean_legal_name(rec.get("manager_name_raw") or rec.get("manager_name"))
                    mrole = clean_text(rec.get("manager_role_raw") or "PRINCIPAL") or "PRINCIPAL"
                    mcid = clean_text(rec.get("manager_charter_id_optional")) or None
                    if not cid or not mname or not STATE_CHARTER_ID_RE.fullmatch(cid):
                        continue
                    # Always re-verify corporate-only privacy wall even on pre-stripped Parquets!
                    if not is_strictly_corporate_manager(mname):
                        continue
                    jur = cid.split("|", 1)[0]
                    out.append(
                        {
                            "charter_id": cid,
                            "jurisdiction": jur,
                            "manager_name_raw": mname,
                            "manager_role_raw": mrole,
                            "manager_charter_id_optional": mcid if (mcid and STATE_CHARTER_ID_RE.fullmatch(mcid)) else None,
                            "observed_date": None,
                            "source_sha256": pin.sha256,
                        }
                    )
        finally:
            reader.close()
        return out
    finally:
        con.close()


def _probe_base_ring1_state(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
) -> tuple[set[str], set[str], set[str], set[str], dict[tuple[str, str], list[dict[str, Any]]]]:
    """Probe base tables for existing state charters, edges, judgements, redirects, and GLEIF RA matches."""
    existing_cids: set[str] = set()
    base_edge_cids: set[str] = set()
    base_judged_cids: set[str] = set()
    orgs_with_charter: set[str] = set()
    gleif_matches: dict[tuple[str, str], list[dict[str, Any]]] = {}

    ids_path = base_tables.get("linked/entity-identifiers")
    orgs_path = base_tables.get("linked/organizations")
    rels_path = base_tables.get("linked/entity-relationships")
    jdgs_path = base_tables.get("linked/entity-judgements")
    redir_path = base_tables.get("linked/entity-redirects")

    non_merge_sql = ", ".join(f"'{s}'" for s in sorted(NON_MERGE_KEY_SYSTEMS))

    con = open_bounded_duckdb()
    try:
        has_redir = bool(redir_path and Path(redir_path).is_file())
        if has_redir:
            assert redir_path is not None
            register_parquet_view(con, "b_redir", Path(redir_path), reject_symlinks=True, require_file=True)
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            res_org = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            res_org = "i.org_id"

        if ids_path and Path(ids_path).is_file():
            register_parquet_view(con, "b_ids", Path(ids_path), reject_symlinks=True, require_file=True)
            cur = con.execute(
                "SELECT DISTINCT source_identifier FROM b_ids "
                "WHERE entity_kind = 'organization' AND source_system = 'state_charter' "
                "AND source_identifier IS NOT NULL"
            )
            while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                for (cid,) in batch:
                    if cid:
                        existing_cids.add(str(cid))
            cur = con.execute(
                f"SELECT DISTINCT {res_org} FROM b_ids AS i {redir_join} "
                "WHERE i.entity_kind = 'organization' AND i.source_system = 'state_charter' "
                "AND i.org_id IS NOT NULL"
            )
            while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                for (oid,) in batch:
                    if oid:
                        orgs_with_charter.add(str(oid))

            if orgs_path and Path(orgs_path).is_file():
                register_parquet_view(con, "b_orgs", Path(orgs_path), reject_symlinks=True, require_file=True)
                prim_by_org: dict[str, tuple[str, str]] = {}
                cur = con.execute(
                    f"""
                    SELECT {res_org} AS resolved_org_id, i.source_system, i.source_identifier
                    FROM b_ids AS i
                    {redir_join}
                    JOIN b_orgs AS o ON o.org_id = {res_org}
                    WHERE i.entity_kind = 'organization'
                      AND i.is_primary = TRUE
                      AND i.org_id IS NOT NULL
                      AND i.source_system NOT IN ({non_merge_sql})
                      AND o.status = 'active'
                      AND o.audience = 'publishable'
                    ORDER BY resolved_org_id, i.source_system, i.source_identifier
                    """
                )
                while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                    for oid, ssys, sid in batch:
                        prim_by_org.setdefault(str(oid), (str(ssys), str(sid)))

                cur = con.execute(
                    f"""
                    SELECT {res_org} AS resolved_org_id, o.canonical_name, i.source_identifier
                    FROM b_ids AS i
                    {redir_join}
                    JOIN b_orgs AS o ON o.org_id = {res_org}
                    WHERE i.entity_kind = 'organization'
                      AND i.source_system = 'gleif_ra_entity'
                      AND i.audience = 'publishable'
                      AND o.status = 'active'
                      AND o.audience = 'publishable'
                      AND (i.valid_from IS NULL OR i.valid_from <= ?)
                      AND (i.valid_through IS NULL OR i.valid_through >= ?)
                    ORDER BY resolved_org_id, i.source_identifier
                    """,
                    [as_of, as_of],
                )
                while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                    for oid, cname, ra_ent in batch:
                        parts = str(ra_ent or "").split("|")
                        if len(parts) != 3:
                            continue
                        ra_code, jur, native_id = parts[0].strip().upper(), parts[1].strip().upper(), parts[2]
                        allowed = REGIONAL_GLEIF_RA_CODES.get(jur)
                        if not allowed or ra_code not in allowed:
                            continue
                        norm_num = normalize_regional_charter_match(jur, native_id)
                        prim = prim_by_org.get(str(oid))
                        if not norm_num or prim is None:
                            continue
                        nc = normalize_name(str(cname or ""))
                        gleif_matches.setdefault((jur, norm_num), []).append(
                            {
                                "org_id": str(oid),
                                "primary_system": prim[0],
                                "primary_identifier": prim[1],
                                "canonical_name": str(cname or ""),
                                "norm_name": nc,
                                "reg_key": registered_key(nc) if nc else "",
                                "gleif_ra_entity": str(ra_ent),
                                "ra_code": ra_code,
                            }
                        )

        if rels_path and Path(rels_path).is_file():
            register_parquet_view(con, "b_rels", Path(rels_path), reject_symlinks=True, require_file=True)
            cur = con.execute(
                """
                SELECT subject_identifier FROM b_rels WHERE subject_system = 'state_charter'
                UNION
                SELECT object_identifier FROM b_rels WHERE object_system = 'state_charter'
                """
            )
            while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                for (cid,) in batch:
                    if cid:
                        base_edge_cids.add(str(cid))

        if jdgs_path and Path(jdgs_path).is_file():
            register_parquet_view(con, "b_jdgs", Path(jdgs_path), reject_symlinks=True, require_file=True)
            cur = con.execute(
                """
                SELECT left_source_identifier FROM b_jdgs
                WHERE retracted_at IS NULL AND judgement = 'positive' AND left_source_system = 'state_charter'
                UNION
                SELECT right_source_identifier FROM b_jdgs
                WHERE retracted_at IS NULL AND judgement = 'positive' AND right_source_system = 'state_charter'
                """
            )
            while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                for (cid,) in batch:
                    if cid:
                        base_judged_cids.add(str(cid))
    finally:
        con.close()

    return existing_cids, base_edge_cids, base_judged_cids, orgs_with_charter, gleif_matches


def _write_ring2_regional_export(
    ring2_rows: list[dict[str, Any]],
    *,
    export_dir: Path,
    as_of: date,
    used_pins: list[ConnectorInputPin],
    total_dedup: int,
    ring1_preserved_total: int,
    ring1_entity_obs_emitted: int,
    ring1_corroborated_gleif: int,
) -> dict[str, Any]:
    """Atomically write unlinked regional charters to Ring-2 Parquet (ZERO org_id / ZERO PII)."""
    validated_dir = _validate_local_dir(export_dir, label="ring2_export_dir")
    validated_dir.mkdir(parents=True, exist_ok=True)
    if validated_dir.is_symlink():
        raise ValueError(f"Refusing symlink for ring2_export_dir: {validated_dir}")

    nonce = f"{os.getpid()}.{uuid4().hex[:12]}"
    out_pq = validated_dir / RING2_REGIONAL_CHARTERS_REF_FILENAME
    tmp_pq = validated_dir / f".{RING2_REGIONAL_CHARTERS_REF_FILENAME}.{nonce}.tmp"
    out_mf = validated_dir / RING2_REGIONAL_CHARTERS_MANIFEST_FILENAME
    tmp_mf = validated_dir / f".{RING2_REGIONAL_CHARTERS_MANIFEST_FILENAME}.{nonce}.tmp"
    for candidate in (out_pq, tmp_pq, out_mf, tmp_mf):
        if candidate.is_symlink():
            raise ValueError(f"Refusing symlink inside ring2_export_dir: {candidate}")

    # Guarantee Ring-2 schema has zero org_id / person_id and strictly matches RING2_STATE_CHARTERS_REF_SCHEMA.
    assert "org_id" not in RING2_STATE_CHARTERS_REF_SCHEMA.names
    assert "person_id" not in RING2_STATE_CHARTERS_REF_SCHEMA.names

    formatted_rows: list[dict[str, Any]] = []
    jur_counts: dict[str, int] = {}
    for r in sorted(ring2_rows, key=lambda x: x["state_charter_id"]):
        jur = str(r["jurisdiction"])
        jur_counts[jur] = jur_counts.get(jur, 0) + 1
        st2 = jur[3:] if jur.startswith("US-") and len(jur) == 5 else None
        loc = (
            f"spicy-regs:state_business_charters@sha256:{r['source_sha256']}#"
            f"{compact_json({'jurisdiction': jur, 'state_charter_id': r['state_charter_id'], 'status_norm': r['status_norm']})}"
        )
        formatted_rows.append(
            {
                "state_charter_id": r["state_charter_id"],
                "jurisdiction": jur,
                "charter_number_raw": r["charter_number_raw"],
                "charter_number_match": r["charter_number_match"],
                "legal_name": r["legal_name"],
                "normalized_name": r["norm_name"],
                "status_norm": r["status_norm"],
                "status_raw": r["status_raw"],
                "state": st2,
                "country": "US",
                "formation_date": r["formation_date"],
                "dissolution_date": r["dissolution_date"],
                "release_date": r["release_date"],
                "source_locator": loc,
                "source_sha256": r["source_sha256"],
            }
        )

    tbl = table_from_rows(formatted_rows, RING2_STATE_CHARTERS_REF_SCHEMA)
    try:
        pq.write_table(tbl, tmp_pq, compression="zstd")
        _fsync_file(tmp_pq)
        pq_sha, pq_bytes = stream_file_sha256_and_size(tmp_pq)
        manifest: dict[str, Any] = {
            "schema_version": RING2_REGIONAL_CHARTERS_MANIFEST_SCHEMA_VERSION,
            "connector": "regional_state_charters",
            "method_version": REGIONAL_CHARTERS_METHOD_VERSION,
            "as_of": as_of.isoformat(),
            "linked_only_ring1": True,
            "ring2_export_skipped": False,
            "parquet_file": RING2_REGIONAL_CHARTERS_REF_FILENAME,
            "parquet_sha256": pq_sha,
            "parquet_bytes": pq_bytes,
            "total_dedup_charters": total_dedup,
            "ring1_preserved_total": ring1_preserved_total,
            "ring1_corroborated_gleif": ring1_corroborated_gleif,
            "ring1_entity_obs_emitted": ring1_entity_obs_emitted,
            "ring2_unlinked_exported": len(formatted_rows),
            "jurisdiction_counts": dict(sorted(jur_counts.items())),
            "source_pins": [
                {
                    "system": p.system,
                    "scope": p.scope,
                    "sha256": p.sha256,
                    "observed_at": p.observed_at,
                }
                for p in used_pins
            ],
        }
        mf_bytes = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")
        with tmp_mf.open("wb") as fh:
            fh.write(mf_bytes)
            fh.flush()
            os.fsync(fh.fileno())
        for candidate in (out_pq, out_mf):
            if candidate.is_symlink():
                raise ValueError(f"Refusing symlink inside ring2_export_dir: {candidate}")
        os.replace(tmp_pq, out_pq)
        os.replace(tmp_mf, out_mf)
    except BaseException:
        tmp_pq.unlink(missing_ok=True)
        tmp_mf.unlink(missing_ok=True)
        raise
    return manifest


def _assert_regional_privacy_and_tier2(output: ConnectorOutput) -> None:
    obs = output.entity_obs
    if obs.num_rows > 0:
        ek = obs["entity_kind"]
        if ek.null_count > 0 or pc.any(pc.fill_null(pc.not_equal(ek, "organization"), True)).as_py():
            raise ValueError("guard:state-charter-no-private-individuals violated in entity_obs")
        mt = obs["mint_tier"]
        if mt.null_count > 0 or pc.any(pc.fill_null(pc.not_equal(mt, "tier2_ref"), True)).as_py():
            raise ValueError("RegionalStateChartersConnector MUST emit 100% tier2_ref entity_obs")
    rel = output.rel_claim
    if rel.num_rows > 0:
        for col in ("subject_kind", "object_kind"):
            arr = rel[col]
            if arr.null_count > 0 or pc.any(pc.fill_null(pc.not_equal(arr, "organization"), True)).as_py():
                raise ValueError(f"guard:state-charter-no-private-individuals violated in rel_claim.{col}")


@dataclass(frozen=True, slots=True)
class RegionalStateChartersConnector:
    """Declarative Wave 3C connector for IL 2026, IA, LA, RI charters and pre-stripped CT managers."""

    name: str = "regional_state_charters"
    version: str = "3c.1.0"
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
                "Reads IL 2026 COBOL, IA active CSV/ZIP, LA weekly NewCorp, RI weekly TSV, and "
                "pre-stripped CT corporate manager Parquets; strips 100% of natural-person members/"
                "officers/agents and residential street addresses; routes unlinked charters to "
                "zero-PII/zero-org_id Ring-2 Parquet via external_sidecar_targets()."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-cx9r",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3c/regional-state-charters.md",
            original_path="lane_g7_wave3_deep/data/public_release/il_sos_2026_wayback/llcallmst_20260712.zip",
            original_sha256="28ac3dc3384e81bc884332c1fe2b286aced239cda45d9ad5e31e5cd52d7fb37c",
            locator_or_page="il_sos_2026/llcallmst,llcallmgr,cdxallmst + ia_554 + la_newcorp + ri_weekly",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3c/images/03_regional_state_charters_raw.png",
            sample_limits=(
                "Bounded raw visual review of IL 2026 COBOL fixed-width layouts (verified against "
                "proc_llc_data.pdf & proc_corp_data.pdf), IA CSV triple-quote names, LA weekly text "
                "blocks, RI duplicate TSV rows, and stream_d4a pre-stripped CT corporate managers."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#regional-state-charters"
    identifier_systems: tuple[str, ...] = ("state_charter", "gleif_ra_entity")
    relationship_types: tuple[str, ...] = ("state_corporate_manager_of",)
    asserters: tuple[str, ...] = (STATE_CHARTERS_ASSERTER,)

    CACHE_KEY_EXCLUDED_CONFIG_FIELDS: ClassVar[tuple[str, ...]] = ("ring2_export_dir",)

    linked_only_ring1: bool = False
    ring2_export_dir: Path | None = None
    max_rows_per_pin: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.linked_only_ring1, bool):
            raise ValueError(f"linked_only_ring1 must be a bool, got {self.linked_only_ring1!r}")
        if self.ring2_export_dir is not None and not self.linked_only_ring1:
            raise ValueError("ring2_export_dir requires linked_only_ring1=True")
        if self.ring2_export_dir is not None:
            validated = _validate_local_dir(self.ring2_export_dir, label="ring2_export_dir")
            object.__setattr__(self, "ring2_export_dir", validated)

    def external_sidecar_targets(self) -> tuple[Path, ...]:
        """Declare verified external Ring-2 sidecar files for ``connector_engine`` phase-cache checks."""
        if not self.linked_only_ring1 or self.ring2_export_dir is None:
            return ()
        return (
            self.ring2_export_dir / RING2_REGIONAL_CHARTERS_REF_FILENAME,
            self.ring2_export_dir / RING2_REGIONAL_CHARTERS_MANIFEST_FILENAME,
        )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract IL/IA/LA/RI charters & CT/IL/LA corporate-only manager edges with Ring-1/Ring-2 split."""
        if not isinstance(self.linked_only_ring1, bool):
            raise ValueError(f"linked_only_ring1 must be a bool, got {self.linked_only_ring1!r}")
        if self.ring2_export_dir is not None and not self.linked_only_ring1:
            raise ValueError("ring2_export_dir requires linked_only_ring1=True")
        target_ring2_dir = (
            _validate_local_dir(self.ring2_export_dir, label="ring2_export_dir")
            if self.ring2_export_dir is not None
            else None
        )

        # Verify every input pin upfront (symlink / URI / enclave refusal + SHA-256 verification).
        verified_pins: dict[str, ConnectorInputPin] = {}
        for k in sorted(ctx.input_pins):
            pin = ctx.input_pins[k]
            _assert_safe_local_input_pin(k, pin)
            verified_pins[k] = pin

        raw_charters: list[dict[str, Any]] = []
        raw_managers: list[dict[str, Any]] = []
        used_pins: list[ConnectorInputPin] = []

        # 1. IL 2026 COBOL inputs
        il_keys = ("il_llc_master", "il_llc_names", "il_llc_managers", "il_corp_master", "il_corp_names")
        if any(k in verified_pins for k in il_keys):
            for k in il_keys:
                if k in verified_pins:
                    used_pins.append(verified_pins[k])
            il_c, il_m = _parse_il_cobol_charters(
                llc_master_pin=verified_pins.get("il_llc_master"),
                llc_names_pin=verified_pins.get("il_llc_names"),
                llc_managers_pin=verified_pins.get("il_llc_managers"),
                corp_master_pin=verified_pins.get("il_corp_master"),
                corp_names_pin=verified_pins.get("il_corp_names"),
                max_rows=self.max_rows_per_pin,
                as_of=ctx.as_of,
            )
            raw_charters.extend(il_c)
            raw_managers.extend(il_m)

        # 2. IA active business entities
        if "ia_charters" in verified_pins:
            used_pins.append(verified_pins["ia_charters"])
            raw_charters.extend(_parse_ia_charters(verified_pins["ia_charters"], max_rows=self.max_rows_per_pin))

        # 3. LA weekly NewCorp
        if "la_charters" in verified_pins:
            used_pins.append(verified_pins["la_charters"])
            la_c, la_m = _parse_la_charters(verified_pins["la_charters"], max_rows=self.max_rows_per_pin)
            raw_charters.extend(la_c)
            raw_managers.extend(la_m)

        # 4. RI weekly corp exports
        if "ri_charters" in verified_pins:
            used_pins.append(verified_pins["ri_charters"])
            raw_charters.extend(_parse_ri_charters(verified_pins["ri_charters"], max_rows=self.max_rows_per_pin))

        # 5. Pre-normalized regional_charters Parquet(s)
        for k in sorted(verified_pins):
            if k == "regional_charters" or k.startswith(("regional_charters:", "regional_charters/")):
                used_pins.append(verified_pins[k])
                raw_charters.extend(_load_staged_parquet_charters(verified_pins[k], max_rows=self.max_rows_per_pin))

        # 6. Pre-stripped CT corporate managers Parquet
        for k in sorted(verified_pins):
            if k == "ct_corporate_managers" or k.startswith("ct_corporate_managers:"):
                used_pins.append(verified_pins[k])
                raw_managers.extend(_load_prestripped_ct_managers(verified_pins[k], max_rows=self.max_rows_per_pin))

        # 7. Statutory agent stoplist (ALWAYS enforce default seed stoplist; merge optional Parquet!)
        stoplist_lookup: StoplistLookup = StoplistLookup.default_seed_only()
        stoplist_pin = verified_pins.get("state_statutory_agent_stoplist") or verified_pins.get(
            "statutory_agent_stoplist"
        )
        if stoplist_pin is not None:
            used_pins.append(stoplist_pin)
            stoplist_lookup = load_stoplist_parquet(Path(stoplist_pin.path)).merge_with(
                stoplist_lookup
            )

        if not used_pins:
            raise ValueError(
                "RegionalStateChartersConnector requires at least one regional charter or CT manager pin"
            )

        # Deduplicate charters by state_charter_id (preferring active status / earliest formation date)
        dedup_by_cid: dict[str, dict[str, Any]] = {}
        for row in raw_charters:
            cid = row["state_charter_id"]
            existing = dedup_by_cid.get(cid)
            if existing is None or (existing["status_norm"] != "active" and row["status_norm"] == "active"):
                dedup_by_cid[cid] = row

        # Probe base tables for existing charters, standing edges, judgements, redirects, and GLEIF RA matches.
        existing_cids, base_edge_cids, base_judged_cids, orgs_with_charter, gleif_matches = (
            _probe_base_ring1_state(ctx.base_tables, as_of=ctx.as_of)
        )

        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
        id_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        corroborated_cids: set[str] = set()

        # Pre-count unique GLEIF target org hits so two distinct charters NEVER collide on one spine org.
        def _gleif_matched_for_charter(ch: Mapping[str, Any]) -> list[dict[str, Any]]:
            key = (ch["jurisdiction"], ch["charter_number_match"])
            candidates = gleif_matches.get(key)
            if not candidates:
                return []
            ch_reg = registered_key(ch["norm_name"]) if ch["norm_name"] else ""
            return [
                c
                for c in candidates
                if c["norm_name"] == ch["norm_name"] or (ch_reg and c["reg_key"] == ch_reg)
            ]

        gleif_org_hit_counts: dict[str, int] = {}
        for cid in sorted(dedup_by_cid):
            ch = dedup_by_cid[cid]
            if ch["status_norm"] != "active" or cid in existing_cids:
                continue
            matched = _gleif_matched_for_charter(ch)
            if len(matched) == 1:
                oid = matched[0]["org_id"]
                gleif_org_hit_counts[oid] = gleif_org_hit_counts.get(oid, 0) + 1

        # GLEIF RA exact corroboration (never bare-name merge!)
        for cid in sorted(dedup_by_cid):
            ch = dedup_by_cid[cid]
            if ch["status_norm"] != "active" or cid in existing_cids:
                continue
            key = (ch["jurisdiction"], ch["charter_number_match"])
            candidates = gleif_matches.get(key)
            if not candidates:
                continue
            matched = _gleif_matched_for_charter(ch)
            loc = (
                f"spicy-regs:state_business_charters@sha256:{ch['source_sha256']}#"
                f"{compact_json({'jurisdiction': ch['jurisdiction'], 'state_charter_id': cid, 'gleif_match': key[1]})}"
            )
            if (
                len(matched) == 1
                and matched[0]["org_id"] not in orgs_with_charter
                and gleif_org_hit_counts.get(matched[0]["org_id"], 0) == 1
            ):
                tgt = matched[0]
                corroborated_cids.add(cid)
                orgs_with_charter.add(tgt["org_id"])
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": tgt["primary_system"],
                        "anchor_identifier": tgt["primary_identifier"],
                        "source_system": "state_charter",
                        "source_identifier": cid,
                        "is_primary": False,
                        "valid_from": ch["formation_date"],
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E2",
                        "method_version": REGIONAL_CHARTERS_METHOD_VERSION,
                        "source_sha256": ch["source_sha256"],
                        "evidence_locator": loc,
                    }
                )
                jq_rows.append(
                    {
                        "record_kind": "judgement",
                        "entity_kind": "organization",
                        "left_source_system": "state_charter",
                        "left_source_identifier": cid,
                        "right_source_system": tgt["primary_system"],
                        "right_source_identifier": tgt["primary_identifier"],
                        "verdict_or_proposed": "positive",
                        "evidence_grade": "E2",
                        "method_version": REGIONAL_CHARTERS_METHOD_VERSION,
                        "actor": REGIONAL_CHARTERS_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"Exact GLEIF state-SOS RA corroboration ({tgt['gleif_ra_entity']}) + "
                            f"normalized legal name match + active status; "
                            f"locators=[{loc},gleif_ra_entity:{tgt['gleif_ra_entity']}]"
                        ),
                        "audience": "publishable",
                        "category": None,
                        "reason": None,
                        "locator": loc,
                        "disposition": None,
                        "ruling": None,
                        "source_sha256": ch["source_sha256"],
                    }
                )
            elif len(matched) > 1 or (
                len(matched) == 1 and gleif_org_hit_counts.get(matched[0]["org_id"], 0) > 1
            ):
                handle = mention_identifier("regional-gleif-collision", cid)
                cand_ids = ",".join(c["gleif_ra_entity"] for c in matched[:5])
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
                        "method_version": REGIONAL_CHARTERS_METHOD_VERSION,
                        "actor": REGIONAL_CHARTERS_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"Ambiguous or colliding GLEIF state-SOS RA match for {cid} "
                            f"(matches={len(matched)}; candidates={cand_ids})"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "state-charter-agent-collision",
                        "reason": "ambiguous or colliding GLEIF state-SOS RA corroboration",
                        "locator": loc,
                        "disposition": "held",
                        "ruling": RULING_AGENT_COLLISION,
                        "source_sha256": ch["source_sha256"],
                    }
                )

        # Admitted state_charter IDs eligible to appear as endpoints of state_corporate_manager_of edges.
        admitted_cids: set[str] = (
            (set(dedup_by_cid.keys()) | existing_cids | corroborated_cids)
            if ctx.allow_tier2_mint
            else (existing_cids | corroborated_cids)
        )

        # Build active charter lookup by (jurisdiction, norm_name) for corporate-only manager resolution.
        active_by_jur_name: dict[tuple[str, str], list[str]] = {}
        for cid, ch in dedup_by_cid.items():
            if ch["status_norm"] == "active" and cid in admitted_cids:
                active_by_jur_name.setdefault((ch["jurisdiction"], ch["norm_name"]), []).append(cid)

        # Resolve corporate-only manager edges + stoplist + admitted-endpoint gate + Tarjan SCC cycle protection!
        candidate_edges: list[dict[str, Any]] = []
        seen_edge_pairs: set[tuple[str, str]] = set()
        for mgr in raw_managers:
            obj_cid = mgr["charter_id"]
            if obj_cid not in admitted_cids:
                continue
            jur = mgr["jurisdiction"]
            mname = mgr["manager_name_raw"]
            if stoplist_lookup.is_statutory_agent_name(mname):
                continue
            subj_cid: str | None = mgr["manager_charter_id_optional"]
            if subj_cid is None:
                mnorm = normalize_name(mname)
                hits = active_by_jur_name.get((jur, mnorm), [])
                if len(hits) == 1:
                    subj_cid = hits[0]
                elif len(hits) > 1:
                    loc = (
                        f"spicy-regs:state_corporate_managers@sha256:{mgr['source_sha256']}#"
                        f"{compact_json({'managed': obj_cid, 'manager': mname})}"
                    )
                    handle = mention_identifier("regional-mgr-ambig", f"{obj_cid}|{mnorm}")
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
                            "method_version": REGIONAL_CHARTERS_METHOD_VERSION,
                            "actor": REGIONAL_CHARTERS_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"managed={obj_cid}; manager_name={mname}; "
                                f"ambiguous_matches={','.join(sorted(hits)[:5])}"
                            ),
                            "audience": "internal_evidence_only",
                            "category": "state-charter-manager-ambiguous",
                            "reason": "corporate manager matched multiple active state charters",
                            "locator": loc,
                            "disposition": "held",
                            "ruling": RULING_MANAGER_AMBIGUOUS,
                            "source_sha256": mgr["source_sha256"],
                        }
                    )
                    continue
            if subj_cid is None or subj_cid == obj_cid or subj_cid not in admitted_cids:
                continue
            if (subj_cid, obj_cid) in seen_edge_pairs:
                continue
            seen_edge_pairs.add((subj_cid, obj_cid))
            obs_d = mgr["observed_date"] or ctx.as_of
            loc = (
                f"spicy-regs:state_corporate_managers@sha256:{mgr['source_sha256']}#"
                f"{compact_json({'manager': subj_cid, 'managed': obj_cid, 'role': mgr['manager_role_raw']})}"
            )
            candidate_edges.append(
                {
                    "subj": subj_cid,
                    "obj": obj_cid,
                    "valid_from": obs_d,
                    "role_detail": f"role={mgr['manager_role_raw']};jurisdiction={jur}",
                    "locator": loc,
                    "source_sha256": mgr["source_sha256"],
                }
            )

        scc_map = tarjan_scc_cycle_map([(e["subj"], e["obj"]) for e in candidate_edges])
        rel_claim_rows: list[dict[str, Any]] = []
        current_edge_cids: set[str] = set()
        for edge in sorted(candidate_edges, key=lambda x: (x["subj"], x["obj"])):
            subj, obj = edge["subj"], edge["obj"]
            if subj in scc_map and obj in scc_map and scc_map[subj] == scc_map[obj]:
                handle = mention_identifier("regional-mgr-cycle", f"{subj}|{obj}")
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
                        "method_version": REGIONAL_CHARTERS_METHOD_VERSION,
                        "actor": REGIONAL_CHARTERS_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"Tarjan SCC cycle quarantined: subject={subj} -> object={obj} "
                            f"(scc={scc_map[subj]})"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "state-charter-manager-cycle",
                        "reason": "corporate manager edge participates in a directed SCC cycle",
                        "locator": edge["locator"],
                        "disposition": "held",
                        "ruling": RULING_MANAGER_CYCLE,
                        "source_sha256": edge["source_sha256"],
                    }
                )
                continue
            current_edge_cids.add(subj)
            current_edge_cids.add(obj)
            rel_claim_rows.append(
                {
                    "relationship_type": "state_corporate_manager_of",
                    "subject_kind": "organization",
                    "subject_system": "state_charter",
                    "subject_identifier": subj,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "state_charter",
                    "object_identifier": obj,
                    "object_mention_text": None,
                    "valid_from": edge["valid_from"],
                    "valid_through": None,
                    "validity_basis": "snapshot",
                    "first_observed_on": edge["valid_from"],
                    "last_observed_on": edge["valid_from"],
                    "observation_count": 1,
                    "role_detail": edge["role_detail"],
                    "asserted_by": STATE_CHARTERS_ASSERTER,
                    "method_version": REGIONAL_CHARTERS_METHOD_VERSION,
                    "evidence_locator": edge["locator"],
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": edge["source_sha256"],
                }
            )

        # Partition Ring-1 vs external Ring-2 with strict disjointness (gated on admitted_cids when allow_tier2_mint=False).
        ring1_kept_cids: set[str] = (
            (corroborated_cids | existing_cids | base_edge_cids | base_judged_cids | current_edge_cids)
            & set(dedup_by_cid.keys())
            & admitted_cids
        )

        entity_obs_rows: list[dict[str, Any]] = []
        if ctx.allow_tier2_mint:
            for cid in sorted(dedup_by_cid):
                if cid in existing_cids or cid in corroborated_cids:
                    continue
                if self.linked_only_ring1 and cid not in ring1_kept_cids:
                    continue
                ch = dedup_by_cid[cid]
                jur = ch["jurisdiction"]
                st2 = jur[3:] if jur.startswith("US-") and len(jur) == 5 else None
                status_val = (
                    "inactive"
                    if ch["status_norm"] in {"dissolved", "forfeited", "merged", "withdrawn"}
                    else "active"
                )
                loc = (
                    f"spicy-regs:state_business_charters@sha256:{ch['source_sha256']}#"
                    f"{compact_json({'jurisdiction': jur, 'state_charter_id': cid, 'status_norm': ch['status_norm']})}"
                )
                entity_obs_rows.append(
                    {
                        "obs_key": f"regional-charter:{cid}",
                        "entity_kind": "organization",
                        "anchor_system": "state_charter",
                        "anchor_identifier": cid,
                        "canonical_name": ch["legal_name"],
                        "normalized_name": ch["norm_name"],
                        "role_or_kind": "state_registered_entity",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": st2,
                        "country": "US",
                        "birth_year": None,
                        "status": status_val,
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": ch["source_sha256"],
                        "evidence_locator": loc,
                    }
                )

        if self.linked_only_ring1:
            ring2_rows = [ch for cid, ch in dedup_by_cid.items() if cid not in ring1_kept_cids]
            ctx.scratch_dir.mkdir(parents=True, exist_ok=True)
            if target_ring2_dir is not None:
                stats = _write_ring2_regional_export(
                    ring2_rows,
                    export_dir=target_ring2_dir,
                    as_of=ctx.as_of,
                    used_pins=used_pins,
                    total_dedup=len(dedup_by_cid),
                    ring1_preserved_total=len(ring1_kept_cids),
                    ring1_entity_obs_emitted=len(entity_obs_rows),
                    ring1_corroborated_gleif=len(corroborated_cids),
                )
            else:
                stats = {
                    "schema_version": RING2_REGIONAL_CHARTERS_MANIFEST_SCHEMA_VERSION,
                    "connector": "regional_state_charters",
                    "method_version": REGIONAL_CHARTERS_METHOD_VERSION,
                    "as_of": ctx.as_of.isoformat(),
                    "linked_only_ring1": True,
                    "ring2_export_skipped": True,
                    "total_dedup_charters": len(dedup_by_cid),
                    "ring1_preserved_total": len(ring1_kept_cids),
                    "ring1_corroborated_gleif": len(corroborated_cids),
                    "ring1_entity_obs_emitted": len(entity_obs_rows),
                    "ring2_unlinked_skipped": len(ring2_rows),
                }
            (ctx.scratch_dir / RING2_REGIONAL_CHARTERS_STATS_FILENAME).write_text(
                json.dumps(stats, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )

        output = ConnectorOutput(
            entity_obs=table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=table_from_rows(jq_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=tuple(used_pins),
        )
        _assert_regional_privacy_and_tier2(output)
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
    "REGIONAL_CHARTERS_ACTOR",
    "REGIONAL_CHARTERS_METHOD_VERSION",
    "REGIONAL_GLEIF_RA_CODES",
    "RING2_REGIONAL_CHARTERS_MANIFEST_FILENAME",
    "RING2_REGIONAL_CHARTERS_MANIFEST_SCHEMA_VERSION",
    "RING2_REGIONAL_CHARTERS_REF_FILENAME",
    "RING2_REGIONAL_CHARTERS_STATS_FILENAME",
    "RegionalStateChartersConnector",
    "normalize_regional_charter_match",
]
