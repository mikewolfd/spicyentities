"""Wave 3C owner-approved public CC-BY-NC 4.0 / CC-BY-NC-SA 4.0 attribution connector (``ss-k7uc``).

Owner policy decision (``ss-k7uc``, 2026-12-25):
SpicyEntities is strictly non-commercial. Verified ``CC-BY-NC 4.0`` and
``CC-BY-NC-SA 4.0`` sources present in the harvest are APPROVED for public
inclusion in SpicyEntities WITH mandatory explicit per-source license and
attribution metadata, full PII/statutory-wall hygiene, and strict refusal of
unverified third-party mirrors or ``local_validation`` enclave files.

Supported verified non-commercial sources:
1. **OpenSanctions Default** (``opensanctions_targets``, ``targets.simple.csv.gz``,
   ``CC-BY-NC 4.0``): corporate/organizational sanctions & watchlists ONLY —
   drops 100% of ``Person``/``Address``/``CryptoWallet``/``Security`` rows,
   blocks ``LegalEntity`` human-name bleed (e.g. FINRA/BIS individuals tagged
   ``LegalEntity``), strips ``birth_date``/``addresses``/``phones``/``emails``,
   and emits validated ``lei``/``opencorporates_id`` claims plus
   ``enforcement_action_against`` edges with explicit attribution metadata.
2. **DuckDuckGo Tracker Radar** (``ddg_tracker_radar``,
   ``ddg_tracker_radar_entities.jsonl.gz``, ``CC-BY-NC-SA 4.0``): corporate
   web-tracker parent/property ownership — strips personal contact PII, attaches
   verified ``displayName`` and owned-domain ``matching_alias`` label claims onto
   corroborated base organizations, and records structured corporate domain
   ownership attribution in ``cc_by_nc_attribution.json``.
3. **UVA/Duke Corporate Prosecution Registry** (``uva_duke_prosecutions``,
   ``corp-crime.csv``, ``CC-BY-NC 4.0``): DOJ corporate DPAs/NPAs/pleas ->
   ``enforcement_action_against`` (``federal_agencies:justice-department`` ->
   respondent org) with explicit attribution metadata.
4. **Philadelphia Fed HMDA Lender Crosswalk** (``philly_fed_hmda``,
   ``philly_fed_hmda_2018_present.xlsx`` or CSV/Parquet, ``CC-BY-NC 4.0``):
   exact ``lei`` / ``fed_rssd`` / secondary non-merge ``ein`` claims (NEVER
   anchoring or merging on ``ein``!).
5. **Kim et al. (2026) Private Equity Hospital Deals** (``kim_2026_pe_hospitals``,
   ``kim_2026_pe_hospital_deals_with_exit.xlsx`` or CSV/Parquet, ``CC-BY-NC 4.0``):
   corroborates 6-char ``hospital_cms_id`` (``cms_ccn``) against base hospital
   organizations (NEVER anchoring on ``cms_ccn``!) and records PE system
   acquisition labels & attribution metadata.

Hard fail-closed governance invariants:
- Emits mandatory ``NON_COMMERCIAL_LICENSE_NOTICE`` + per-source ``license``,
  ``publisher``, ``source_url``, and ``attribution`` metadata in EVERY emitted
  ``evidence_locator`` AND atomically writes ``cc_by_nc_attribution.json``.
- Strips all personal contact PII (emails, phones, birth dates, residential
  addresses, SSNs).
- Enforces ``52 U.S.C. § 30111(a)(4)`` and ``5 U.S.C. § 13107`` statutory walls.
- Hard-refuses ANY ``local_validation``-only enclave or benchmark file
  (``corpfam``, ``pslf``, ``littlesis``, ``icij``, ``discern``,
  ``opendatafoundation``, ``sovai``, ``marquette``) AND any unverified
  ``third_party_mirror=true`` feed.
"""

from __future__ import annotations

import csv
import json
import os
import re
import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, ClassVar
from uuid import uuid4

import openpyxl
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
from spicyentities.connectors._enforcement_dates import capture_day, check_enforcement_dates, enforcement_date
from spicyentities.connectors._io import (
    clean_text,
    compact_json,
    open_bounded_duckdb,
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
from spicyentities.guards import NON_MERGE_KEY_SYSTEMS
from spicyentities.names import normalize_name, normalized_sql
from spicyentities.relationships import mention_identifier

CC_BY_NC_METHOD_VERSION = "cc-by-nc-public-connector@1.2"
CC_BY_NC_ATTRIBUTION_FILENAME = "cc_by_nc_attribution.json"
CC_BY_NC_ATTRIBUTION_SCHEMA_VERSION = "spicyentities.cc_by_nc_attribution.v1"
CC_BY_NC_ENFORCEMENT_ASSERTER = "federal:agency-enforcement"

NON_COMMERCIAL_LICENSE_NOTICE = (
    "NON-COMMERCIAL USE ONLY (CC-BY-NC 4.0 / CC-BY-NC-SA 4.0): Records attributed to "
    "these sources are published under non-commercial Creative Commons / academic research "
    "terms approved for SpicyEntities non-commercial civic use (owner decision ss-k7uc, "
    "2026-12-25). Downstream users must preserve per-source attribution and may not use "
    "these attributed records for commercial purposes without separate publisher permission."
)


@dataclass(frozen=True, slots=True)
class CcByNcSourceLicense:
    """Verified per-source CC-BY-NC / CC-BY-NC-SA license and attribution metadata."""

    source_key: str
    license: str
    publisher: str
    source_url: str
    attribution: str
    non_commercial_notice: str = NON_COMMERCIAL_LICENSE_NOTICE


CC_BY_NC_SOURCE_CATALOG: Mapping[str, CcByNcSourceLicense] = {
    "opensanctions_targets": CcByNcSourceLicense(
        source_key="opensanctions_targets",
        license="CC-BY-NC 4.0",
        publisher="OpenSanctions",
        source_url="https://www.opensanctions.org/datasets/default/",
        attribution="OpenSanctions Default Dataset (CC-BY-NC 4.0; https://www.opensanctions.org/datasets/default/)",
    ),
    "ddg_tracker_radar": CcByNcSourceLicense(
        source_key="ddg_tracker_radar",
        license="CC-BY-NC-SA 4.0",
        publisher="DuckDuckGo",
        source_url="https://github.com/duckduckgo/tracker-radar",
        attribution="DuckDuckGo Tracker Radar Entities (CC-BY-NC-SA 4.0; https://github.com/duckduckgo/tracker-radar)",
    ),
    "uva_duke_prosecutions": CcByNcSourceLicense(
        source_key="uva_duke_prosecutions",
        license="CC-BY-NC 4.0",
        publisher="University of Virginia School of Law & Duke University School of Law",
        source_url="https://corporate-prosecution-registry.com/",
        attribution="UVA/Duke Corporate Prosecution Registry (CC-BY-NC 4.0; https://corporate-prosecution-registry.com/)",
    ),
    "philly_fed_hmda": CcByNcSourceLicense(
        source_key="philly_fed_hmda",
        license="CC-BY-NC 4.0",
        publisher="Federal Reserve Bank of Philadelphia",
        source_url="https://www.philadelphiafed.org/surveys-and-data/community-development-data/hmda-data",
        attribution=(
            "Federal Reserve Bank of Philadelphia HMDA Lender Crosswalk "
            "(Non-Commercial Research/Education / CC-BY-NC 4.0; "
            "https://www.philadelphiafed.org/surveys-and-data/community-development-data/hmda-data)"
        ),
    ),
    "kim_2026_pe_hospitals": CcByNcSourceLicense(
        source_key="kim_2026_pe_hospitals",
        license="CC-BY-NC 4.0",
        publisher="Kim et al., Health Affairs Scholar (2026)",
        source_url="https://github.com/sungilkim94/Kim-PE-Data",
        attribution=(
            "Kim et al., Private Equity Hospital Acquisitions with Exit, Health Affairs Scholar 2026 "
            "(Non-Commercial Academic Attribution / CC-BY-NC 4.0; https://github.com/sungilkim94/Kim-PE-Data)"
        ),
    ),
}

# Strictly refused enclave-only, benchmark-only, unlicensed, or unverified third-party mirror sources!
_FORBIDDEN_ENCLAVE_OR_MIRROR_RE = re.compile(
    r"(?i)(?:corpfam|corp[\s_-]*fam|pslf|littlesis|icij|offshore_leaks|full-oldb|"
    r"discern|opendatafoundation|odf_enclave|odf-enclave|sovai|marquette|"
    r"attorneysgeneral_multistate|co_charities_associated_persons|mr4v_jz8u|"
    r"third_party_mirror|unverified_third_party_mirror|open_civic_mirror|"
    r"openamend|bunkum|labordata|codesydney|datadesk|_mirror\b)"
)

_LEI_RE = re.compile(r"^[A-Z0-9]{18}[0-9]{2}$")
_FED_RSSD_RE = re.compile(r"^[1-9][0-9]{0,9}$")
_EIN_RE = re.compile(r"^[0-9]{9}$")
_CMS_CCN_RE = re.compile(r"^[0-9A-Z]{6}$")
_OPENCORP_RE = re.compile(r"^[a-z0-9_-]+/[^ \t\n\r\f\v|]{1,128}$")
_DOMAIN_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9-]{2,63})+$")

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+?1[-.\s]?)?(?:\([2-9]\d{2}\)|[2-9]\d{2})[-.\s]\d{3}[-.\s]\d{4}(?!\d)"
)
_SSN_RE = re.compile(r"(?<!\d)\d{3}-\d{2}-\d{4}(?!\d)")
_INMATE_RE = re.compile(r"(?i)\b(?:inmate\s+number|u\.s\.\s+penitentiary|federal\s+prison)\b")

_PLACEHOLDER_EINS: frozenset[str] = frozenset(
    {
        "000000000", "111111111", "222222222", "333333333", "444444444",
        "555555555", "666666666", "777777777", "888888888", "999999999",
    }
)
_OS_ALLOWED_ORG_SCHEMAS: frozenset[str] = frozenset(
    {"Company", "Organization", "PublicBody", "Vessel", "Airplane", "LegalEntity"}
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


class EnclaveOrUnverifiedSourceRefusedError(ValueError):
    """Raised fail-closed when a local_validation-only enclave or unverified mirror is passed to CcByNcPublicConnector."""


def _validate_local_dir(raw_dir: object, *, label: str) -> Path:
    return assert_safe_local_path(raw_dir, label=label, require_dir=True)  # type: ignore[arg-type]


def _scrub_pii(value: object, *, max_len: int = 200) -> str:
    txt = clean_text(value)
    if not txt:
        return ""
    txt = _EMAIL_RE.sub("", txt)
    txt = _PHONE_RE.sub("", txt)
    txt = _SSN_RE.sub("", txt)
    return clean_text(txt).strip(" ,;|-:")[:max_len]


def _detect_cc_by_nc_source(pin_key: str, pin: ConnectorInputPin) -> str:
    """Resolve pin_key to one of the 5 verified CC-BY-NC sources or fail closed."""
    p = assert_safe_local_path(pin.path, label=f"cc_by_nc_sources[{pin_key}]")

    # 1. Fail-closed refusal of enclave-only, CorpFam, PSLF, LittleSis, ICIJ, DISCERN, or unverified mirrors!
    for probe in (pin_key, pin.system, pin.scope, str(p), str(p.resolve()), pin.source_url or ""):
        if _FORBIDDEN_ENCLAVE_OR_MIRROR_RE.search(probe):
            raise EnclaveOrUnverifiedSourceRefusedError(
                f"CcByNcPublicConnector refused enclave-only or unverified mirror input {pin_key!r} ({probe!r})"
            )

    # 2. Enforce statutory walls (52 U.S.C. 30111(a)(4) & 5 U.S.C. 13107)
    assert_statutory_walls_on_pin(pin_key, pin, connector_name="cc_by_nc_sources")

    kl = pin_key.lower()
    for src_key in CC_BY_NC_SOURCE_CATALOG:
        if kl == src_key or kl.startswith((f"{src_key}:", f"{src_key}/")):
            return src_key
    raise EnclaveOrUnverifiedSourceRefusedError(
        f"CcByNcPublicConnector accepts ONLY verified CC-BY-NC sources "
        f"{sorted(CC_BY_NC_SOURCE_CATALOG)}; refused unapproved pin {pin_key!r}"
    )


def _is_verified_org_name(raw_name: object, *, strict_for_legal_entity: bool = False) -> bool:
    """Return True iff ``raw_name`` carries verifiable organizational markers (never bare human names)."""
    _ = strict_for_legal_entity
    cleaned = _scrub_pii(raw_name)
    if not cleaned or len(cleaned) < 2 or _INMATE_RE.search(cleaned):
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
    return False


def _iter_tabular_rows(path: Path, *, max_rows: int | None) -> Iterator[tuple[str, dict[str, Any]]]:
    """Stream rows from CSV, CSV.GZ, JSONL.GZ, Parquet, or XLSX safely."""
    nl = path.name.lower()
    emitted = 0

    if nl.endswith(".parquet"):
        con = open_bounded_duckdb(preserve_insertion_order=True)
        try:
            register_parquet_view(con, "nc_pq", path, reject_symlinks=True, require_file=True)
            cols = [str(r[0]) for r in con.execute("DESCRIBE nc_pq").fetchall()]
            assert_no_forbidden_columns(
                {clean_text(c).lower() for c in cols if clean_text(c)},
                connector_name="cc_by_nc_sources",
                view_name=path.name,
            )
            sql = "SELECT * FROM nc_pq" + (f" LIMIT {int(max_rows)}" if max_rows is not None else "")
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

    if nl.endswith((".jsonl", ".jsonl.gz")):
        fh_ctx = (
            open_bounded_gzip_text(path, encoding="utf-8")
            if nl.endswith(".gz")
            else path.open("rt", encoding="utf-8", errors="replace")
        )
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
                    unseen = {
                        clean_text(c).lower()
                        for c in obj.keys()
                        if clean_text(c) and clean_text(c).lower() not in seen_keys
                    }
                    if unseen:
                        assert_no_forbidden_columns(
                            unseen,
                            connector_name="cc_by_nc_sources",
                            view_name=path.name,
                        )
                        seen_keys |= unseen
                    emitted += 1
                    yield f"jsonl:line={idx}", obj
        return

    if nl.endswith(".xlsx"):
        wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
        try:
            ws = wb[wb.sheetnames[0]]
            header: list[str] | None = None
            for idx, tup in enumerate(ws.iter_rows(values_only=True), start=1):
                if header is None:
                    header = [clean_text(c) for c in tup]
                    assert_no_forbidden_columns(
                        {c.lower() for c in header if c},
                        connector_name="cc_by_nc_sources",
                        view_name=path.name,
                    )
                    continue
                if max_rows is not None and emitted >= max_rows:
                    return
                row = {
                    header[i]: tup[i]
                    for i in range(min(len(header), len(tup)))
                    if header[i]
                }
                if any(v is not None and clean_text(v) for v in row.values()):
                    emitted += 1
                    yield f"xlsx:{wb.sheetnames[0]}:row={idx}", row
        finally:
            wb.close()
        return

    _ensure_csv_field_size_limit()
    fh_ctx = (
        open_bounded_gzip_text(path, encoding="utf-8-sig")
        if nl.endswith(".gz")
        else path.open("rt", encoding="utf-8-sig", errors="replace", newline="")
    )
    with fh_ctx as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames:
            assert_no_forbidden_columns(
                {clean_text(c).lower() for c in reader.fieldnames if clean_text(c)},
                connector_name="cc_by_nc_sources",
                view_name=path.name,
            )
        for idx, row in enumerate(reader, start=2):
            if max_rows is not None and emitted >= max_rows:
                return
            emitted += 1
            yield f"csv:line={idx}", dict(row)


def _collect_candidate_keys(
    resolved_pins: list[tuple[str, str, ConnectorInputPin]],
    *,
    max_rows_per_pin: int | None,
) -> tuple[set[str], set[str], set[str], set[str]]:
    """Fast streaming pass collecting bounded candidate base-lookup keys from input pins."""
    candidate_leis: set[str] = set()
    candidate_rssds: set[str] = set()
    candidate_ccns: set[str] = set()
    candidate_norm_names: set[str] = set()

    for _pin_key, src_key, pin in resolved_pins:
        path = Path(pin.path)
        nl = path.name.lower()

        if src_key == "opensanctions_targets":
            # Fast indexed CSV(.GZ) path avoids allocating 1M+ per-row dicts on full targets.simple.csv.gz.
            if nl.endswith((".csv", ".csv.gz")):
                _ensure_csv_field_size_limit()
                fh_ctx = (
                    open_bounded_gzip_text(path, encoding="utf-8-sig")
                    if nl.endswith(".gz")
                    else path.open("rt", encoding="utf-8-sig", errors="replace", newline="")
                )
                with fh_ctx as fh:
                    reader = csv.reader(fh)
                    header = next(reader, None)
                    if not header:
                        continue
                    hdr_lower = [clean_text(c).lower() for c in header]
                    assert_no_forbidden_columns(
                        {c for c in hdr_lower if c},
                        connector_name="cc_by_nc_sources",
                        view_name=path.name,
                    )
                    col_idx = {c: i for i, c in enumerate(hdr_lower) if c}
                    schema_i = col_idx.get("schema")
                    birth_i = col_idx.get("birth_date")
                    addr_i = col_idx.get("addresses")
                    ids_i = col_idx.get("identifiers")
                    if ids_i is None:
                        continue
                    emitted = 0
                    for vals in reader:
                        if max_rows_per_pin is not None and emitted >= max_rows_per_pin:
                            break
                        emitted += 1
                        if schema_i is not None:
                            sv = clean_text(vals[schema_i]) if schema_i < len(vals) else ""
                            if sv not in _OS_ALLOWED_ORG_SCHEMAS:
                                continue
                        if birth_i is not None and birth_i < len(vals) and clean_text(vals[birth_i]):
                            continue
                        if addr_i is not None and addr_i < len(vals) and _INMATE_RE.search(clean_text(vals[addr_i])):
                            continue
                        raw_ids = clean_text(vals[ids_i]) if ids_i < len(vals) else ""
                        if raw_ids:
                            lei, _ = _extract_os_identifiers(raw_ids)
                            if lei is not None:
                                candidate_leis.add(lei)
            else:
                for _loc, row in _iter_tabular_rows(path, max_rows=max_rows_per_pin):
                    ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                    if clean_text(ci.get("schema")) not in _OS_ALLOWED_ORG_SCHEMAS:
                        continue
                    if clean_text(ci.get("birth_date")):
                        continue
                    if _INMATE_RE.search(clean_text(ci.get("addresses"))):
                        continue
                    lei, _ = _extract_os_identifiers(clean_text(ci.get("identifiers")))
                    if lei is not None:
                        candidate_leis.add(lei)

        elif src_key == "ddg_tracker_radar":
            for _loc, obj in _iter_tabular_rows(path, max_rows=max_rows_per_pin):
                name = _scrub_pii(obj.get("name"), max_len=180)
                if name:
                    nn = normalize_name(name)
                    if nn:
                        candidate_norm_names.add(nn)

        elif src_key == "uva_duke_prosecutions":
            for _loc, row in _iter_tabular_rows(path, max_rows=max_rows_per_pin):
                ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                company = _scrub_pii(ci.get("company"), max_len=180)
                if company:
                    nn = normalize_name(company)
                    if nn:
                        candidate_norm_names.add(nn)

        elif src_key == "philly_fed_hmda":
            for _loc, row in _iter_tabular_rows(path, max_rows=max_rows_per_pin):
                ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                lei = clean_text(ci.get("lei")).upper()
                rssd_raw = re.sub(r"\.0+$", "", clean_text(ci.get("rssd")))
                if _LEI_RE.fullmatch(lei):
                    candidate_leis.add(lei)
                elif _FED_RSSD_RE.fullmatch(rssd_raw):
                    candidate_rssds.add(rssd_raw)

        elif src_key == "kim_2026_pe_hospitals":
            for _loc, row in _iter_tabular_rows(path, max_rows=max_rows_per_pin):
                ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                raw_ccn = re.sub(
                    r"\.0+$", "", clean_text(ci.get("hospital_cms_id") or ci.get("cms_ccn"))
                ).upper()
                if raw_ccn.isdigit() and len(raw_ccn) < 6:
                    raw_ccn = raw_ccn.zfill(6)
                if _CMS_CCN_RE.fullmatch(raw_ccn):
                    candidate_ccns.add(raw_ccn)

    return candidate_leis, candidate_rssds, candidate_ccns, candidate_norm_names


def _probe_base_lookup(
    base_tables: Mapping[str, Path],
    *,
    candidate_leis: set[str] | frozenset[str] | None = None,
    candidate_rssds: set[str] | frozenset[str] | None = None,
    candidate_ccns: set[str] | frozenset[str] | None = None,
    candidate_norm_names: set[str] | frozenset[str] | None = None,
    scratch_dir: Path | None = None,
) -> tuple[dict[str, tuple[str, str]], dict[str, tuple[str, str]], set[str], set[str]]:
    """Build bounded base lookups over active/inactive publishable orgs using candidate semi-joins.

    When candidate key sets are supplied (normal ``extract()`` execution), registers only
    those small candidate Arrow tables in DuckDB and semi-joins ``b_orgs``/``b_ids``/``b_redir``
    strictly on those candidates so peak RSS stays well below 1 GiB even on 21M+ org catalogs.
    When all four candidate sets are ``None``, scans the full base tables (backwards-compatible
    for small unit-test fixtures).
    """
    by_norm_name: dict[str, list[tuple[str, str]]] = {}
    by_ccn: dict[str, list[tuple[str, str]]] = {}
    existing_leis: set[str] = set()
    existing_rssds: set[str] = set()

    ids_path = base_tables.get("linked/entity-identifiers")
    orgs_path = base_tables.get("linked/organizations")
    redir_path = base_tables.get("linked/entity-redirects")
    if not ids_path or not Path(ids_path).is_file():
        return {}, {}, set(), set()

    scoped = any(
        c is not None
        for c in (candidate_leis, candidate_rssds, candidate_ccns, candidate_norm_names)
    )
    leis = {clean_text(x).upper() for x in (candidate_leis or ()) if clean_text(x)}
    rssds = {clean_text(x) for x in (candidate_rssds or ()) if clean_text(x)}
    ccns = {clean_text(x).upper() for x in (candidate_ccns or ()) if clean_text(x)}
    names = {clean_text(x) for x in (candidate_norm_names or ()) if clean_text(x)}
    if scoped and not (leis or rssds or ccns or names):
        return {}, {}, set(), set()

    non_merge_sql = ", ".join(f"'{s}'" for s in sorted(NON_MERGE_KEY_SYSTEMS))
    spill_dir: Path | None = None
    if scratch_dir is not None:
        safe_scratch = assert_safe_local_path(
            scratch_dir, label="cc_by_nc_sources.scratch_dir", require_dir=True
        )
        spill_dir = safe_scratch / "cc_by_nc_probe_spill"

    con = open_bounded_duckdb(
        temp_dir=spill_dir,
        memory_limit="640MB" if scoped else "2GB",
        threads=3,
    )
    try:
        register_parquet_view(con, "b_ids", Path(ids_path), reject_symlinks=True, require_file=True)
        id_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE b_ids").fetchall()}
        has_id_aud = "audience" in id_cols
        id_aud_filter = "AND i.audience = 'publishable'" if has_id_aud else ""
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

        has_orgs = bool(orgs_path and Path(orgs_path).is_file())
        if has_orgs:
            assert orgs_path is not None
            register_parquet_view(con, "b_orgs", Path(orgs_path), reject_symlinks=True, require_file=True)

        if scoped:
            # 1. Single semi-join over b_ids strictly for candidate (lei, fed_rssd, cms_ccn) keys.
            has_id_cands = bool(leis or rssds or ccns)
            if has_id_cands:
                cand_sys = (
                    ["lei"] * len(leis)
                    + ["fed_rssd"] * len(rssds)
                    + ["cms_ccn"] * len(ccns)
                )
                cand_val = sorted(leis) + sorted(rssds) + sorted(ccns)
                con.register(
                    "cand_ids",
                    pa.table(
                        {
                            "source_system": pa.array(cand_sys, type=pa.string()),
                            "source_identifier": pa.array(cand_val, type=pa.string()),
                        }
                    ),
                )
                id_aud_sel = "i.audience" if has_id_aud else "'publishable'"
                con.execute(
                    f"""
                    CREATE TEMP TABLE _id_hits AS
                    SELECT
                        {res_org} AS resolved_org_id,
                        i.source_system,
                        upper(i.source_identifier) AS norm_id,
                        i.source_identifier AS raw_id,
                        {id_aud_sel} AS id_audience
                    FROM b_ids AS i
                    {redir_join}
                    SEMI JOIN cand_ids AS ci
                      ON ci.source_system = i.source_system
                     AND ci.source_identifier = upper(i.source_identifier)
                    WHERE i.entity_kind = 'organization'
                      AND i.org_id IS NOT NULL
                    """
                )
                if has_orgs:
                    con.execute(
                        f"""
                        CREATE TEMP TABLE _id_hit_orgs AS
                        SELECT o.org_id, o.status
                        FROM b_orgs AS o
                        SEMI JOIN _id_hits AS h ON h.resolved_org_id = o.org_id
                        WHERE o.audience = 'publishable'
                          AND o.status IN ('active', 'inactive')
                          {not_superseded}
                        """
                    )
                    if leis or rssds:
                        cur = con.execute(
                            """
                            SELECT DISTINCT h.source_system, h.norm_id, h.raw_id
                            FROM _id_hits AS h
                            JOIN _id_hit_orgs AS ho ON ho.org_id = h.resolved_org_id
                            WHERE h.source_system IN ('lei', 'fed_rssd')
                              AND h.id_audience = 'publishable'
                            """
                        )
                        while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                            for ssys, norm_id, raw_id in batch:
                                if ssys == "lei" and norm_id:
                                    existing_leis.add(str(norm_id))
                                elif ssys == "fed_rssd" and raw_id:
                                    existing_rssds.add(str(raw_id))
                elif leis or rssds:
                    cur = con.execute(
                        """
                        SELECT DISTINCT source_system, norm_id, raw_id
                        FROM _id_hits
                        WHERE source_system IN ('lei', 'fed_rssd')
                          AND id_audience = 'publishable'
                        """
                    )
                    while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                        for ssys, norm_id, raw_id in batch:
                            if ssys == "lei" and norm_id:
                                existing_leis.add(str(norm_id))
                            elif ssys == "fed_rssd" and raw_id:
                                existing_rssds.add(str(raw_id))

            # 2. Pure semi-join over b_orgs strictly for candidate normalized legal names.
            if has_orgs and names:
                con.register(
                    "cand_names",
                    pa.table({"norm_name": pa.array(sorted(names), type=pa.string())}),
                )
                norm_expr = normalized_sql("o.canonical_name")
                con.execute(
                    f"""
                    CREATE TEMP TABLE _name_hits AS
                    SELECT o.org_id, {norm_expr} AS norm_name
                    FROM b_orgs AS o
                    SEMI JOIN cand_names AS cn ON cn.norm_name = {norm_expr}
                    WHERE o.status = 'active'
                      AND o.audience = 'publishable'
                      {not_superseded}
                    """
                )

            # 3. Fetch primary non-merge anchors ONLY for the tiny matched org_id union.
            if has_orgs and (names or ccns):
                prim_parts: list[str] = []
                if names:
                    prim_parts.append("SELECT DISTINCT org_id FROM _name_hits")
                if ccns:
                    prim_parts.append(
                        """
                        SELECT DISTINCT h.resolved_org_id AS org_id
                        FROM _id_hits AS h
                        JOIN _id_hit_orgs AS ho ON ho.org_id = h.resolved_org_id
                        WHERE h.source_system = 'cms_ccn' AND ho.status = 'active'
                        """
                    )
                con.execute(
                    "CREATE TEMP TABLE _need_prim_orgs AS " + " UNION ".join(prim_parts)
                )
                need_cnt = int(con.execute("SELECT COUNT(*) FROM _need_prim_orgs").fetchone()[0])
                if need_cnt > 0:
                    con.execute(
                        f"""
                        CREATE TEMP TABLE _matched_prims AS
                        SELECT
                            {res_org} AS resolved_org_id,
                            MIN(struct_pack(sys := i.source_system, id := i.source_identifier)) AS prim
                        FROM b_ids AS i
                        {redir_join}
                        SEMI JOIN _need_prim_orgs AS np ON np.org_id = {res_org}
                        WHERE i.entity_kind = 'organization'
                          AND i.is_primary = TRUE
                          AND i.org_id IS NOT NULL
                          AND i.source_system NOT IN ({non_merge_sql})
                        GROUP BY {res_org}
                        """
                    )
                    if names:
                        cur = con.execute(
                            """
                            SELECT nh.norm_name, mp.prim.sys, mp.prim.id
                            FROM _name_hits AS nh
                            JOIN _matched_prims AS mp ON mp.resolved_org_id = nh.org_id
                            """
                        )
                        while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                            for nn, ssys, sid in batch:
                                if nn and ssys and sid:
                                    by_norm_name.setdefault(str(nn), []).append((str(ssys), str(sid)))
                    if ccns:
                        cur = con.execute(
                            """
                            SELECT DISTINCT h.norm_id, mp.prim.sys, mp.prim.id
                            FROM _id_hits AS h
                            JOIN _id_hit_orgs AS ho ON ho.org_id = h.resolved_org_id
                            JOIN _matched_prims AS mp ON mp.resolved_org_id = h.resolved_org_id
                            WHERE h.source_system = 'cms_ccn' AND ho.status = 'active'
                            """
                        )
                        while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                            for ccn, ssys, sid in batch:
                                if ccn and ssys and sid:
                                    by_ccn.setdefault(str(ccn).upper(), []).append((str(ssys), str(sid)))
        else:
            prim_by_org: dict[str, tuple[str, str]] = {}
            if has_orgs:
                prim_sql = f"""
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
                      {not_superseded}
                    ORDER BY resolved_org_id, i.source_system, i.source_identifier
                """
            else:
                prim_sql = f"""
                    SELECT {res_org} AS resolved_org_id, i.source_system, i.source_identifier
                    FROM b_ids AS i
                    {redir_join}
                    WHERE i.entity_kind = 'organization'
                      AND i.is_primary = TRUE
                      AND i.org_id IS NOT NULL
                      AND i.source_system NOT IN ({non_merge_sql})
                    ORDER BY resolved_org_id, i.source_system, i.source_identifier
                """
            cur = con.execute(prim_sql)
            while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                for oid, ssys, sid in batch:
                    prim_by_org.setdefault(str(oid), (str(ssys), str(sid)))

            if has_orgs:
                anchor_sql = f"""
                    SELECT DISTINCT i.source_system, i.source_identifier
                    FROM b_ids AS i
                    {redir_join}
                    JOIN b_orgs AS o ON o.org_id = {res_org}
                    WHERE i.entity_kind = 'organization'
                      AND i.org_id IS NOT NULL
                      AND i.source_system IN ('lei', 'fed_rssd')
                      {id_aud_filter}
                      AND o.status IN ('active', 'inactive')
                      AND o.audience = 'publishable'
                      {not_superseded}
                """
            else:
                anchor_sql = f"""
                    SELECT DISTINCT i.source_system, i.source_identifier
                    FROM b_ids AS i
                    WHERE i.entity_kind = 'organization'
                      AND i.org_id IS NOT NULL
                      AND i.source_system IN ('lei', 'fed_rssd')
                      {id_aud_filter}
                """
            cur = con.execute(anchor_sql)
            while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                for ssys, sid in batch:
                    if not sid:
                        continue
                    if ssys == "lei":
                        existing_leis.add(str(sid).upper())
                    elif ssys == "fed_rssd":
                        existing_rssds.add(str(sid))

            if has_orgs:
                cur = con.execute(
                    f"""
                    SELECT {res_org} AS resolved_org_id, i.source_identifier
                    FROM b_ids AS i
                    {redir_join}
                    JOIN b_orgs AS o ON o.org_id = {res_org}
                    WHERE i.entity_kind = 'organization'
                      AND i.source_system = 'cms_ccn'
                      AND i.org_id IS NOT NULL
                      AND o.status = 'active'
                      AND o.audience = 'publishable'
                      {not_superseded}
                    """
                )
                while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                    for oid, ccn in batch:
                        prim = prim_by_org.get(str(oid))
                        if prim and ccn:
                            by_ccn.setdefault(str(ccn).upper(), []).append(prim)

                cur = con.execute(
                    f"""
                    SELECT o.org_id, o.canonical_name
                    FROM b_orgs AS o
                    WHERE o.status = 'active'
                      AND o.audience = 'publishable'
                      {not_superseded}
                    """
                )
                while batch := cur.fetchmany(_PARQUET_STREAM_BATCH_ROWS):
                    for oid, cname in batch:
                        prim = prim_by_org.get(str(oid))
                        if prim is None:
                            continue
                        nn = normalize_name(str(cname or ""))
                        if nn:
                            by_norm_name.setdefault(nn, []).append(prim)
    finally:
        con.close()

    unique_by_name = {k: v[0] for k, v in by_norm_name.items() if len(set(v)) == 1}
    unique_by_ccn = {k: v[0] for k, v in by_ccn.items() if len(set(v)) == 1}
    return unique_by_name, unique_by_ccn, existing_leis, existing_rssds


def _extract_os_identifiers(raw_ids: str) -> tuple[str | None, str | None]:
    """Extract validated (lei, opencorporates_id) from OpenSanctions semicolon-separated identifiers."""
    lei_val: str | None = None
    oc_val: str | None = None
    for tok in raw_ids.split(";"):
        t = clean_text(tok)
        if not t:
            continue
        tu = t.upper()
        if lei_val is None and _LEI_RE.fullmatch(tu):
            lei_val = tu
        elif oc_val is None and "/" in t and _OPENCORP_RE.fullmatch(t.lower()):
            oc_val = t.lower()
    return lei_val, oc_val


def _write_attribution_manifest(
    dest_path: Path,
    payload: Mapping[str, Any],
) -> None:
    """Atomically write ``cc_by_nc_attribution.json`` with fsync + symlink refusal."""
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    if dest_path.is_symlink():
        raise ValueError(f"Refusing symlink attribution target: {dest_path}")
    nonce = f"{os.getpid()}.{uuid4().hex[:10]}"
    tmp_path = dest_path.parent / f".{dest_path.name}.{nonce}.tmp"
    if tmp_path.is_symlink():
        raise ValueError(f"Refusing symlink temp attribution target: {tmp_path}")
    raw = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    try:
        with tmp_path.open("wb") as fh:
            fh.write(raw)
            fh.flush()
            os.fsync(fh.fileno())
        if dest_path.is_symlink():
            raise ValueError(f"Refusing symlink attribution target: {dest_path}")
        os.replace(tmp_path, dest_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


@dataclass(frozen=True, slots=True)
class CcByNcPublicConnector:
    """Owner-approved (``ss-k7uc``) public CC-BY-NC 4.0 / CC-BY-NC-SA 4.0 attribution connector."""

    name: str = "cc_by_nc_sources"
    version: str = "3c.1.2"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "hybrid"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Owner-approved (ss-k7uc, 2026-12-25) non-commercial CC-BY-NC 4.0 / CC-BY-NC-SA 4.0 "
                "public attribution connector (OpenSanctions orgs, DDG Tracker Radar, UVA/Duke, "
                "Philly Fed HMDA, Kim 2026 PE Hospitals); attaches explicit license & attribution "
                "metadata in every locator and cc_by_nc_attribution.json; strips all personal PII "
                "and birth dates; refuses enclave-only datasets and unverified mirrors."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-k7uc",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3c/cc-by-nc-sources.md",
            original_path="lane_g5_nonprofits_validation/local_validation/opensanctions/targets.simple.csv.gz",
            original_sha256="3d25ccc5d3c1f2edf396172d72a614c55baf5b092cd93e30aa76c3d868dbdb69",
            locator_or_page="opensanctions + ddg_tracker_radar + uva_duke + philly_fed_hmda + kim_2026#bounded-sample",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3c/images/04_cc_by_nc_sources_raw.png",
            sample_limits=(
                "Bounded raw visual review verifying OpenSanctions LegalEntity human-name bleed, "
                "DDG Tracker Radar JSONL corporate properties, UVA/Duke CSV, Philly Fed HMDA LEI/EIN/RSSD "
                "sheet, and Kim 2026 PE Hospital CCN deals."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#cc-by-nc-public-sources"
    identifier_systems: tuple[str, ...] = (
        "federal_agencies",
        "lei",
        "opencorporates_id",
        "fed_rssd",
        "ein",
        "cms_ccn",
        "cms_pac_id",
        "sam",
        "sec",
    )
    relationship_types: tuple[str, ...] = ("enforcement_action_against",)
    asserters: tuple[str, ...] = (CC_BY_NC_ENFORCEMENT_ASSERTER,)

    CACHE_KEY_EXCLUDED_CONFIG_FIELDS: ClassVar[tuple[str, ...]] = ("attribution_export_dir",)

    attribution_export_dir: Path | None = None
    max_rows_per_pin: int | None = None

    def __post_init__(self) -> None:
        if self.attribution_export_dir is not None:
            validated = _validate_local_dir(self.attribution_export_dir, label="attribution_export_dir")
            object.__setattr__(self, "attribution_export_dir", validated)

    def external_sidecar_targets(self) -> tuple[Path, ...]:
        """Declare verified external attribution manifest for ``connector_engine`` phase-cache checks."""
        if self.attribution_export_dir is None:
            return ()
        return (self.attribution_export_dir / CC_BY_NC_ATTRIBUTION_FILENAME,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract attributed CC-BY-NC records, write ``cc_by_nc_attribution.json``, and enforce PII/enclave walls."""
        if not ctx.input_pins:
            raise ValueError("CcByNcPublicConnector requires at least one verified CC-BY-NC pin in ctx.input_pins")

        resolved_pins: list[tuple[str, str, ConnectorInputPin]] = []
        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            src_key = _detect_cc_by_nc_source(pin_key, pin)
            verify_input_pin(pin)
            resolved_pins.append((pin_key, src_key, pin))

        cand_leis, cand_rssds, cand_ccns, cand_norm_names = _collect_candidate_keys(
            resolved_pins, max_rows_per_pin=self.max_rows_per_pin
        )
        unique_by_name, unique_by_ccn, existing_leis, existing_rssds = _probe_base_lookup(
            ctx.base_tables,
            candidate_leis=cand_leis,
            candidate_rssds=cand_rssds,
            candidate_ccns=cand_ccns,
            candidate_norm_names=cand_norm_names,
            scratch_dir=ctx.scratch_dir,
        )

        # Canonically keyed by (anchor_system, anchor_identifier) across ALL sub-sources
        # so OpenSanctions and Philly Fed HMDA NEVER emit conflicting entity_obs for the same anchor.
        obs_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        minted_anchors: set[tuple[str, str]] = set()
        id_claims: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        rel_agg: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
        label_claims: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        used_pins: list[ConnectorInputPin] = []
        check_dates = {ctx.as_of}

        def _register_minted_obs(
            *,
            anchor_sys: str,
            anchor_id: str,
            canonical_name: str,
            role_or_kind: str,
            country: str | None,
            vfrom: date,
            pin_sha: str,
            ev_locator: str,
        ) -> None:
            key = (anchor_sys, anchor_id)
            existing_obs = obs_by_key.get(key)
            if existing_obs is None:
                obs_by_key[key] = {
                    "obs_key": f"ccbync:{anchor_sys}:{anchor_id}",
                    "entity_kind": "organization",
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "canonical_name": canonical_name,
                    "normalized_name": normalize_name(canonical_name) or canonical_name.lower(),
                    "role_or_kind": role_or_kind,
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": None,
                    "country": country,
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin_sha,
                    "evidence_locator": ev_locator,
                }
                minted_anchors.add(key)
                return
            alt_name = canonical_name.strip()
            cur_name = str(existing_obs["canonical_name"]).strip()
            if alt_name and alt_name != cur_name:
                label_claims.setdefault(
                    (anchor_sys, anchor_id, "alias", alt_name),
                    {
                        "entity_kind": "organization",
                        "anchor_system": anchor_sys,
                        "anchor_identifier": anchor_id,
                        "label_kind": "alias",
                        "label": alt_name,
                        "tenure": 0,
                        "valid_from": vfrom,
                        "valid_through": None,
                        "source_sha256": pin_sha,
                    },
                )

        attribution_sources: list[dict[str, Any]] = []
        ddg_domain_records: list[dict[str, Any]] = []
        kim_deal_records: list[dict[str, Any]] = []

        for pin_key, src_key, pin in resolved_pins:
            used_pins.append(pin)
            lic = CC_BY_NC_SOURCE_CATALOG[src_key]
            listed_on = capture_day(pin.observed_at)
            check_dates.add(listed_on)
            rows_read = 0
            rows_emitted = 0
            rows_dropped_privacy = 0

            # ------------------------------------------------------------------
            # 1. OpenSanctions Default (CC-BY-NC 4.0) — Orgs ONLY, 0 Person leaks!
            # ------------------------------------------------------------------
            if src_key == "opensanctions_targets":
                for row_loc, row in _iter_tabular_rows(Path(pin.path), max_rows=self.max_rows_per_pin):
                    rows_read += 1
                    ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                    schema_val = clean_text(ci.get("schema"))
                    if schema_val not in _OS_ALLOWED_ORG_SCHEMAS:
                        rows_dropped_privacy += 1
                        continue
                    # Drop ANY row with populated birth_date or inmate address marker (catches LegalEntity humans!)
                    if clean_text(ci.get("birth_date")):
                        rows_dropped_privacy += 1
                        continue
                    raw_addr = clean_text(ci.get("addresses"))
                    if _INMATE_RE.search(raw_addr):
                        rows_dropped_privacy += 1
                        continue
                    name = _scrub_pii(ci.get("name"), max_len=180)
                    if not name:
                        rows_dropped_privacy += 1
                        continue
                    strict_flag = schema_val == "LegalEntity"
                    if not _is_verified_org_name(name, strict_for_legal_entity=strict_flag):
                        rows_dropped_privacy += 1
                        continue

                    os_id = _scrub_pii(ci.get("id"), max_len=120)
                    lei, oc_id = _extract_os_identifiers(clean_text(ci.get("identifiers")))
                    sanctions_txt = _scrub_pii(ci.get("sanctions"), max_len=120)
                    prog_ids = _scrub_pii(ci.get("program_ids"), max_len=100)
                    first_seen = parse_iso_date(ci.get("first_seen"), min_year=1900, max_date=listed_on)
                    vfrom = first_seen or ctx.as_of

                    base_loc_payload = {
                        "attribution": lic.attribution,
                        "license": lic.license,
                        "non_commercial": True,
                        "os_id": os_id,
                        "publisher": lic.publisher,
                        "row": row_loc,
                        "schema": schema_val,
                        "source_url": lic.source_url,
                    }
                    nc_locator = f"cc-by-nc:opensanctions_targets@sha256:{pin.sha256}#{compact_json(base_loc_payload)}"

                    anchor_sys: str | None = None
                    anchor_id: str | None = None
                    if lei is not None:
                        lei_in_base = lei in existing_leis
                        if ctx.allow_tier2_mint and not lei_in_base:
                            _register_minted_obs(
                                anchor_sys="lei",
                                anchor_id=lei,
                                canonical_name=name,
                                role_or_kind="sanctioned_or_watched_organization",
                                country=None,
                                vfrom=vfrom,
                                pin_sha=pin.sha256,
                                ev_locator=nc_locator,
                            )
                        if lei_in_base or ("lei", lei) in minted_anchors:
                            anchor_sys, anchor_id = "lei", lei
                            if oc_id is not None:
                                id_claims.setdefault(
                                    ("lei", lei, "opencorporates_id", oc_id),
                                    {
                                        "entity_kind": "organization",
                                        "anchor_system": "lei",
                                        "anchor_identifier": lei,
                                        "source_system": "opencorporates_id",
                                        "source_identifier": oc_id,
                                        "is_primary": False,
                                        "valid_from": vfrom,
                                        "valid_through": None,
                                        "audience": "publishable",
                                        "evidence_grade": "E3",
                                        "method_version": CC_BY_NC_METHOD_VERSION,
                                        "source_sha256": pin.sha256,
                                        "evidence_locator": nc_locator,
                                    },
                                )

                    if sanctions_txt or prog_ids:
                        if anchor_sys is not None and anchor_id is not None:
                            obj_sys, obj_id, obj_mention = anchor_sys, anchor_id, None
                        else:
                            obj_sys = "org_mention"
                            obj_id = mention_identifier("ccbync-os", name)
                            obj_mention = name
                        # Subject regulator: US programs -> OFAC/BIS; otherwise OpenSanctions authority mention
                        if "US-OFAC" in prog_ids.upper() or "US-GLOMAG" in prog_ids.upper() or "US-TERR" in prog_ids.upper():
                            subj_sys, subj_id, subj_mention = "federal_agencies", "foreign-assets-control-office", None
                        elif "US-BIS" in prog_ids.upper():
                            subj_sys, subj_id, subj_mention = "federal_agencies", "industry-and-security-bureau", None
                        else:
                            subj_label = f"OpenSanctions Sanctions Authority ({prog_ids or 'International'})"
                            subj_sys = "org_mention"
                            subj_id = mention_identifier("ccbync-os-auth", subj_label)
                            subj_mention = subj_label

                        # First seen is itself a listing date, never a sanction date.
                        vfrom = first_seen or listed_on
                        base_loc_payload["date_basis"] = "listed_as_of"
                        base_loc_payload["date_field"] = "first_seen" if first_seen else "observed_at"
                        enf_loc = (
                            f"agency-enforcement:agency_enforcement_actions@sha256:{pin.sha256}"
                            f"#{compact_json(base_loc_payload)}"
                        )
                        ep_key = (subj_sys, subj_id, obj_sys, obj_id, vfrom)
                        if ep_key not in rel_agg:
                            rel_agg[ep_key] = {
                                "relationship_type": "enforcement_action_against",
                                "subject_kind": "organization",
                                "subject_system": subj_sys,
                                "subject_identifier": subj_id,
                                "subject_mention_text": subj_mention,
                                "object_kind": "organization",
                                "object_system": obj_sys,
                                "object_identifier": obj_id,
                                "object_mention_text": obj_mention,
                                "valid_from": vfrom,
                                "valid_through": None,
                                "validity_basis": "snapshot",
                                "first_observed_on": min(vfrom, ctx.as_of),
                                "last_observed_on": min(vfrom, ctx.as_of),
                                "observation_count": 1,
                                "role_detail": f"source=opensanctions;license=CC-BY-NC-4.0;date_basis=listed_as_of;programs={prog_ids or 'sanctions'}",
                                "asserted_by": CC_BY_NC_ENFORCEMENT_ASSERTER,
                                "method_version": CC_BY_NC_METHOD_VERSION,
                                "evidence_locator": enf_loc,
                                "assertion_basis": (
                                    "publisher_stated_name_endpoint"
                                    if (subj_sys == "org_mention" or obj_sys == "org_mention")
                                    else "publisher_stated"
                                ),
                                "audience": "publishable",
                                "source_sha256": pin.sha256,
                            }
                        else:
                            rel_agg[ep_key]["observation_count"] += 1
                        rows_emitted += 1

            # ------------------------------------------------------------------
            # 2. DuckDuckGo Tracker Radar (CC-BY-NC-SA 4.0)
            # ------------------------------------------------------------------
            elif src_key == "ddg_tracker_radar":
                for row_loc, obj in _iter_tabular_rows(Path(pin.path), max_rows=self.max_rows_per_pin):
                    rows_read += 1
                    name = _scrub_pii(obj.get("name"), max_len=180)
                    display_name = _scrub_pii(obj.get("displayName"), max_len=180)
                    raw_props = obj.get("properties")
                    if not name or not _is_verified_org_name(name, strict_for_legal_entity=True):
                        rows_dropped_privacy += 1
                        continue
                    domains: list[str] = []
                    if isinstance(raw_props, list):
                        for d in raw_props:
                            ds = clean_text(d).lower()
                            if _DOMAIN_RE.fullmatch(ds):
                                domains.append(ds)
                    if not domains:
                        continue
                    ddg_domain_records.append(
                        {
                            "entity_name": name,
                            "display_name": display_name or name,
                            "property_count": len(domains),
                            "sample_domains": sorted(set(domains))[:10],
                            "license": lic.license,
                            "attribution": lic.attribution,
                        }
                    )
                    # Corroborate onto existing publishable base org via exact normalized legal name.
                    base_anchor = unique_by_name.get(normalize_name(name))
                    if base_anchor is not None:
                        anc_sys, anc_id = base_anchor
                        if display_name and normalize_name(display_name) != normalize_name(name):
                            label_claims.setdefault(
                                (anc_sys, anc_id, "alias", display_name),
                                {
                                    "entity_kind": "organization",
                                    "anchor_system": anc_sys,
                                    "anchor_identifier": anc_id,
                                    "label_kind": "alias",
                                    "label": display_name,
                                    "tenure": 0,
                                    "valid_from": ctx.as_of,
                                    "valid_through": None,
                                    "source_sha256": pin.sha256,
                                },
                            )
                        for dom in sorted(set(domains))[:5]:
                            label_claims.setdefault(
                                (anc_sys, anc_id, "matching_alias", dom),
                                {
                                    "entity_kind": "organization",
                                    "anchor_system": anc_sys,
                                    "anchor_identifier": anc_id,
                                    "label_kind": "matching_alias",
                                    "label": dom,
                                    "tenure": 0,
                                    "valid_from": ctx.as_of,
                                    "valid_through": None,
                                    "source_sha256": pin.sha256,
                                },
                            )
                    rows_emitted += 1

            # ------------------------------------------------------------------
            # 3. UVA/Duke Corporate Prosecution Registry (CC-BY-NC 4.0)
            # ------------------------------------------------------------------
            elif src_key == "uva_duke_prosecutions":
                for row_loc, row in _iter_tabular_rows(Path(pin.path), max_rows=self.max_rows_per_pin):
                    rows_read += 1
                    ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                    company = _scrub_pii(ci.get("company"), max_len=180)
                    if not company or not _is_verified_org_name(company, strict_for_legal_entity=False):
                        rows_dropped_privacy += 1
                        continue
                    disp = _scrub_pii(ci.get("disposition_type"), max_len=40) or "prosecution"
                    crime = _scrub_pii(ci.get("primary_crime_code"), max_len=80)
                    case_id = _scrub_pii(ci.get("case_id"), max_len=60)
                    vfrom, uva_vbasis, date_evidence = enforcement_date(
                        ci, ("date", "judgment_date", "plea_date", "filing_date"), listed_on, min_year=1950
                    )
                    base_anchor = unique_by_name.get(normalize_name(company))
                    if base_anchor is not None and base_anchor[0] in {"sam", "sec", "lei", "fdic_cert", "fed_rssd", "state_charter"}:
                        obj_sys, obj_id, obj_mention = base_anchor[0], base_anchor[1], None
                    else:
                        obj_sys = "org_mention"
                        obj_id = mention_identifier("ccbync-uvaduke", company)
                        obj_mention = company
                    loc_payload = {
                        "attribution": lic.attribution,
                        **date_evidence,
                        "case_id": case_id,
                        "disposition": disp,
                        "license": lic.license,
                        "non_commercial": True,
                        "publisher": lic.publisher,
                        "row": row_loc,
                        "source_url": lic.source_url,
                    }
                    ev_loc = (
                        f"agency-enforcement:agency_enforcement_actions@sha256:{pin.sha256}"
                        f"#{compact_json(loc_payload)}"
                    )
                    ep_key = ("federal_agencies", "justice-department", obj_sys, obj_id, vfrom)
                    if ep_key not in rel_agg:
                        rel_agg[ep_key] = {
                            "relationship_type": "enforcement_action_against",
                            "subject_kind": "organization",
                            "subject_system": "federal_agencies",
                            "subject_identifier": "justice-department",
                            "subject_mention_text": None,
                            "object_kind": "organization",
                            "object_system": obj_sys,
                            "object_identifier": obj_id,
                            "object_mention_text": obj_mention,
                            "valid_from": vfrom,
                            "valid_through": None,
                            "validity_basis": uva_vbasis,
                            "first_observed_on": min(vfrom, ctx.as_of),
                            "last_observed_on": min(vfrom, ctx.as_of),
                            "observation_count": 1,
                            "role_detail": f"source=uva_duke;license=CC-BY-NC-4.0;disposition={disp}" + (
                                f";crime={crime}" if crime else ""
                            ) + (";date_basis=listed_as_of" if uva_vbasis == "snapshot" else ""),
                            "asserted_by": CC_BY_NC_ENFORCEMENT_ASSERTER,
                            "method_version": CC_BY_NC_METHOD_VERSION,
                            "evidence_locator": ev_loc,
                            "assertion_basis": (
                                "publisher_stated_name_endpoint" if obj_sys == "org_mention" else "publisher_stated"
                            ),
                            "audience": "publishable",
                            "source_sha256": pin.sha256,
                        }
                    else:
                        rel_agg[ep_key]["observation_count"] += 1
                    rows_emitted += 1

            # ------------------------------------------------------------------
            # 4. Philadelphia Fed HMDA Crosswalk (CC-BY-NC 4.0) — LEI + RSSD + secondary EIN (NEVER EIN anchor!)
            # ------------------------------------------------------------------
            elif src_key == "philly_fed_hmda":
                for row_loc, row in _iter_tabular_rows(Path(pin.path), max_rows=self.max_rows_per_pin):
                    rows_read += 1
                    ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                    lei = clean_text(ci.get("lei")).upper()
                    rssd_raw = re.sub(r"\.0+$", "", clean_text(ci.get("rssd")))
                    ein_digits = re.sub(r"\D+", "", clean_text(ci.get("taxid") or ci.get("ein")))
                    name = _scrub_pii(ci.get("namet") or ci.get("namer"), max_len=180)
                    short_name = _scrub_pii(ci.get("namer"), max_len=180)
                    yr_raw = re.sub(r"\.0+$", "", clean_text(ci.get("year")))
                    vfrom = date(int(yr_raw), 1, 1) if re.fullmatch(r"(?:19|20)\d{2}", yr_raw) else ctx.as_of

                    valid_lei = lei if _LEI_RE.fullmatch(lei) else None
                    valid_rssd = rssd_raw if _FED_RSSD_RE.fullmatch(rssd_raw) else None
                    valid_ein = (
                        ein_digits
                        if _EIN_RE.fullmatch(ein_digits) and ein_digits not in _PLACEHOLDER_EINS
                        else None
                    )
                    if not name or (valid_lei is None and valid_rssd is None):
                        continue
                    anchor_sys = "lei" if valid_lei is not None else "fed_rssd"
                    anchor_id = valid_lei if valid_lei is not None else valid_rssd
                    assert anchor_id is not None

                    loc_payload = {
                        "attribution": lic.attribution,
                        "license": lic.license,
                        "non_commercial": True,
                        "publisher": lic.publisher,
                        "row": row_loc,
                        "source_url": lic.source_url,
                        "year": yr_raw,
                    }
                    ev_loc = f"cc-by-nc:philly_fed_hmda@sha256:{pin.sha256}#{compact_json(loc_payload)}"

                    anchor_in_base = (
                        (anchor_sys == "lei" and anchor_id in existing_leis)
                        or (anchor_sys == "fed_rssd" and anchor_id in existing_rssds)
                    )
                    if ctx.allow_tier2_mint and not anchor_in_base:
                        _register_minted_obs(
                            anchor_sys=anchor_sys,
                            anchor_id=anchor_id,
                            canonical_name=name,
                            role_or_kind="hmda_reporting_lender",
                            country="US",
                            vfrom=vfrom,
                            pin_sha=pin.sha256,
                            ev_locator=ev_loc,
                        )

                    if not (anchor_in_base or (anchor_sys, anchor_id) in minted_anchors):
                        continue

                    if valid_lei is not None and valid_rssd is not None:
                        id_claims.setdefault(
                            ("lei", valid_lei, "fed_rssd", valid_rssd),
                            {
                                "entity_kind": "organization",
                                "anchor_system": "lei",
                                "anchor_identifier": valid_lei,
                                "source_system": "fed_rssd",
                                "source_identifier": valid_rssd,
                                "is_primary": False,
                                "valid_from": vfrom,
                                "valid_through": None,
                                "audience": "publishable",
                                "evidence_grade": "E2",
                                "method_version": CC_BY_NC_METHOD_VERSION,
                                "source_sha256": pin.sha256,
                                "evidence_locator": ev_loc,
                            },
                        )
                    # EIN strictly secondary (is_primary=False, NEVER merge key!)
                    if valid_ein is not None:
                        id_claims.setdefault(
                            (anchor_sys, anchor_id, "ein", valid_ein),
                            {
                                "entity_kind": "organization",
                                "anchor_system": anchor_sys,
                                "anchor_identifier": anchor_id,
                                "source_system": "ein",
                                "source_identifier": valid_ein,
                                "is_primary": False,
                                "valid_from": vfrom,
                                "valid_through": None,
                                "audience": "publishable",
                                "evidence_grade": "E2",
                                "method_version": CC_BY_NC_METHOD_VERSION,
                                "source_sha256": pin.sha256,
                                "evidence_locator": ev_loc,
                            },
                        )
                    if short_name and normalize_name(short_name) != normalize_name(name):
                        label_claims.setdefault(
                            (anchor_sys, anchor_id, "short", short_name),
                            {
                                "entity_kind": "organization",
                                "anchor_system": anchor_sys,
                                "anchor_identifier": anchor_id,
                                "label_kind": "short",
                                "label": short_name,
                                "tenure": 0,
                                "valid_from": vfrom,
                                "valid_through": None,
                                "source_sha256": pin.sha256,
                            },
                        )
                    rows_emitted += 1

            # ------------------------------------------------------------------
            # 5. Kim et al. (2026) PE Hospital Deals (CC-BY-NC 4.0)
            # ------------------------------------------------------------------
            elif src_key == "kim_2026_pe_hospitals":
                for row_loc, row in _iter_tabular_rows(Path(pin.path), max_rows=self.max_rows_per_pin):
                    rows_read += 1
                    ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                    raw_ccn = re.sub(r"\.0+$", "", clean_text(ci.get("hospital_cms_id") or ci.get("cms_ccn"))).upper()
                    if raw_ccn.isdigit() and len(raw_ccn) < 6:
                        raw_ccn = raw_ccn.zfill(6)
                    hosp_name = _scrub_pii(ci.get("hospital_name"), max_len=180)
                    sys_name = _scrub_pii(ci.get("system_name"), max_len=180)
                    deal_id = clean_text(ci.get("deal_id"))
                    deal_type = clean_text(ci.get("deal_type"))
                    deal_year = re.sub(r"\.0+$", "", clean_text(ci.get("deal_year")))
                    if not _CMS_CCN_RE.fullmatch(raw_ccn) or not hosp_name:
                        continue
                    vfrom = (
                        parse_iso_date(ci.get("deal_closing_date") or ci.get("deal_announcement_date"), min_year=1950, max_year=2100)
                        or (date(int(deal_year), 1, 1) if re.fullmatch(r"(?:19|20)\d{2}", deal_year) else ctx.as_of)
                    )
                    kim_deal_records.append(
                        {
                            "cms_ccn": raw_ccn,
                            "hospital_name": hosp_name,
                            "system_name": sys_name,
                            "deal_id": deal_id,
                            "deal_type": deal_type,
                            "deal_year": deal_year,
                            "license": lic.license,
                            "attribution": lic.attribution,
                        }
                    )
                    base_anchor = unique_by_ccn.get(raw_ccn)
                    if base_anchor is not None and sys_name:
                        anc_sys, anc_id = base_anchor
                        label_claims.setdefault(
                            (anc_sys, anc_id, "alias", f"{hosp_name} ({sys_name})"),
                            {
                                "entity_kind": "organization",
                                "anchor_system": anc_sys,
                                "anchor_identifier": anc_id,
                                "label_kind": "alias",
                                "label": f"{hosp_name} ({sys_name})",
                                "tenure": 0,
                                "valid_from": vfrom,
                                "valid_through": None,
                                "source_sha256": pin.sha256,
                            },
                        )
                    rows_emitted += 1

            attribution_sources.append(
                {
                    "pin_key": pin_key,
                    "source_key": src_key,
                    "license": lic.license,
                    "publisher": lic.publisher,
                    "source_url": lic.source_url,
                    "attribution": lic.attribution,
                    "non_commercial_notice": lic.non_commercial_notice,
                    "source_sha256": pin.sha256,
                    "rows_read": rows_read,
                    "rows_emitted": rows_emitted,
                    "rows_dropped_privacy": rows_dropped_privacy,
                }
            )

        obs_rows = [obs_by_key[k] for k in sorted(obs_by_key)]
        id_rows = [id_claims[k] for k in sorted(id_claims)]
        rel_rows = [rel_agg[k] for k in sorted(rel_agg)]
        lbl_rows = [label_claims[k] for k in sorted(label_claims)]

        # Final fail-closed PII + attribution presence check across ALL emitted text fields.
        for tbl_label, rows_list, text_cols, require_attr_col in (
            ("entity_obs", obs_rows, ("canonical_name", "evidence_locator"), "evidence_locator"),
            ("id_claim", id_rows, ("evidence_locator",), "evidence_locator"),
            (
                "rel_claim",
                rel_rows,
                ("subject_mention_text", "object_mention_text", "role_detail", "evidence_locator"),
                "evidence_locator",
            ),
            ("label_claim", lbl_rows, ("label",), None),
        ):
            for r in rows_list:
                for col_name in text_cols:
                    val = str(r.get(col_name) or "")
                    if val and (_EMAIL_RE.search(val) or _PHONE_RE.search(val) or _SSN_RE.search(val)):
                        raise StatutoryWallViolationError(
                            f"Personal contact PII leaked into {self.name}.{tbl_label}.{col_name}: {val!r}"
                        )
                if require_attr_col is not None:
                    loc = str(r.get(require_attr_col) or "")
                    if '"license":' not in loc or '"attribution":' not in loc:
                        raise ValueError(
                            f"Missing mandatory CC-BY-NC license/attribution metadata in {self.name}.{tbl_label}: {loc!r}"
                        )

        rel_claim = table_from_rows(rel_rows, REL_CLAIM_SCHEMA)
        check_enforcement_dates(rel_claim, check_dates)

        # Write cc_by_nc_attribution.json atomically.
        attribution_doc: dict[str, Any] = {
            "schema_version": CC_BY_NC_ATTRIBUTION_SCHEMA_VERSION,
            "connector": self.name,
            "method_version": CC_BY_NC_METHOD_VERSION,
            "as_of": ctx.as_of.isoformat(),
            "policy_decision": "ss-k7uc (2026-12-25): verified CC-BY-NC 4.0 / CC-BY-NC-SA 4.0 public inclusion with mandatory attribution",
            "non_commercial_license_notice": NON_COMMERCIAL_LICENSE_NOTICE,
            "sources": attribution_sources,
            "ddg_tracker_radar_entities_count": len(ddg_domain_records),
            "ddg_tracker_radar_sample": ddg_domain_records[:50],
            "kim_2026_pe_deals_count": len(kim_deal_records),
            "kim_2026_pe_deals_sample": kim_deal_records[:50],
        }
        dest_dir = self.attribution_export_dir if self.attribution_export_dir is not None else ctx.scratch_dir
        _write_attribution_manifest(dest_dir / CC_BY_NC_ATTRIBUTION_FILENAME, attribution_doc)

        output = ConnectorOutput(
            entity_obs=table_from_rows(obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=table_from_rows(id_rows, ID_CLAIM_SCHEMA),
            rel_claim=rel_claim,
            label_claim=table_from_rows(lbl_rows, LABEL_CLAIM_SCHEMA),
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
    "CC_BY_NC_ATTRIBUTION_FILENAME",
    "CC_BY_NC_ATTRIBUTION_SCHEMA_VERSION",
    "CC_BY_NC_ENFORCEMENT_ASSERTER",
    "CC_BY_NC_METHOD_VERSION",
    "CC_BY_NC_SOURCE_CATALOG",
    "NON_COMMERCIAL_LICENSE_NOTICE",
    "CcByNcPublicConnector",
    "CcByNcSourceLicense",
    "EnclaveOrUnverifiedSourceRefusedError",
]
