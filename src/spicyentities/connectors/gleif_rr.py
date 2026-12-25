"""Declarative Wave 3B connector for GLEIF Golden Copy RR-CDF + 5 Crosswalks.

Enforces all three GLEIF Level 2 admission conditions (``evaluation/gleif-profile.md``)
plus Kill-List #6 composite registration-authority namespacing and crosswalk guards:

1. **Condition 1 (Endpoint Qualification, Fund & Status Hygiene):**
   - Excludes funds matching ``gleif_profile.py`` (``EntityCategory == 'FUND'``, child of
     ``IS_SUBFUND_OF`` / ``IS_FEEDER_TO`` / ``IS_FUND-MANAGED_BY``, or registry ID matching
     ``^S[0-9]{9}$|^805-[0-9]{10}$``).
   - Admits live active/ISSUED non-fund LEIs involved in valid corroborated accounting
     consolidations onto existing active ``base`` LEIs or as Tier-2 ``ref_org``
     (``mint_tier='tier2_ref'``, ``role_or_kind='gleif_legal_entity'``). Never recovers an
     ID from a parent alone.
   - Keeps non-US / consolidation-only ``LAPSED`` LEIs strictly as date-bounded historical
     evidence (``valid_through = last_update_date``, ``audience='internal_evidence_only'``).
     Active US legal entities (``entity_status='ACTIVE'``) with valid US state-SOS
     ``gleif_ra_entity`` may mint as Tier-2 ``gleif_legal_entity`` (``mint_us_ra_entities=True``)
     even when LEI renewal ``registration_status='LAPSED'`` so GLEIF <-> state-charter bridging
     covers all active US RA LEIs without leaking lapsed LEIs into L4 consolidation edges.
   - Holds ``RETIRED``, ``MERGED``, ``DUPLICATE``, ``ANNULLED``, and ``TRANSFERRED`` LEIs
     in ``review_queue`` (``gleif-status-held``), keyed cleanly on ``org_mention`` with zero
     ``open_held_keys`` collision.
   - **ZERO parents from ``repex``** (``guard:gleif-no-repex-edges``): reporting exceptions
     are strictly read-only audit records and never emit relationship edges.

2. **Condition 2 (Distinct Predicates & Corroboration Tiering):**
   - Emits distinct predicates ``gleif_direct_parent`` (``IS_DIRECTLY_CONSOLIDATED_BY``)
     and ``gleif_ultimate_parent`` (``IS_ULTIMATELY_CONSOLIDATED_BY``), never merged into
     SAM ``ultimate_parent``.
   - ``ACCOUNTS_FILING`` + ``FULLY_CORROBORATED`` + ``PUBLISHED`` + ``ACTIVE`` (with live
     non-fund endpoints in period) -> ``audience='publishable'``; all other non-fund
     consolidations -> ``audience='internal_evidence_only'`` + ``review_queue``
     (``gleif-uncorroborated-parent-held``, keyed on ``org_mention`` with zero
     ``open_held_keys`` collision).

3. **Condition 3 (Period Separation & Tarjan SCC Cycle Rejection):**
   - Derives ``valid_from`` / ``valid_through`` strictly from ``RELATIONSHIP_PERIOD`` while
     keeping ``ACCOUNTING_PERIOD`` and ``DOCUMENT_FILING_PERIOD`` separated in
     ``evidence_locator`` JSON.
   - Runs iterative Tarjan SCC over candidate parent edges (jointly with base parent edges
     when available), quarantining intra-SCC cycles to ``review_queue``
     (``gleif-parent-cycle-held``) while preserving acyclic inter-SCC bridges.

4. **Kill #6 & 5 Crosswalks:**
   - Emits ``gleif_ra_entity`` ALWAYS as composite ``<ra_code>|<jurisdiction>|<native_id>``
     (excluding sentinel ``RA888888``/``RA999999``).
   - Crosswalks to ``fdic_cert`` ONLY when ``ra_code == 'RA000744'`` (FDIC — empirically
     verified against live 2026-12-04 ``lei2`` and ``connectors/banks.py``; strictly
     refusing SEC EDGAR ``RA000665``, Colorado ``RA000599``, Illinois ``RA000608``,
     Delaware ``RA000602``, NCUA ``RA000745``, and OCC ``RA000792``) AND FDIC issuer
     cross-check (normalized bank name + HQ state + active charter) passes.
   - Emits ``bic`` and ``mic`` secondary ``id_claim`` rows on admitted LEIs; keeps
     ``isin-lei`` strictly out of org identity claims; respects ``export_tier`` on
     OpenCorporates ``oc-lei`` (zero public-clean ODbL leakage).
"""

from __future__ import annotations

import csv
import io
import json
import re
import zipfile
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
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
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors.ror_rels import tarjan_scc_cycle_map
from spicyentities.names import normalize_name

GLEIF_RR_METHOD_VERSION = "gleif-rr-connector@1.0"
GLEIF_ACTOR = "connector:gleif_rr"

# Empirically verified against live 2026-12-04 GLEIF Golden Copy lei2 + connectors/banks.py:57
FDIC_GLEIF_RA_CODE = "RA000744"
SEC_EDGAR_GLEIF_RA_CODE = "RA000665"
SENTINEL_RA_CODES: frozenset[str] = frozenset({"RA888888", "RA999999"})

HELD_REGISTRATION_STATUSES: frozenset[str] = frozenset(
    {
        "RETIRED",
        "MERGED",
        "DUPLICATE",
        "ANNULLED",
        "TRANSFERRED",
    }
)
FUND_RELATIONSHIP_TYPES: frozenset[str] = frozenset(
    {
        "IS_SUBFUND_OF",
        "IS_FEEDER_TO",
        "IS_FUND-MANAGED_BY",
    }
)
PREDICATE_BY_RR_TYPE: Mapping[str, str] = {
    "IS_DIRECTLY_CONSOLIDATED_BY": "gleif_direct_parent",
    "IS_ULTIMATELY_CONSOLIDATED_BY": "gleif_ultimate_parent",
}
PREDICATE_BY_FUND_RR_TYPE: Mapping[str, str] = {
    "IS_FUND-MANAGED_BY": "gleif_fund_managed_by",
    "IS_SUBFUND_OF": "gleif_subfund_of",
}
OFFICIAL_CORROBORATED_DOCS: frozenset[str] = frozenset(
    {
        "ACCOUNTS_FILING",
        "SUPPORTING_DOCUMENTS",
        "OTHER_OFFICIAL_DOCUMENTS",
        "REGULATORY_FILING",
    }
)

RULING_STATUS_HELD = "gleif-status-held"
RULING_UNCORROBORATED_HELD = "gleif-uncorroborated-parent-held"
RULING_PARENT_CYCLE_HELD = "gleif-parent-cycle-held"

LEI_RE = re.compile(r"^[A-Z0-9]{18}[0-9]{2}$")
RA_CODE_RE = re.compile(r"^RA[0-9]{6}$")
JURISDICTION_RE = re.compile(r"^[A-Z]{2}(?:-[A-Z0-9]{1,3})?$")
GLEIF_RA_ENTITY_RE = re.compile(
    r"^RA[0-9]{6}\|[A-Z]{2}(?:-[A-Z0-9]{1,3})?\|[^ \t\n\r\f\v\|]{1,64}$"
)
FDIC_CERT_RE = re.compile(r"^[1-9][0-9]{0,5}$")
ISO_BIC_RE = re.compile(r"^[A-Z]{4}[A-Z]{2}[A-Z0-9]{2}(?:[A-Z0-9]{3})?$")
ISO_MIC_RE = re.compile(r"^[A-Z0-9]{4}$")
GEM_ENTITY_ID_RE = re.compile(r"^E[0-9]{10,16}$")
OPENCORPORATES_ID_RE = re.compile(r"^[a-z0-9_-]+/[^ \t\n\r\f\v\|]{1,128}$")
ISIN_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$")
FUND_REGISTRY_ID_RE = re.compile(r"^(?:S[0-9]{9}|805-[0-9]{10})$")
_BIDI_CTRL_RE = re.compile(r"[\u200e\u200f\u202a-\u202e\u2066-\u2069\ufeff]+")
_US_STATE_AND_TERRITORY_CODES: frozenset[str] = frozenset(
    {
        "AL",
        "AK",
        "AZ",
        "AR",
        "CA",
        "CO",
        "CT",
        "DE",
        "FL",
        "GA",
        "HI",
        "ID",
        "IL",
        "IN",
        "IA",
        "KS",
        "KY",
        "LA",
        "ME",
        "MD",
        "MA",
        "MI",
        "MN",
        "MS",
        "MO",
        "MT",
        "NE",
        "NV",
        "NH",
        "NJ",
        "NM",
        "NY",
        "NC",
        "ND",
        "OH",
        "OK",
        "OR",
        "PA",
        "RI",
        "SC",
        "SD",
        "TN",
        "TX",
        "UT",
        "VT",
        "VA",
        "WA",
        "WV",
        "WI",
        "WY",
        "DC",
        "PR",
        "VI",
        "GU",
        "AS",
        "MP",
    }
)
_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")


def _clean_text(value: object) -> str:
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _mention_hold_id(family: str, *parts: str) -> str:
    digest = sha256("|".join(parts).encode("utf-8")).hexdigest()[:16]
    return f"{family}:{digest}"


def format_gleif_ra_entity(
    ra_code: object,
    jurisdiction: object,
    native_id: object,
) -> str | None:
    """Format mandatory composite ``<ra_code>|<jurisdiction>|<native_id>`` (killing Kill #6)."""
    ra = _BIDI_CTRL_RE.sub("", _clean_text(ra_code)).upper().strip()
    jur = _BIDI_CTRL_RE.sub("", _clean_text(jurisdiction)).upper().strip()
    nid = _BIDI_CTRL_RE.sub("", _clean_text(native_id)).strip()
    if not ra or not jur or not nid or ra in SENTINEL_RA_CODES:
        return None
    if not RA_CODE_RE.fullmatch(ra) or not JURISDICTION_RE.fullmatch(jur):
        return None
    val = f"{ra}|{jur}|{nid}"
    return val if GLEIF_RA_ENTITY_RE.fullmatch(val) else None


def _parse_iso_date(
    raw: object, *, min_year: int = 1800, max_date: date | None = None
) -> date | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        parsed = raw.date()
    elif isinstance(raw, date):
        parsed = raw
    else:
        text = _clean_text(raw)
        if not text:
            return None
        try:
            parsed = date.fromisoformat(text[:10])
        except ValueError:
            return None
    if parsed.year < min_year or parsed.year > 2100:
        return None
    if max_date is not None and parsed > max_date:
        return None
    return parsed


def _extract_state_2(region_or_jur: object) -> str | None:
    """Extract a 2-letter US state/territory code strictly from ``US-<ST>`` (never bare ISO countries)."""
    text = _clean_text(region_or_jur).upper()
    if text.startswith("US-") and len(text) == 5:
        code = text[3:]
        if code in _US_STATE_AND_TERRITORY_CODES:
            return code
    return None


def _open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _register_parquet_literal(
    con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path
) -> None:
    raw = str(parquet_path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(parquet_path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _load_all_base_leis(base_tables: Mapping[str, Path]) -> set[str]:
    """Return every LEI present in base_ids regardless of valid_from/status/audience.

    ``connector_engine.base_anchor_res`` resolves anchors against all rows in ``base_ids``
    independently of ``as_of``. Connectors must never emit a second ``canonical`` label or
    duplicate ``entity_obs`` for an LEI that already has a base entity.
    """
    ids_path = base_tables.get("linked/entity-identifiers")
    if ids_path is None or not Path(ids_path).is_file():
        return set()
    con = _open_duckdb()
    try:
        _register_parquet_literal(con, "base_ids", Path(ids_path))
        return {
            str(lei)
            for (lei,) in con.execute(
                """
                SELECT DISTINCT UPPER(TRIM(source_identifier))
                FROM base_ids
                WHERE entity_kind = 'organization'
                  AND source_system = 'lei'
                """
            ).fetchall()
            if lei and LEI_RE.fullmatch(lei)
        }
    finally:
        con.close()


def _load_base_state(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
) -> tuple[
    dict[str, str],
    dict[str, dict[str, Any]],
    set[tuple[str, str]],
]:
    """Load active, publishable, in-period base LEIs, FDIC certs, and existing parent edges."""
    active_leis: dict[str, str] = {}
    base_fdic_by_cert: dict[str, dict[str, Any]] = {}
    base_parent_edges: set[tuple[str, str]] = set()

    ids_path = base_tables.get("linked/entity-identifiers")
    orgs_path = base_tables.get("linked/organizations")
    rels_path = base_tables.get("linked/entity-relationships")
    if ids_path is None or not Path(ids_path).is_file():
        return active_leis, base_fdic_by_cert, base_parent_edges

    con = _open_duckdb()
    try:
        _register_parquet_literal(con, "base_ids", Path(ids_path))
        has_orgs = orgs_path is not None and Path(orgs_path).is_file()
        if has_orgs:
            _register_parquet_literal(con, "base_orgs", Path(orgs_path))
            for lei, org_id in con.execute(
                """
                SELECT DISTINCT UPPER(TRIM(i.source_identifier)), i.org_id
                FROM base_ids AS i
                JOIN base_orgs AS o ON o.org_id = i.org_id
                WHERE i.entity_kind = 'organization'
                  AND i.source_system = 'lei'
                  AND i.audience = 'publishable'
                  AND (i.valid_from IS NULL OR i.valid_from <= ?)
                  AND (i.valid_through IS NULL OR i.valid_through >= ?)
                  AND o.status = 'active'
                  AND o.audience = 'publishable'
                """,
                [as_of, as_of],
            ).fetchall():
                if lei and LEI_RE.fullmatch(lei):
                    active_leis[lei] = str(org_id)

            for cert, org_id, cname, st, status in con.execute(
                """
                SELECT DISTINCT TRIM(i.source_identifier), i.org_id, o.canonical_name, o.state, o.status
                FROM base_ids AS i
                JOIN base_orgs AS o ON o.org_id = i.org_id
                WHERE i.entity_kind = 'organization'
                  AND i.source_system = 'fdic_cert'
                  AND i.audience = 'publishable'
                  AND (i.valid_from IS NULL OR i.valid_from <= ?)
                  AND (i.valid_through IS NULL OR i.valid_through >= ?)
                  AND o.audience = 'publishable'
                """,
                [as_of, as_of],
            ).fetchall():
                if cert and FDIC_CERT_RE.fullmatch(cert):
                    base_fdic_by_cert[cert] = {
                        "org_id": str(org_id),
                        "norm_name": normalize_name(str(cname or "")),
                        "state": _clean_text(st).upper(),
                        "active": str(status) == "active",
                    }
        else:
            for lei, org_id in con.execute(
                """
                SELECT DISTINCT UPPER(TRIM(source_identifier)), org_id
                FROM base_ids
                WHERE entity_kind = 'organization'
                  AND source_system = 'lei'
                  AND audience = 'publishable'
                  AND (valid_from IS NULL OR valid_from <= ?)
                  AND (valid_through IS NULL OR valid_through >= ?)
                """,
                [as_of, as_of],
            ).fetchall():
                if lei and LEI_RE.fullmatch(lei):
                    active_leis[lei] = str(org_id or "")

        if rels_path is not None and Path(rels_path).is_file():
            _register_parquet_literal(con, "base_rels", Path(rels_path))
            for s_id, o_id in con.execute(
                """
                SELECT UPPER(TRIM(subject_identifier)), UPPER(TRIM(object_identifier))
                FROM base_rels
                WHERE subject_system = 'lei'
                  AND object_system = 'lei'
                  AND relationship_type IN ('gleif_direct_parent', 'gleif_ultimate_parent')
                  AND audience = 'publishable'
                """
            ).fetchall():
                if s_id and o_id:
                    base_parent_edges.add((str(s_id), str(o_id)))
    finally:
        con.close()

    return active_leis, base_fdic_by_cert, base_parent_edges


def _iter_parquet_or_csv_dicts(path: Path) -> Iterable[dict[str, Any]]:
    """Stream row dicts from either a Parquet table, a single-CSV ZIP, or a plain CSV."""
    path = Path(path)
    if path.suffix.lower() == ".parquet":
        pf = pq.ParquetFile(path)
        for batch in pf.iter_batches(batch_size=16_384):
            yield from batch.to_pylist()
        return

    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path, "r") as zf:
            csv_members = [
                info.filename
                for info in zf.infolist()
                if not info.is_dir()
                and not info.filename.startswith("__MACOSX/")
                and info.filename.lower().endswith(".csv")
            ]
            if len(csv_members) != 1:
                raise ValueError(
                    f"Expected 1 CSV member in {path.name}, found {len(csv_members)}"
                )
            with zf.open(csv_members[0], "r") as raw:
                reader = csv.DictReader(
                    io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")
                )
                yield from reader
        return

    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        yield from reader


def _is_active_us_ra_raw(
    entity_status: object,
    reg_status: object,
    entity_cat: object,
    hq_country: object,
    legal_jur: object,
    ra_id: object,
    ra_entity_id: object,
    gleif_ra_entity: object,
) -> bool:
    es = str(entity_status or "").strip().upper()
    rs = str(reg_status or "").strip().upper()
    ec = str(entity_cat or "").strip().upper()
    if es != "ACTIVE" or rs not in {"ISSUED", "LAPSED"} or ec == "FUND":
        return False
    hq = str(hq_country or "").strip().upper()
    lj = str(legal_jur or "").strip().upper()
    if hq != "US" and not lj.startswith("US-"):
        return False
    if gleif_ra_entity:
        ra_s = _BIDI_CTRL_RE.sub("", str(gleif_ra_entity)).strip()
        if ra_s and not ra_s.startswith(("RA888888|", "RA999999|")):
            return True
    ra_c = str(ra_id or "").strip().upper()
    ra_n = _BIDI_CTRL_RE.sub("", str(ra_entity_id or "")).strip()
    return bool(ra_c and ra_n and ra_c not in SENTINEL_RA_CODES)


def _iter_lei2_matching_needed(
    path: Path,
    needed_leis: set[str],
    *,
    include_active_us_ra: bool = False,
) -> Iterable[dict[str, Any]]:
    """Stream ONLY LEI2 rows in ``needed_leis`` or active US RA entities (avoiding 3.5M dict materialization)."""
    if not needed_leis and not include_active_us_ra:
        return
    path = Path(path)
    if path.suffix.lower() == ".parquet":
        pf = pq.ParquetFile(path)
        schema_names = set(pf.schema_arrow.names)
        lei_col_name = (
            "lei"
            if "lei" in schema_names
            else ("LEI" if "LEI" in schema_names else None)
        )
        if lei_col_name is None:
            return
        is_norm_schema = "lei" in schema_names
        for batch in pf.iter_batches(batch_size=32_768):
            col_vals = batch.column(lei_col_name).to_pylist()
            if not include_active_us_ra:
                hits = [
                    idx
                    for idx, val in enumerate(col_vals)
                    if val is not None and str(val).strip().upper() in needed_leis
                ]
            else:
                def _col_or_none(name: str) -> list[Any]:
                    if name in schema_names:
                        return batch.column(name).to_pylist()
                    return [None] * batch.num_rows

                if is_norm_schema:
                    es_v = _col_or_none("entity_status")
                    rs_v = _col_or_none("registration_status")
                    ec_v = _col_or_none("entity_category")
                    hq_v = _col_or_none("hq_country")
                    lj_v = _col_or_none("legal_jurisdiction")
                    ra_v = _col_or_none("registration_authority_id")
                    rn_v = _col_or_none("registration_authority_entity_id")
                    gr_v = _col_or_none("gleif_ra_entity")
                else:
                    es_v = _col_or_none("Entity.EntityStatus")
                    rs_v = _col_or_none("Registration.RegistrationStatus")
                    ec_v = _col_or_none("Entity.EntityCategory")
                    hq_v = _col_or_none("Entity.HeadquartersAddress.Country")
                    lj_v = _col_or_none("Entity.LegalJurisdiction")
                    ra_v = _col_or_none("Entity.RegistrationAuthority.RegistrationAuthorityID")
                    rn_v = _col_or_none("Entity.RegistrationAuthority.RegistrationAuthorityEntityID")
                    gr_v = [None] * batch.num_rows

                hits = [
                    idx
                    for idx, val in enumerate(col_vals)
                    if val is not None
                    and (
                        str(val).strip().upper() in needed_leis
                        or _is_active_us_ra_raw(
                            es_v[idx],
                            rs_v[idx],
                            ec_v[idx],
                            hq_v[idx],
                            lj_v[idx],
                            ra_v[idx],
                            rn_v[idx],
                            gr_v[idx],
                        )
                    )
                ]
            if hits:
                yield from batch.take(hits).to_pylist()
        return

    for raw in _iter_parquet_or_csv_dicts(path):
        raw_lei = raw.get("lei") if "lei" in raw else raw.get("LEI")
        if raw_lei is not None and str(raw_lei).strip().upper() in needed_leis:
            yield raw
            continue
        if include_active_us_ra and raw_lei is not None:
            if "lei" in raw:
                if _is_active_us_ra_raw(
                    raw.get("entity_status"),
                    raw.get("registration_status"),
                    raw.get("entity_category"),
                    raw.get("hq_country"),
                    raw.get("legal_jurisdiction"),
                    raw.get("registration_authority_id"),
                    raw.get("registration_authority_entity_id"),
                    raw.get("gleif_ra_entity"),
                ):
                    yield raw
            elif _is_active_us_ra_raw(
                raw.get("Entity.EntityStatus"),
                raw.get("Registration.RegistrationStatus"),
                raw.get("Entity.EntityCategory"),
                raw.get("Entity.HeadquartersAddress.Country"),
                raw.get("Entity.LegalJurisdiction"),
                raw.get("Entity.RegistrationAuthority.RegistrationAuthorityID"),
                raw.get("Entity.RegistrationAuthority.RegistrationAuthorityEntityID"),
                None,
            ):
                yield raw


def _normalize_rr_row(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Accept either spicy-regs ``gleif_relationships`` schema or raw GLEIF RR-CDF CSV columns."""
    if "child_lei" in raw:
        return {
            "child_lei": _clean_text(raw.get("child_lei")).upper(),
            "child_node_type": _clean_text(raw.get("child_node_type") or "LEI").upper(),
            "parent_lei": _clean_text(raw.get("parent_lei")).upper(),
            "parent_node_type": _clean_text(
                raw.get("parent_node_type") or "LEI"
            ).upper(),
            "relationship_type": _clean_text(raw.get("relationship_type")).upper(),
            "relationship_status": _clean_text(raw.get("relationship_status")).upper(),
            "registration_status": _clean_text(raw.get("registration_status")).upper(),
            "validation_sources": _clean_text(raw.get("validation_sources")).upper(),
            "validation_documents": _clean_text(
                raw.get("validation_documents")
            ).upper(),
            "validation_reference": _clean_text(raw.get("validation_reference"))
            or None,
            "relationship_period_start": _clean_text(
                raw.get("relationship_period_start")
            )
            or None,
            "relationship_period_end": _clean_text(raw.get("relationship_period_end"))
            or None,
            "accounting_period_start": _clean_text(raw.get("accounting_period_start"))
            or None,
            "accounting_period_end": _clean_text(raw.get("accounting_period_end"))
            or None,
            "document_filing_period_start": _clean_text(
                raw.get("document_filing_period_start")
            )
            or None,
            "document_filing_period_end": _clean_text(
                raw.get("document_filing_period_end")
            )
            or None,
            "last_update_date": _clean_text(raw.get("last_update_date")) or None,
        }

    periods: dict[str, tuple[str | None, str | None]] = {
        "RELATIONSHIP_PERIOD": (None, None),
        "ACCOUNTING_PERIOD": (None, None),
        "DOCUMENT_FILING_PERIOD": (None, None),
    }
    for n in range(1, 6):
        pt = _clean_text(raw.get(f"Relationship.Period.{n}.periodType")).upper()
        if pt in periods and periods[pt] == (None, None):
            periods[pt] = (
                _clean_text(raw.get(f"Relationship.Period.{n}.startDate")) or None,
                _clean_text(raw.get(f"Relationship.Period.{n}.endDate")) or None,
            )
    rel_s, rel_e = periods["RELATIONSHIP_PERIOD"]
    acct_s, acct_e = periods["ACCOUNTING_PERIOD"]
    file_s, file_e = periods["DOCUMENT_FILING_PERIOD"]
    return {
        "child_lei": _clean_text(raw.get("Relationship.StartNode.NodeID")).upper(),
        "child_node_type": _clean_text(
            raw.get("Relationship.StartNode.NodeIDType") or "LEI"
        ).upper(),
        "parent_lei": _clean_text(raw.get("Relationship.EndNode.NodeID")).upper(),
        "parent_node_type": _clean_text(
            raw.get("Relationship.EndNode.NodeIDType") or "LEI"
        ).upper(),
        "relationship_type": _clean_text(
            raw.get("Relationship.RelationshipType")
        ).upper(),
        "relationship_status": _clean_text(
            raw.get("Relationship.RelationshipStatus")
        ).upper(),
        "registration_status": _clean_text(
            raw.get("Registration.RegistrationStatus")
        ).upper(),
        "validation_sources": _clean_text(
            raw.get("Registration.ValidationSources")
        ).upper(),
        "validation_documents": _clean_text(
            raw.get("Registration.ValidationDocuments")
        ).upper(),
        "validation_reference": _clean_text(raw.get("Registration.ValidationReference"))
        or None,
        "relationship_period_start": rel_s,
        "relationship_period_end": rel_e,
        "accounting_period_start": acct_s,
        "accounting_period_end": acct_e,
        "document_filing_period_start": file_s,
        "document_filing_period_end": file_e,
        "last_update_date": _clean_text(raw.get("Registration.LastUpdateDate")) or None,
    }


def _normalize_lei2_row(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Accept either spicy-regs ``gleif_lei_entities`` schema or raw GLEIF LEI2 CSV columns."""
    if "lei" in raw:
        lei = _clean_text(raw.get("lei")).upper()
        ra_code = _BIDI_CTRL_RE.sub("", _clean_text(raw.get("registration_authority_id"))).upper().strip() or None
        ra_id = _BIDI_CTRL_RE.sub("", _clean_text(raw.get("registration_authority_entity_id"))).strip() or None
        jur = _BIDI_CTRL_RE.sub("", _clean_text(raw.get("legal_jurisdiction"))).upper().strip() or None
        raw_comp = _BIDI_CTRL_RE.sub("", _clean_text(raw.get("gleif_ra_entity"))).strip()
        composite = raw_comp or format_gleif_ra_entity(ra_code, jur, ra_id)
        if composite and (
            composite.startswith(("RA888888|", "RA999999|"))
            or not GLEIF_RA_ENTITY_RE.fullmatch(composite)
        ):
            composite = None
        return {
            "lei": lei,
            "legal_name": _clean_text(raw.get("legal_name")),
            "legal_jurisdiction": jur,
            "hq_country": _clean_text(raw.get("hq_country")).upper() or None,
            "hq_region": _clean_text(raw.get("hq_region")).upper() or None,
            "entity_category": _clean_text(raw.get("entity_category")).upper(),
            "entity_status": _clean_text(raw.get("entity_status")).upper(),
            "registration_status": _clean_text(raw.get("registration_status")).upper(),
            "registration_authority_id": ra_code,
            "registration_authority_entity_id": ra_id,
            "gleif_ra_entity": composite,
            "last_update_date": _clean_text(raw.get("last_update_date")) or None,
        }

    lei = _clean_text(raw.get("LEI")).upper()
    ra_code = (
        _BIDI_CTRL_RE.sub(
            "",
            _clean_text(
                raw.get("Entity.RegistrationAuthority.RegistrationAuthorityID")
            ),
        ).upper().strip()
        or None
    )
    ra_id = (
        _BIDI_CTRL_RE.sub(
            "",
            _clean_text(
                raw.get("Entity.RegistrationAuthority.RegistrationAuthorityEntityID")
            ),
        ).strip()
        or None
    )
    jur = _BIDI_CTRL_RE.sub("", _clean_text(raw.get("Entity.LegalJurisdiction"))).upper().strip() or None
    return {
        "lei": lei,
        "legal_name": _clean_text(raw.get("Entity.LegalName")),
        "legal_jurisdiction": jur,
        "hq_country": _clean_text(raw.get("Entity.HeadquartersAddress.Country")).upper()
        or None,
        "hq_region": _clean_text(raw.get("Entity.HeadquartersAddress.Region")).upper()
        or None,
        "entity_category": _clean_text(raw.get("Entity.EntityCategory")).upper(),
        "entity_status": _clean_text(raw.get("Entity.EntityStatus")).upper(),
        "registration_status": _clean_text(
            raw.get("Registration.RegistrationStatus")
        ).upper(),
        "registration_authority_id": ra_code,
        "registration_authority_entity_id": ra_id,
        "gleif_ra_entity": format_gleif_ra_entity(ra_code, jur, ra_id),
        "last_update_date": _clean_text(raw.get("Registration.LastUpdateDate")) or None,
    }


def _load_fdic_reference(pin: ConnectorInputPin | None) -> dict[str, dict[str, Any]]:
    """Load optional pinned FDIC active-charter reference table for RA000744 cross-checks."""
    if pin is None:
        return {}
    verify_input_pin(pin)
    out: dict[str, dict[str, Any]] = {}
    for row in _iter_parquet_or_csv_dicts(Path(pin.path)):
        cert = _clean_text(row.get("fdic_cert") or row.get("cert") or row.get("CERT"))
        if not FDIC_CERT_RE.fullmatch(cert):
            continue
        name = _clean_text(row.get("bank_name") or row.get("name") or row.get("NAME"))
        state = _clean_text(
            row.get("state") or row.get("hq_state") or row.get("STALP")
        ).upper()
        raw_active = row.get("active")
        if isinstance(raw_active, bool):
            active = raw_active
        else:
            active_str = _clean_text(
                raw_active if raw_active is not None else row.get("ACTIVE")
            ).upper()
            active = active_str in {"1", "TRUE", "Y", "YES", "ACTIVE"}
        out[cert] = {
            "norm_name": normalize_name(name),
            "state": state,
            "active": active,
        }
    return out


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


@dataclass(frozen=True, slots=True)
class GleifRrConnector:
    """Declarative Wave 3B connector for GLEIF Golden Copy RR-CDF + 5 Crosswalks."""

    name: str = "gleif_rr"
    version: str = "3b.2.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "hybrid"
    mint_us_ra_entities: bool = True
    max_isin_per_lei: int = 0
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "GLEIF Golden Copy legal-entity institutional relationships and crosswalks only; "
                "enforces all 3 GLEIF L2 conditions, zero parents from repex, Kill #6 composite "
                "gleif_ra_entity namespacing, bounded ISIN summary isolation, and ODbL internal-only "
                "wall on OpenCorporates."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-9hoc",
            review_doc_path="evaluation/gleif-profile.md",
            original_path="raw/gleif/20261204-0800-gleif-goldencopy-rr-golden-copy.zip",
            original_sha256="7d5b45833807de3609c84b58e81c6974b7898a8434ee685cd2a2bf9a8179e72e",
            locator_or_page="20261204-0800-gleif-goldencopy-rr-golden-copy.csv#lines:289325,322429",
            viewed_image_path="evaluation/visual-reviews/gleif-20261204-review.png",
            sample_limits=(
                "2026-12-04 08:00 UTC GLEIF Golden Copy triplet (lei2 3,517,020 rows; rr 494,606 rows; "
                "repex 6,525,903 rows) visually reviewed; crosswalk CSV visual reviews required before 3-INT Step 5."
            ),
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#gleif-goldencopy-rr"
    identifier_systems: tuple[str, ...] = (
        "lei",
        "gleif_ra_entity",
        "bic",
        "mic",
        "fdic_cert",
        "gem_entity_id",
        "opencorporates_id",
        "isin",
    )
    relationship_types: tuple[str, ...] = (
        "gleif_direct_parent",
        "gleif_ultimate_parent",
        "gleif_fund_managed_by",
        "gleif_subfund_of",
    )
    asserters: tuple[str, ...] = ("gleif:rr-cdf",)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract GLEIF L2 consolidation & fund edges, Tier-2 LEIs (including active US RA LEIs), and crosswalk claims."""
        if "gleif_rr" not in ctx.input_pins:
            raise ValueError(
                "GleifRrConnector requires pinned input 'gleif_rr' in ctx.input_pins"
            )

        rr_pin = ctx.input_pins["gleif_rr"]
        rr_sha, _ = verify_input_pin(rr_pin)
        used_pins: list[ConnectorInputPin] = [rr_pin]

        lei2_pin = ctx.input_pins.get("gleif_lei2")
        lei2_sha = rr_sha
        if lei2_pin is not None:
            lei2_sha, _ = verify_input_pin(lei2_pin)
            used_pins.append(lei2_pin)

        # If repex pin is supplied, verify pin only; NEVER read it for parent edges (guard:gleif-no-repex-edges)!
        repex_pin = ctx.input_pins.get("gleif_repex")
        if repex_pin is not None:
            verify_input_pin(repex_pin)

        bic_pin = ctx.input_pins.get("gleif_bic")
        mic_pin = ctx.input_pins.get("gleif_mic")
        gem_pin = ctx.input_pins.get("gleif_gem")
        oc_pin = ctx.input_pins.get("gleif_oc")
        isin_pin = ctx.input_pins.get("gleif_isin")
        fdic_ref_pin = ctx.input_pins.get("fdic_reference")

        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
        snap_date = min(_parse_iso_date(rr_pin.observed_at) or ctx.as_of, ctx.as_of)

        base_active_leis, base_fdic_by_cert, base_parent_edges = _load_base_state(
            ctx.base_tables, as_of=ctx.as_of
        )
        all_base_leis = _load_all_base_leis(ctx.base_tables)
        fdic_ref_by_cert = _load_fdic_reference(fdic_ref_pin)
        if fdic_ref_pin is not None:
            used_pins.append(fdic_ref_pin)

        # Pass 1 over RR-CDF: identify fund children, collect fund edges (IS_FUND-MANAGED_BY / IS_SUBFUND_OF),
        # and collect consolidation rows (IS_DIRECTLY_CONSOLIDATED_BY / IS_ULTIMATELY_CONSOLIDATED_BY).
        fund_child_leis: set[str] = set()
        consolidation_rows: list[dict[str, Any]] = []
        fund_rows: list[dict[str, Any]] = []
        for raw_row in _iter_parquet_or_csv_dicts(Path(rr_pin.path)):
            row = _normalize_rr_row(raw_row)
            rtype = row["relationship_type"]
            child = row["child_lei"]
            parent = row["parent_lei"]
            if rtype in FUND_RELATIONSHIP_TYPES:
                if LEI_RE.fullmatch(child):
                    fund_child_leis.add(child)
                if (
                    rtype in PREDICATE_BY_FUND_RR_TYPE
                    and row["child_node_type"] == "LEI"
                    and row["parent_node_type"] == "LEI"
                    and LEI_RE.fullmatch(child)
                    and LEI_RE.fullmatch(parent)
                ):
                    fund_rows.append(row)
                continue
            if rtype not in PREDICATE_BY_RR_TYPE:
                continue
            if row["child_node_type"] != "LEI" or row["parent_node_type"] != "LEI":
                continue
            if not LEI_RE.fullmatch(child) or not LEI_RE.fullmatch(parent):
                continue
            consolidation_rows.append(row)

        # Load L1 LEI metadata (scoped to base LEIs + consolidation/fund endpoints + optional active US RA LEIs).
        needed_leis: set[str] = set(base_active_leis)
        for row in consolidation_rows:
            needed_leis.add(row["child_lei"])
            needed_leis.add(row["parent_lei"])
        for row in fund_rows:
            needed_leis.add(row["child_lei"])
            needed_leis.add(row["parent_lei"])

        l1_by_lei: dict[str, dict[str, Any]] = {}
        us_ra_leis: set[str] = set()
        queue_rows: list[dict[str, Any]] = []
        held_status_leis: set[str] = set()

        include_us_ra = bool(self.mint_us_ra_entities and ctx.allow_tier2_mint)
        if lei2_pin is not None:
            for raw_l1 in _iter_lei2_matching_needed(
                Path(lei2_pin.path),
                needed_leis,
                include_active_us_ra=include_us_ra,
            ):
                rec = _normalize_lei2_row(raw_l1)
                lei = rec["lei"]
                if not LEI_RE.fullmatch(lei):
                    continue
                is_fund = (
                    rec["entity_category"] == "FUND"
                    or lei in fund_child_leis
                    or bool(
                        rec["registration_authority_entity_id"]
                        and FUND_REGISTRY_ID_RE.fullmatch(
                            rec["registration_authority_entity_id"]
                        )
                    )
                )
                rec["is_fund"] = is_fund
                rec["is_live"] = (
                    rec["entity_status"] == "ACTIVE"
                    and rec["registration_status"] == "ISSUED"
                )
                rec["is_lapsed"] = rec["registration_status"] == "LAPSED"
                rec["is_held_status"] = (
                    rec["registration_status"] in HELD_REGISTRATION_STATUSES
                )
                is_us_ra_active = (
                    include_us_ra
                    and not is_fund
                    and not rec["is_held_status"]
                    and rec["entity_status"] == "ACTIVE"
                    and rec["registration_status"] in {"ISSUED", "LAPSED"}
                    and bool(rec.get("gleif_ra_entity"))
                    and (
                        rec.get("hq_country") == "US"
                        or str(rec.get("legal_jurisdiction") or "").startswith("US-")
                    )
                    and bool(normalize_name(rec["legal_name"]))
                )

                # Hold RETIRED/MERGED/DUPLICATE/ANNULLED/TRANSFERRED entities strictly within needed_leis
                # without loading 3.5M unrelated global LEI2 rows into RAM (P1-1).
                if rec["is_held_status"] and lei in needed_leis:
                    held_status_leis.add(lei)
                    hold_loc = (
                        f"gleif:gleif_lei_entities@sha256:{lei2_sha}"
                        f"#{_compact_json({'lei': lei, 'entity_status': rec['entity_status'], 'registration_status': rec['registration_status']})}"
                    )
                    queue_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": _mention_hold_id(
                                "gleif-status", lei, rec["registration_status"]
                            ),
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "held",
                            "evidence_grade": None,
                            "method_version": GLEIF_RR_METHOD_VERSION,
                            "actor": GLEIF_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"GLEIF Condition 1 hold: LEI {lei} has registration_status="
                                f"{rec['registration_status']} (entity_status={rec['entity_status']})"
                            ),
                            "audience": "internal_evidence_only",
                            "category": RULING_STATUS_HELD,
                            "reason": f"LEI registration status {rec['registration_status']} requires review",
                            "locator": hold_loc,
                            "disposition": "held",
                            "ruling": RULING_STATUS_HELD,
                            "source_sha256": lei2_sha,
                        }
                    )
                if is_us_ra_active:
                    us_ra_leis.add(lei)
                if lei in needed_leis or is_us_ra_active:
                    l1_by_lei[lei] = rec

        def _is_endpoint_fund(lei: str) -> bool:
            if lei in fund_child_leis:
                return True
            meta = l1_by_lei.get(lei)
            return bool(meta and meta["is_fund"])

        def _is_endpoint_live(lei: str) -> bool:
            meta = l1_by_lei.get(lei)
            if meta is not None:
                return bool(meta["is_live"]) and not bool(meta["is_fund"])
            # Fail-closed when L1 metadata is absent: only existing active base LEIs count as live.
            return lei in base_active_leis and lei not in fund_child_leis

        def _is_endpoint_live_any_cat(lei: str) -> bool:
            """Live ISSUED check for fund predicates (where subjects/umbrellas may be FUND)."""
            meta = l1_by_lei.get(lei)
            if meta is not None:
                return bool(meta["is_live"]) and not bool(meta["is_held_status"])
            return lei in base_active_leis

        def _is_endpoint_lapsed(lei: str) -> bool:
            meta = l1_by_lei.get(lei)
            return bool(meta and meta["is_lapsed"])

        # Step 2: Classify consolidation rows under Conditions 1-3 BEFORE cycle check.
        # P1-3: Only active, corroborated publishable edges (+ base publishable parent edges)
        # enter the publishable Tarjan SCC cycle graph so dead/uncorroborated edges never
        # poison valid current consolidations!
        # J0-7 expansion: also admit FULLY_CORROBORATED + ACCOUNTS_FILING + relationship-level
        # LAPSED (date-bounded!) and FULLY_CORROBORATED + PUBLISHED official/regulatory docs
        # (SUPPORTING_DOCUMENTS, OTHER_OFFICIAL_DOCUMENTS, REGULATORY_FILING), while keeping
        # ENTITY_SUPPLIED_ONLY (38.4K+) and entity-lapsed LEIs strictly internal + held!
        candidate_edges: list[dict[str, Any]] = []
        publishable_cycle_pairs: list[tuple[str, str]] = list(base_parent_edges)

        for row in consolidation_rows:
            child = row["child_lei"]
            parent = row["parent_lei"]
            if _is_endpoint_fund(child) or _is_endpoint_fund(parent):
                continue
            if child in held_status_leis or parent in held_status_leis:
                continue

            predicate = PREDICATE_BY_RR_TYPE[row["relationship_type"]]
            rel_start_dt = _parse_iso_date(row["relationship_period_start"], max_date=ctx.as_of)
            rel_end_dt = _parse_iso_date(row["relationship_period_end"])
            last_upd_dt = _parse_iso_date(row["last_update_date"], max_date=ctx.as_of)

            if rel_start_dt is not None:
                valid_from = rel_start_dt
                valid_through = rel_end_dt
                validity_basis = "stated"
            else:
                valid_from = last_upd_dt or snap_date
                valid_through = rel_end_dt
                validity_basis = "snapshot"

            # Never emit inverted intervals.
            if valid_through is not None and valid_through < valid_from:
                continue

            in_period = valid_from <= snap_date and (
                valid_through is None or valid_through >= snap_date
            )
            both_live = _is_endpoint_live(child) and _is_endpoint_live(parent)
            either_lapsed = _is_endpoint_lapsed(child) or _is_endpoint_lapsed(parent)

            # Lapsed endpoints remain strictly historical (bounded valid_through, never current).
            if either_lapsed and valid_through is None:
                lapsed_dates = [
                    d
                    for lei in (child, parent)
                    if _is_endpoint_lapsed(lei)
                    and (
                        d := _parse_iso_date(
                            (l1_by_lei.get(lei) or {}).get("last_update_date")
                        )
                    )
                    is not None
                ]
                bounded_end = (
                    min(lapsed_dates)
                    if lapsed_dates
                    else (snap_date - timedelta(days=1))
                )
                valid_through = max(valid_from, bounded_end)

            rel_reg_lapsed_accounts = (
                row["validation_documents"] == "ACCOUNTS_FILING"
                and row["validation_sources"] == "FULLY_CORROBORATED"
                and row["registration_status"] == "LAPSED"
                and row["relationship_status"] == "ACTIVE"
                and valid_from <= snap_date
                and both_live
                and not either_lapsed
            )
            if rel_reg_lapsed_accounts and valid_through is None:
                bounded_end = last_upd_dt or (snap_date - timedelta(days=1))
                valid_through = max(valid_from, bounded_end)

            corroborated_published_official = (
                row["validation_documents"] in OFFICIAL_CORROBORATED_DOCS
                and row["validation_sources"] == "FULLY_CORROBORATED"
                and row["registration_status"] == "PUBLISHED"
                and row["relationship_status"] == "ACTIVE"
                and in_period
                and both_live
                and not either_lapsed
            )
            corroborated_accounts = (
                corroborated_published_official or rel_reg_lapsed_accounts
            )

            # Separate RELATIONSHIP_PERIOD from ACCOUNTING_PERIOD & DOCUMENT_FILING_PERIOD in evidence_locator JSON!
            ev_payload = {
                "accounting_period": [
                    row["accounting_period_start"],
                    row["accounting_period_end"],
                ],
                "child_lei": child,
                "document_filing_period": [
                    row["document_filing_period_start"],
                    row["document_filing_period_end"],
                ],
                "kind": row["relationship_type"],
                "parent_lei": parent,
                "period_type": "RELATIONSHIP_PERIOD",
                "registration_status": row["registration_status"],
                "relationship_period": [
                    row["relationship_period_start"],
                    row["relationship_period_end"],
                ],
                "relationship_status": row["relationship_status"],
                "validation_documents": row["validation_documents"] or None,
                "validation_ref": row["validation_reference"],
                "validation_sources": row["validation_sources"] or None,
            }
            ev_locator = (
                f"gleif:gleif_relationships@sha256:{rr_sha}#{_compact_json(ev_payload)}"
            )

            # Self-loops are always quarantined as cycles.
            if child == parent:
                queue_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "org_mention",
                        "left_source_identifier": _mention_hold_id(
                            "gleif-cycle", child, parent, predicate
                        ),
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "held",
                        "evidence_grade": None,
                        "method_version": GLEIF_RR_METHOD_VERSION,
                        "actor": GLEIF_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": f"Quarantined GLEIF self-loop {child} -> {parent} ({predicate})",
                        "audience": "internal_evidence_only",
                        "category": RULING_PARENT_CYCLE_HELD,
                        "reason": "GLEIF parent self-loop rejected under Condition 3",
                        "locator": ev_locator,
                        "disposition": "held",
                        "ruling": RULING_PARENT_CYCLE_HELD,
                        "source_sha256": rr_sha,
                    }
                )
                continue

            candidate_edges.append(
                {
                    "child_lei": child,
                    "parent_lei": parent,
                    "predicate": predicate,
                    "valid_from": valid_from,
                    "valid_through": valid_through,
                    "validity_basis": validity_basis,
                    "corroborated_accounts": corroborated_accounts,
                    "both_live": both_live,
                    "either_lapsed": either_lapsed,
                    "validation_documents": row["validation_documents"],
                    "validation_sources": row["validation_sources"],
                    "registration_status": row["registration_status"],
                    "relationship_status": row["relationship_status"],
                    "ev_locator": ev_locator,
                }
            )
            if corroborated_accounts:
                publishable_cycle_pairs.append((child, parent))

        # Step 2b: Classify fund relationships (IS_FUND-MANAGED_BY -> gleif_fund_managed_by,
        # IS_SUBFUND_OF -> gleif_subfund_of) completely isolated from corporate consolidation cycles!
        fund_candidate_edges: list[dict[str, Any]] = []
        subfund_cycle_pairs: list[tuple[str, str]] = []
        for row in fund_rows:
            child = row["child_lei"]
            parent = row["parent_lei"]
            if child == parent or child in held_status_leis or parent in held_status_leis:
                continue
            predicate = PREDICATE_BY_FUND_RR_TYPE[row["relationship_type"]]
            # P2-1: Reject bogus GLEIF fund dates < 1900 (e.g. year 0010 / 1010 / 1500 typos) and future start dates.
            rel_start_dt = _parse_iso_date(row["relationship_period_start"], min_year=1900, max_date=ctx.as_of)
            rel_end_dt = _parse_iso_date(row["relationship_period_end"], min_year=1900)
            last_upd_dt = _parse_iso_date(row["last_update_date"], min_year=1900, max_date=ctx.as_of)
            if rel_start_dt is not None:
                valid_from = rel_start_dt
                valid_through = rel_end_dt
                validity_basis = "stated"
            else:
                valid_from = min(last_upd_dt, snap_date) if last_upd_dt is not None else snap_date
                valid_through = rel_end_dt
                validity_basis = "snapshot"
            if valid_through is not None and valid_through < valid_from:
                continue
            in_period = valid_from <= snap_date and (
                valid_through is None or valid_through >= snap_date
            )
            both_live_any = _is_endpoint_live_any_cat(child) and _is_endpoint_live_any_cat(parent)
            fund_corroborated = (
                row["validation_sources"] == "FULLY_CORROBORATED"
                and row["registration_status"] == "PUBLISHED"
                and row["relationship_status"] == "ACTIVE"
                and in_period
                and both_live_any
            )
            ev_payload = {
                "child_lei": child,
                "kind": row["relationship_type"],
                "parent_lei": parent,
                "period_type": "RELATIONSHIP_PERIOD",
                "registration_status": row["registration_status"],
                "relationship_period": [
                    row["relationship_period_start"],
                    row["relationship_period_end"],
                ],
                "relationship_status": row["relationship_status"],
                "validation_documents": row["validation_documents"] or None,
                "validation_ref": row["validation_reference"],
                "validation_sources": row["validation_sources"] or None,
            }
            ev_locator = (
                f"gleif:gleif_relationships@sha256:{rr_sha}#{_compact_json(ev_payload)}"
            )
            fund_candidate_edges.append(
                {
                    "child_lei": child,
                    "parent_lei": parent,
                    "predicate": predicate,
                    "valid_from": valid_from,
                    "valid_through": valid_through,
                    "validity_basis": validity_basis,
                    "corroborated": fund_corroborated,
                    "validation_documents": row["validation_documents"],
                    "validation_sources": row["validation_sources"],
                    "registration_status": row["registration_status"],
                    "ev_locator": ev_locator,
                }
            )
            if fund_corroborated and predicate == "gleif_subfund_of":
                subfund_cycle_pairs.append((child, parent))

        subfund_scc_map = tarjan_scc_cycle_map(subfund_cycle_pairs)

        # Step 3: Iterative Tarjan SCC across publishable corroborated parent pairs + base parent edges ONLY.
        # Reject intra-SCC edges (scc[child] == scc[parent]) while PRESERVING acyclic inter-SCC bridges!
        scc_map = tarjan_scc_cycle_map(publishable_cycle_pairs)

        rel_rows: list[dict[str, Any]] = []
        admitted_tier2_leis: set[str] = set()
        seen_rel_pk: set[tuple[str, str, str, date]] = set()
        acyclic_edges: list[dict[str, Any]] = []

        # Pass 3a: quarantine intra-SCC cycles (preserving acyclic inter-SCC bridges) and
        # finalize Tier-2 LEI admission strictly from corroborated edges first.
        for edge in candidate_edges:
            child = edge["child_lei"]
            parent = edge["parent_lei"]
            predicate = edge["predicate"]
            ev_locator = edge["ev_locator"]

            child_scc = scc_map.get(child)
            if (
                edge["corroborated_accounts"]
                and child_scc is not None
                and child_scc == scc_map.get(parent)
            ):
                queue_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "org_mention",
                        "left_source_identifier": _mention_hold_id(
                            "gleif-cycle", child, parent, predicate
                        ),
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "held",
                        "evidence_grade": None,
                        "method_version": GLEIF_RR_METHOD_VERSION,
                        "actor": GLEIF_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"Quarantined GLEIF intra-SCC parent cycle edge {child} -> {parent} ({predicate})"
                        ),
                        "audience": "internal_evidence_only",
                        "category": RULING_PARENT_CYCLE_HELD,
                        "reason": "GLEIF parent edge participates in a directed strongly connected component cycle",
                        "locator": ev_locator,
                        "disposition": "held",
                        "ruling": RULING_PARENT_CYCLE_HELD,
                        "source_sha256": rr_sha,
                    }
                )
                continue

            acyclic_edges.append(edge)
            if edge["corroborated_accounts"]:
                can_resolve_child = child in base_active_leis or (
                    ctx.allow_tier2_mint
                    and child in l1_by_lei
                    and bool(normalize_name(l1_by_lei[child]["legal_name"]))
                )
                can_resolve_parent = parent in base_active_leis or (
                    ctx.allow_tier2_mint
                    and parent in l1_by_lei
                    and bool(normalize_name(l1_by_lei[parent]["legal_name"]))
                )
                if can_resolve_child and can_resolve_parent:
                    if child not in base_active_leis:
                        admitted_tier2_leis.add(child)
                    if parent not in base_active_leis:
                        admitted_tier2_leis.add(parent)

        # Pass 3a-fund: admit endpoints for corroborated acyclic fund edges and quarantine subfund cycles.
        acyclic_fund_edges: list[dict[str, Any]] = []
        for edge in fund_candidate_edges:
            child = edge["child_lei"]
            parent = edge["parent_lei"]
            predicate = edge["predicate"]
            if (
                edge["corroborated"]
                and predicate == "gleif_subfund_of"
                and child in subfund_scc_map
                and subfund_scc_map[child] == subfund_scc_map.get(parent)
            ):
                queue_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "org_mention",
                        "left_source_identifier": _mention_hold_id(
                            "gleif-cycle", child, parent, predicate
                        ),
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "held",
                        "evidence_grade": None,
                        "method_version": GLEIF_RR_METHOD_VERSION,
                        "actor": GLEIF_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"Quarantined GLEIF intra-SCC subfund cycle edge {child} -> {parent} ({predicate})"
                        ),
                        "audience": "internal_evidence_only",
                        "category": RULING_PARENT_CYCLE_HELD,
                        "reason": "GLEIF subfund edge participates in a directed strongly connected component cycle",
                        "locator": edge["ev_locator"],
                        "disposition": "held",
                        "ruling": RULING_PARENT_CYCLE_HELD,
                        "source_sha256": rr_sha,
                    }
                )
                continue
            acyclic_fund_edges.append(edge)
            if edge["corroborated"]:
                can_c = child in base_active_leis or (
                    ctx.allow_tier2_mint
                    and child in l1_by_lei
                    and bool(normalize_name(l1_by_lei[child]["legal_name"]))
                )
                can_p = parent in base_active_leis or (
                    ctx.allow_tier2_mint
                    and parent in l1_by_lei
                    and bool(normalize_name(l1_by_lei[parent]["legal_name"]))
                )
                if can_c and can_p:
                    if child not in base_active_leis:
                        admitted_tier2_leis.add(child)
                    if parent not in base_active_leis:
                        admitted_tier2_leis.add(parent)

        # J0-7 US RA expansion: mint active non-fund US GLEIF LEIs carrying gleif_ra_entity!
        if include_us_ra:
            for lei in us_ra_leis:
                if lei not in base_active_leis:
                    admitted_tier2_leis.add(lei)

        # Pass 3b: emit publishable corroborated edges and internal_evidence_only + review_queue
        # holds for uncorroborated/lapsed edges (order-independent!).
        resolved_leis = set(base_active_leis) | admitted_tier2_leis
        for edge in acyclic_edges:
            child = edge["child_lei"]
            parent = edge["parent_lei"]
            predicate = edge["predicate"]
            ev_locator = edge["ev_locator"]

            if edge["corroborated_accounts"]:
                if child not in resolved_leis or parent not in resolved_leis:
                    continue
                audience = "publishable"
            else:
                # Scope uncorroborated holds to edges touching at least one resolved/scoped LEI when
                # resolved_leis is populated (prevents flooding review_queue with unrelated global pairs).
                if (
                    not resolved_leis
                    or child in resolved_leis
                    or parent in resolved_leis
                ):
                    queue_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": _mention_hold_id(
                                "gleif-uncorrob", child, parent, predicate
                            ),
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "held",
                            "evidence_grade": None,
                            "method_version": GLEIF_RR_METHOD_VERSION,
                            "actor": GLEIF_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"GLEIF Condition 2 hold: {child} -> {parent} ({predicate}) "
                                f"documents={edge['validation_documents'] or 'NONE'} "
                                f"sources={edge['validation_sources'] or 'NONE'} "
                                f"reg={edge['registration_status']} rel={edge['relationship_status']}"
                            ),
                            "audience": "internal_evidence_only",
                            "category": RULING_UNCORROBORATED_HELD,
                            "reason": "GLEIF consolidation lacks FULLY_CORROBORATED official documentation or live endpoints",
                            "locator": ev_locator,
                            "disposition": "held",
                            "ruling": RULING_UNCORROBORATED_HELD,
                            "source_sha256": rr_sha,
                        }
                    )
                if child not in resolved_leis or parent not in resolved_leis:
                    continue
                audience = "internal_evidence_only"

            pk = (child, predicate, parent, edge["valid_from"])
            if pk in seen_rel_pk:
                continue
            seen_rel_pk.add(pk)

            role_payload: dict[str, Any] = {
                "documents": edge["validation_documents"] or None,
                "sources": edge["validation_sources"] or None,
            }
            if edge["registration_status"] and edge["registration_status"] != "PUBLISHED":
                role_payload["registration_status"] = edge["registration_status"]
            role_detail = _compact_json(role_payload)
            rel_rows.append(
                {
                    "relationship_type": predicate,
                    "subject_kind": "organization",
                    "subject_system": "lei",
                    "subject_identifier": child,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "lei",
                    "object_identifier": parent,
                    "object_mention_text": None,
                    "valid_from": edge["valid_from"],
                    "valid_through": edge["valid_through"],
                    "validity_basis": edge["validity_basis"],
                    "first_observed_on": snap_date,
                    "last_observed_on": snap_date,
                    "observation_count": 1,
                    "role_detail": role_detail,
                    "asserted_by": "gleif:rr-cdf",
                    "method_version": GLEIF_RR_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": "publisher_stated",
                    "audience": audience,
                    "source_sha256": rr_sha,
                }
            )

        # Pass 3c: emit fund edges (gleif_fund_managed_by, gleif_subfund_of).
        for edge in acyclic_fund_edges:
            child = edge["child_lei"]
            parent = edge["parent_lei"]
            if child not in resolved_leis or parent not in resolved_leis:
                continue
            predicate = edge["predicate"]
            pk = (child, predicate, parent, edge["valid_from"])
            if pk in seen_rel_pk:
                continue
            seen_rel_pk.add(pk)
            audience = "publishable" if edge["corroborated"] else "internal_evidence_only"
            role_payload = {
                "documents": edge["validation_documents"] or None,
                "sources": edge["validation_sources"] or None,
            }
            if edge["registration_status"] and edge["registration_status"] != "PUBLISHED":
                role_payload["registration_status"] = edge["registration_status"]
            rel_rows.append(
                {
                    "relationship_type": predicate,
                    "subject_kind": "organization",
                    "subject_system": "lei",
                    "subject_identifier": child,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "lei",
                    "object_identifier": parent,
                    "object_mention_text": None,
                    "valid_from": edge["valid_from"],
                    "valid_through": edge["valid_through"],
                    "validity_basis": edge["validity_basis"],
                    "first_observed_on": snap_date,
                    "last_observed_on": snap_date,
                    "observation_count": 1,
                    "role_detail": _compact_json(role_payload),
                    "asserted_by": "gleif:rr-cdf",
                    "method_version": GLEIF_RR_METHOD_VERSION,
                    "evidence_locator": edge["ev_locator"],
                    "assertion_basis": "publisher_stated",
                    "audience": audience,
                    "source_sha256": rr_sha,
                }
            )

        # Step 4: Emit Tier-2 entity_obs + label_claim for admitted LEIs.
        entity_obs_rows: list[dict[str, Any]] = []
        label_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        seen_id_claims: set[tuple[str, str, str]] = set()

        for lei in sorted(admitted_tier2_leis):
            meta = l1_by_lei[lei]
            cname = meta["legal_name"]
            norm = normalize_name(cname)
            if not cname or not norm:
                continue
            # If the LEI already exists in the base snapshot (e.g., future-dated valid_from
            # or inactive org), connector_engine resolves it via base_anchor_res and keeps
            # the base canonical_name. Emit an alias label only (skip entity_obs & canonical).
            if lei in all_base_leis:
                label_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "lei",
                        "anchor_identifier": lei,
                        "label_kind": "alias",
                        "label": cname,
                        "tenure": 0,
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": lei2_sha,
                    }
                )
                continue
            obs_loc = f"gleif:gleif_lei_entities@sha256:{lei2_sha}#{_compact_json({'lei': lei, 'tier': 'tier2_ref'})}"
            obs_country = meta.get("hq_country")
            obs_state = (
                (
                    _extract_state_2(meta.get("hq_region"))
                    or _extract_state_2(meta.get("legal_jurisdiction"))
                )
                if obs_country == "US"
                else None
            )
            role_kind = (
                "gleif_fund_entity" if meta.get("is_fund") else "gleif_legal_entity"
            )
            entity_obs_rows.append(
                {
                    "obs_key": f"gleif:lei:{lei}",
                    "entity_kind": "organization",
                    "anchor_system": "lei",
                    "anchor_identifier": lei,
                    "canonical_name": cname,
                    "normalized_name": norm,
                    "role_or_kind": role_kind,
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": obs_state,
                    "country": obs_country,
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": lei2_sha,
                    "evidence_locator": obs_loc,
                }
            )
            label_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": "lei",
                    "anchor_identifier": lei,
                    "label_kind": "canonical",
                    "label": cname,
                    "tenure": 0,
                    "valid_from": None,
                    "valid_through": None,
                    "source_sha256": lei2_sha,
                }
            )

        # Eligible LEI anchors for secondary id_claims (base active LEIs + newly admitted Tier-2 LEIs).
        eligible_lei_anchors: set[str] = set(base_active_leis) | admitted_tier2_leis

        # Step 5: Emit composite gleif_ra_entity (Kill #6) + strictly guarded RA000744 FDIC crosswalk.
        # P2-3: collect RA000744 FDIC candidates first and enforce COUNT(DISTINCT lei) == 1 per fdic_cert!
        fdic_candidates_by_cert: dict[str, list[tuple[str, str]]] = {}
        if lei2_pin is not None:
            for lei in sorted(eligible_lei_anchors):
                meta = l1_by_lei.get(lei)
                if meta is None or meta["is_held_status"]:
                    continue
                is_lapsed = meta["is_lapsed"]
                # Active US RA legal entities carry live public state SOS registration numbers even
                # when their annual LEI fee lapsed (entity_status=='ACTIVE'). Non-US / inactive lapsed
                # LEIs keep date-bounded internal_evidence_only RA claims.
                active_us_ra_pub = (
                    lei in us_ra_leis and meta["entity_status"] == "ACTIVE"
                )
                if is_lapsed and not active_us_ra_pub:
                    claim_valid_through = _parse_iso_date(
                        meta.get("last_update_date")
                    ) or (snap_date - timedelta(days=1))
                    claim_audience = "internal_evidence_only"
                else:
                    claim_valid_through = None
                    claim_audience = "publishable"

                composite_ra = meta.get("gleif_ra_entity")
                if (
                    not meta["is_fund"]
                    and composite_ra
                    and GLEIF_RA_ENTITY_RE.fullmatch(composite_ra)
                ):
                    ck = (lei, "gleif_ra_entity", composite_ra)
                    if ck not in seen_id_claims:
                        seen_id_claims.add(ck)
                        ra_loc_payload: dict[str, Any] = {
                            "gleif_ra_entity": composite_ra,
                            "lei": lei,
                        }
                        if is_lapsed:
                            ra_loc_payload["lei_registration_status"] = "LAPSED"
                        id_claim_rows.append(
                            {
                                "entity_kind": "organization",
                                "anchor_system": "lei",
                                "anchor_identifier": lei,
                                "source_system": "gleif_ra_entity",
                                "source_identifier": composite_ra,
                                "is_primary": False,
                                "valid_from": None,
                                "valid_through": claim_valid_through,
                                "audience": claim_audience,
                                "evidence_grade": "E2",
                                "method_version": GLEIF_RR_METHOD_VERSION,
                                "source_sha256": lei2_sha,
                                "evidence_locator": (
                                    f"gleif:gleif_lei_entities@sha256:{lei2_sha}"
                                    f"#{_compact_json(ra_loc_payload)}"
                                ),
                            }
                        )

                # Kill #6 FDIC crosswalk: ONLY RA000744 (FDIC) + active charter + normalized name + HQ state!
                ra_code = meta.get("registration_authority_id")
                native_id = meta.get("registration_authority_entity_id") or ""
                if (
                    not meta["is_fund"]
                    and ra_code == FDIC_GLEIF_RA_CODE
                    and not is_lapsed
                    and meta["is_live"]
                    and FDIC_CERT_RE.fullmatch(native_id)
                ):
                    hq_state = (
                        _extract_state_2(
                            meta.get("hq_region") or meta.get("legal_jurisdiction")
                        )
                        or ""
                    )
                    lei_norm = normalize_name(meta["legal_name"])
                    ref_entry = fdic_ref_by_cert.get(
                        native_id
                    ) or base_fdic_by_cert.get(native_id)
                    existing_base_fdic = base_fdic_by_cert.get(native_id)
                    same_base_owner = existing_base_fdic is None or existing_base_fdic[
                        "org_id"
                    ] == base_active_leis.get(lei)
                    if (
                        ref_entry is not None
                        and ref_entry["active"]
                        and lei_norm
                        and lei_norm == ref_entry["norm_name"]
                        and hq_state
                        and hq_state == ref_entry["state"]
                        and same_base_owner
                    ):
                        fdic_candidates_by_cert.setdefault(native_id, []).append(
                            (lei, hq_state)
                        )

            for native_id, lei_states in sorted(fdic_candidates_by_cert.items()):
                # P2-3: guard COUNT(DISTINCT lei) == 1 per fdic_cert across eligible_lei_anchors!
                unique_leis = {lei for lei, _ in lei_states}
                if len(unique_leis) != 1:
                    continue
                lei, hq_state = lei_states[0]
                ck_fdic = (lei, "fdic_cert", native_id)
                if ck_fdic not in seen_id_claims:
                    seen_id_claims.add(ck_fdic)
                    id_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": "lei",
                            "anchor_identifier": lei,
                            "source_system": "fdic_cert",
                            "source_identifier": native_id,
                            "is_primary": False,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                            "evidence_grade": "E3",
                            "method_version": GLEIF_RR_METHOD_VERSION,
                            "source_sha256": lei2_sha,
                            "evidence_locator": (
                                f"gleif:gleif_lei_entities@sha256:{lei2_sha}"
                                f"#{_compact_json({'fdic_cert': native_id, 'hq_state': hq_state, 'lei': lei, 'ra_code': FDIC_GLEIF_RA_CODE})}"
                            ),
                        }
                    )

        # Step 6: Official BIC, MIC, GEM, internal-only OC (ODbL-safe), and bounded ISIN crosswalks.
        if bic_pin is not None:
            bic_sha, _ = verify_input_pin(bic_pin)
            used_pins.append(bic_pin)
            for row in _iter_parquet_or_csv_dicts(Path(bic_pin.path)):
                lei = _clean_text(row.get("lei") or row.get("LEI")).upper()
                bic = _clean_text(row.get("bic") or row.get("BIC")).upper()
                if lei not in eligible_lei_anchors or not ISO_BIC_RE.fullmatch(bic):
                    continue
                ck = (lei, "bic", bic)
                if ck in seen_id_claims:
                    continue
                seen_id_claims.add(ck)
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "lei",
                        "anchor_identifier": lei,
                        "source_system": "bic",
                        "source_identifier": bic,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E2",
                        "method_version": GLEIF_RR_METHOD_VERSION,
                        "source_sha256": bic_sha,
                        "evidence_locator": (
                            f"gleif:gleif_crosswalk_bic@sha256:{bic_sha}"
                            f"#{_compact_json({'bic': bic, 'lei': lei})}"
                        ),
                    }
                )

        if mic_pin is not None:
            mic_sha, _ = verify_input_pin(mic_pin)
            used_pins.append(mic_pin)
            for row in _iter_parquet_or_csv_dicts(Path(mic_pin.path)):
                lei = _clean_text(row.get("lei") or row.get("LEI")).upper()
                mic = _clean_text(row.get("mic") or row.get("MIC")).upper()
                if lei not in eligible_lei_anchors or not ISO_MIC_RE.fullmatch(mic):
                    continue
                ck = (lei, "mic", mic)
                if ck in seen_id_claims:
                    continue
                seen_id_claims.add(ck)
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "lei",
                        "anchor_identifier": lei,
                        "source_system": "mic",
                        "source_identifier": mic,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E2",
                        "method_version": GLEIF_RR_METHOD_VERSION,
                        "source_sha256": mic_sha,
                        "evidence_locator": (
                            f"gleif:gleif_crosswalk_mic@sha256:{mic_sha}"
                            f"#{_compact_json({'lei': lei, 'mic': mic})}"
                        ),
                    }
                )

        if gem_pin is not None:
            gem_sha, _ = verify_input_pin(gem_pin)
            used_pins.append(gem_pin)
            for row in _iter_parquet_or_csv_dicts(Path(gem_pin.path)):
                lei = _clean_text(row.get("lei") or row.get("LEI")).upper()
                gem_id = _clean_text(
                    row.get("gem_id") or row.get("gem_entity_id") or row.get("GEM_ID")
                ).upper()
                if lei not in eligible_lei_anchors or not GEM_ENTITY_ID_RE.fullmatch(
                    gem_id
                ):
                    continue
                ck = (lei, "gem_entity_id", gem_id)
                if ck in seen_id_claims:
                    continue
                seen_id_claims.add(ck)
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "lei",
                        "anchor_identifier": lei,
                        "source_system": "gem_entity_id",
                        "source_identifier": gem_id,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E2",
                        "method_version": GLEIF_RR_METHOD_VERSION,
                        "source_sha256": gem_sha,
                        "evidence_locator": (
                            f"gleif:gleif_crosswalk_gem@sha256:{gem_sha}"
                            f"#{_compact_json({'gem_id': gem_id, 'lei': lei})}"
                        ),
                    }
                )

        # OpenCorporates crosswalk (ODbL): ALWAYS internal_evidence_only so ZERO ODbL rows
        # ever leak into public_clean R2 exports!
        if oc_pin is not None:
            oc_sha, _ = verify_input_pin(oc_pin)
            used_pins.append(oc_pin)
            for row in _iter_parquet_or_csv_dicts(Path(oc_pin.path)):
                lei = _clean_text(row.get("lei") or row.get("LEI")).upper()
                oc_id = _clean_text(
                    row.get("oc_id") or row.get("opencorporates_id") or row.get("OC_ID")
                )
                if lei not in eligible_lei_anchors or not OPENCORPORATES_ID_RE.fullmatch(
                    oc_id
                ):
                    continue
                ck = (lei, "opencorporates_id", oc_id)
                if ck in seen_id_claims:
                    continue
                seen_id_claims.add(ck)
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "lei",
                        "anchor_identifier": lei,
                        "source_system": "opencorporates_id",
                        "source_identifier": oc_id,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "internal_evidence_only",
                        "evidence_grade": "E2",
                        "method_version": GLEIF_RR_METHOD_VERSION,
                        "source_sha256": oc_sha,
                        "evidence_locator": (
                            f"gleif:gleif_crosswalk_oc@sha256:{oc_sha}"
                            f"#{_compact_json({'lei': lei, 'license_tier': 'odbl_restricted', 'oc_id': oc_id})}"
                        ),
                    }
                )

        # ISIN crosswalk: stream bounded summary into scratch_dir to avoid 5.09M bond-ISIN
        # entity_identifiers bloat by default (max_isin_per_lei == 0); emit bounded claims only if opted in.
        if isin_pin is not None:
            isin_sha, _ = verify_input_pin(isin_pin)
            isin_total = 0
            isin_counts_by_lei: dict[str, int] = {}
            isin_emitted = 0
            isin_emitted_by_lei: dict[str, int] = {}
            for row in _iter_parquet_or_csv_dicts(Path(isin_pin.path)):
                isin_total += 1
                lei = _clean_text(row.get("lei") or row.get("LEI")).upper()
                isin = _clean_text(row.get("isin") or row.get("ISIN")).upper()
                if lei not in eligible_lei_anchors or not ISIN_RE.fullmatch(isin):
                    continue
                isin_counts_by_lei[lei] = isin_counts_by_lei.get(lei, 0) + 1
                if self.max_isin_per_lei > 0:
                    prev_em = isin_emitted_by_lei.get(lei, 0)
                    if prev_em < self.max_isin_per_lei:
                        ck = (lei, "isin", isin)
                        if ck not in seen_id_claims:
                            seen_id_claims.add(ck)
                            isin_emitted_by_lei[lei] = prev_em + 1
                            isin_emitted += 1
                            id_claim_rows.append(
                                {
                                    "entity_kind": "organization",
                                    "anchor_system": "lei",
                                    "anchor_identifier": lei,
                                    "source_system": "isin",
                                    "source_identifier": isin,
                                    "is_primary": False,
                                    "valid_from": None,
                                    "valid_through": None,
                                    "audience": "publishable",
                                    "evidence_grade": "E2",
                                    "method_version": GLEIF_RR_METHOD_VERSION,
                                    "source_sha256": isin_sha,
                                    "evidence_locator": (
                                        f"gleif:gleif_crosswalk_isin@sha256:{isin_sha}"
                                        f"#{_compact_json({'isin': isin, 'lei': lei})}"
                                    ),
                                }
                            )
            if isin_emitted > 0:
                used_pins.append(isin_pin)
            ctx.scratch_dir.mkdir(parents=True, exist_ok=True)
            top_leis = sorted(
                isin_counts_by_lei.items(), key=lambda kv: (-kv[1], kv[0])
            )[:25]
            isin_summary = {
                "total_rows_read": isin_total,
                "matched_lei_count": len(isin_counts_by_lei),
                "matched_isin_rows": sum(isin_counts_by_lei.values()),
                "max_isin_per_lei": self.max_isin_per_lei,
                "emitted_isin_claims": isin_emitted,
                "truncated_lei_count": sum(
                    1
                    for cnt in isin_counts_by_lei.values()
                    if self.max_isin_per_lei == 0 or cnt > self.max_isin_per_lei
                ),
                "top_lei_counts": [
                    {"lei": k, "isin_count": v} for k, v in top_leis
                ],
            }
            (ctx.scratch_dir / "gleif_isin_summary.json").write_text(
                json.dumps(isin_summary, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )

        # Deterministic sort across all five output tables.
        entity_obs_rows.sort(key=lambda r: r["obs_key"])
        id_claim_rows.sort(
            key=lambda r: (
                r["anchor_identifier"],
                r["source_system"],
                r["source_identifier"],
            )
        )
        rel_rows.sort(
            key=lambda r: (
                r["relationship_type"],
                r["subject_identifier"],
                r["object_identifier"],
                r["valid_from"],
            )
        )
        label_rows.sort(
            key=lambda r: (
                r["anchor_identifier"],
                r["label_kind"],
                r["label"],
                r["tenure"],
            )
        )
        queue_rows.sort(
            key=lambda r: (r["category"], r["left_source_identifier"], r["locator"])
        )

        out = ConnectorOutput(
            entity_obs=_table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=_table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=_table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=_table_from_rows(label_rows, LABEL_CLAIM_SCHEMA),
            judgement_or_queue=_table_from_rows(queue_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=tuple(used_pins),
        )
        validate_arrow_table_schema(
            out.entity_obs, ENTITY_OBS_SCHEMA, label="gleif_rr.entity_obs"
        )
        validate_arrow_table_schema(
            out.id_claim, ID_CLAIM_SCHEMA, label="gleif_rr.id_claim"
        )
        validate_arrow_table_schema(
            out.rel_claim, REL_CLAIM_SCHEMA, label="gleif_rr.rel_claim"
        )
        validate_arrow_table_schema(
            out.label_claim, LABEL_CLAIM_SCHEMA, label="gleif_rr.label_claim"
        )
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="gleif_rr.judgement_or_queue",
        )
        return out


__all__ = [
    "FDIC_GLEIF_RA_CODE",
    "FUND_RELATIONSHIP_TYPES",
    "GEM_ENTITY_ID_RE",
    "GLEIF_ACTOR",
    "GLEIF_RA_ENTITY_RE",
    "GLEIF_RR_METHOD_VERSION",
    "HELD_REGISTRATION_STATUSES",
    "ISIN_RE",
    "ISO_BIC_RE",
    "ISO_MIC_RE",
    "OFFICIAL_CORROBORATED_DOCS",
    "OPENCORPORATES_ID_RE",
    "PREDICATE_BY_FUND_RR_TYPE",
    "PREDICATE_BY_RR_TYPE",
    "RULING_PARENT_CYCLE_HELD",
    "RULING_STATUS_HELD",
    "RULING_UNCORROBORATED_HELD",
    "SEC_EDGAR_GLEIF_RA_CODE",
    "SENTINEL_RA_CODES",
    "GleifRrConnector",
    "format_gleif_ra_entity",
]
