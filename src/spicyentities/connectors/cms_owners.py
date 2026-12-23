"""Declarative Wave 3A connector for CMS PECOS Healthcare Ownership, CHOW, MA Plans, and live Medicare Provider Org NPIs.

Consumes pinned Parquet snapshots from ``spicy-regs``:
- ``cms_provider_enrollments`` (PECOS Hospital / SNF / HHA / Hospice enrollments)
- ``cms_provider_owners`` (PECOS All Owners & CHOW Owners)
- ``cms_provider_chows`` (PECOS Change of Ownership transitions)
- ``cms_ma_plan_parents`` (CMS Medicare Advantage / Part D Contract Parent Organizations)
- ``cms_medicare_provider`` (ALREADY-LIVE R2 generation filtered strictly to ``entity_type = 'O'``)

Hard privacy, identity, and merge-safety invariants enforced fail-closed:
1. **10-Digit Zero-Padded ``cms_pac_id`` (``guard:cms-pac-id-10-digits``):**
   Every PAC ID is zero-padded to 10 ASCII digits; ``"0000000000"``, ``>10`` digits, and
   non-numeric garbage are rejected.
2. **Strict ``TYPE - OWNER = 'I'`` Privacy Wall (``guard:cms-individual-owners-internal``):**
   Individual healthcare owners (``type_owner = 'I'``) are NEVER minted as publishable
   people or organizations and NEVER emitted in ``entity_obs``, ``id_claim``,
   ``label_claim``, or ``rel_claim``.
3. **Strict ``cms_medicare_provider`` ``entity_type = 'O'`` Filter:**
   Individual clinicians (``entity_type = 'I'``) are excluded unconditionally.
4. **Hard ``cms_ccn`` Non-Merge Key + CHOW Date Bounding (``guard:no-ccn-merge``):**
   ``cms_ccn`` NEVER anchors ``entity_obs``, NEVER carries ``is_primary = True``, and
   NEVER emits a positive merge judgement. On every CHOW where ``seller_pac_id <> buyer_pac_id``,
   the seller's ``cms_ccn`` ``id_claim`` is bounded to ``valid_through = effective_date - 1 day``,
   the buyer's ``cms_ccn`` ``id_claim`` is bounded to ``valid_from = effective_date``, and a
   directed ``cms_chow_successor_of`` edge (``buyer_pac_id -> seller_pac_id``) is emitted.
5. **Multi-PAC NPI Disambiguation (``cms-npi-multi-pac-held``) & Zero ``open_held_keys`` Collisions:**
   An NPI uniquely linked to one PAC ID and corroborated by ``cms_medicare_provider``
   (normalized name + state) attaches as an ``id_claim`` (``source_system = 'npi'``).
   Multi-PAC NPIs (such as SNF CHOWs reusing one NPI across buyer and seller) or name/state
   corroboration mismatches route to ``review_queue`` keyed strictly on
   ``left_source_system = 'npi'`` (with ``right_source_system = NULL``) and omitted from
   ``entity_obs`` / ``id_claim`` / ``label_claim`` so ``connector_engine.py``'s
   ``open_held_keys`` view NEVER blocks facility minting or Stage 4E label resolution.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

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
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

CMS_OWNERS_METHOD_VERSION = "cms-owners@1.0"
CMS_OWNERS_ACTOR = "connector:cms-owners@1.0.0"

CMS_ASSERTER_OWNERSHIP = "cms:pecos-ownership"
CMS_ASSERTER_CHOW = "cms:pecos-chow"
CMS_ASSERTER_MA_PARENTS = "cms:ma-plan-parents"

CMS_RULING_NPI_MULTI_PAC = "cms-npi-multi-pac-held"

_PAC_DIGITS_RE = re.compile(r"^[0-9]{1,10}$")
_CCN_RE = re.compile(r"^[0-9A-Z]{6}$")
_NPI_RE = re.compile(r"^[0-9]{10}$")
_CONTRACT_ID_RE = re.compile(r"^[HEMRS][0-9]{4}$")
_CORP_SUFFIX_STRIP_RE = re.compile(
    r"\b(?:inc|incorporated|corp|corporation|llc|llp|lp|ltd|limited|co|company|pc|pa|pllc)\b"
)
_MULTI_SPACE_RE = re.compile(r"\s+")

CMS_OWNERS_VISUAL_REVIEW_REF = RawVisualReviewRef(
    ticket_id="ss-3a-cms",
    review_doc_path="evaluation/visual-reviews/cms-ownership.md",
    original_path="raw/cms-ownership/Hospital_Owners_2026.11.12.csv",
    original_sha256="0" * 64,
    locator_or_page="Hospital_Owners_2026.11.12.csv#record=2",
    viewed_image_path="evaluation/visual-reviews/cms-ownership-sample.png",
    sample_limits=(
        "Pending 3-INT bulk download visual review of retained PECOS Hospital/SNF/HHA/Hospice "
        "Enrollments, All Owners, CHOW, and MA Plan Parent CSV drops (live catalog/header probe "
        "verified 2026-12-23 on data.cms.gov)."
    ),
    disposition="unresolved_gap",
)


def _connect_duckdb(scratch_dir: Path | None = None) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    if scratch_dir is not None:
        scratch_dir.mkdir(parents=True, exist_ok=True)
        quoted = str(scratch_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{quoted}'")
    return con


def _register_parquet_glob_safe(con: duckdb.DuckDBPyConnection, view_name: str, path: Path) -> None:
    raw = str(path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _norm_pac_id(raw: object) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not _PAC_DIGITS_RE.fullmatch(text):
        return None
    if int(text) <= 0:
        return None
    return text.zfill(10)


def _norm_ccn(raw: object) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip().upper()
    return text if _CCN_RE.fullmatch(text) else None


def _norm_npi(raw: object) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip()
    return text if _NPI_RE.fullmatch(text) else None


def _norm_state(raw: object) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip().upper()
    return text if len(text) == 2 and text.isalpha() else None


def _norm_text(raw: object) -> str:
    if raw is None:
        return ""
    return _MULTI_SPACE_RE.sub(" ", str(raw).replace("\x00", " ")).strip()


def _bridge_name_key(raw: str) -> str:
    base = normalize_name(raw)
    if not base:
        return ""
    stripped = _CORP_SUFFIX_STRIP_RE.sub(" ", base)
    return _MULTI_SPACE_RE.sub(" ", stripped).strip() or base


def _parse_date(raw: object) -> date | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, date):
        return raw
    text = str(raw).strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y"):
        try:
            return datetime.strptime(text[:10], fmt).date()
        except ValueError:
            continue
    return None


def _json_compact(payload: dict[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


def _classify_owner_predicate(role_code: str, role_text: str) -> str:
    code = role_code.strip()
    upper = role_text.upper()
    if code == "35" or "INDIRECT OWNERSHIP" in upper:
        return "cms_indirect_owner_of"
    if code == "34" or ("DIRECT OWNERSHIP" in upper and "INDIRECT" not in upper):
        return "cms_direct_owner_of"
    return "cms_managing_control_of"


def _classify_owner_org_kind(row: dict[str, Any]) -> str:
    if row.get("is_private_equity") is True:
        return "private_equity_firm"
    if row.get("is_reit") is True:
        return "reit"
    if row.get("is_holding_company") is True:
        return "holding_company"
    if row.get("is_investment_firm") is True:
        return "investment_firm"
    if row.get("is_management_services_co") is True:
        return "management_services_company"
    return "healthcare_organization"


def _format_owner_role_detail(row: dict[str, Any]) -> str:
    parts: list[str] = []
    role_text = _norm_text(row.get("owner_role_text"))
    role_code = _norm_text(row.get("owner_role_code"))
    if role_text:
        parts.append(role_text)
    elif role_code:
        parts.append(f"role_code={role_code}")
    pct = row.get("percentage_ownership")
    if pct is not None and str(pct).strip() != "":
        if isinstance(pct, Decimal):
            parts.append(f"pct={pct:.2f}")
        else:
            parts.append(f"pct={Decimal(str(pct)):.2f}")
    flag_tags: list[str] = []
    for col, tag in (
        ("is_private_equity", "PE"),
        ("is_reit", "REIT"),
        ("is_holding_company", "HOLDING"),
        ("is_investment_firm", "INVESTMENT"),
        ("is_management_services_co", "MGMT_CO"),
        ("is_chain_home_office", "CHAIN_HOME_OFFICE"),
    ):
        if row.get(col) is True:
            flag_tags.append(tag)
    if flag_tags:
        parts.append("flags=" + "|".join(flag_tags))
    return ";".join(parts) if parts else "PECOS_OWNER"


@dataclass
class CmsOwnersConnector:
    """Declarative connector for CMS PECOS ownership, CHOW, MA plan parents, and org Medicare providers."""

    enrollments_pin: ConnectorInputPin | None = None
    owners_pin: ConnectorInputPin | None = None
    chows_pin: ConnectorInputPin | None = None
    ma_parents_pin: ConnectorInputPin | None = None
    medicare_provider_pin: ConnectorInputPin | None = None

    name: str = "cms-owners"
    version: str = "1.0.0"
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
                "Consumes CMS PECOS ownership/CHOW/MA plan tables and live cms_medicare_provider "
                "restricted strictly to entity_type='O'. Omits TYPE-OWNER='I' individual owners and "
                "entity_type='I' clinicians completely, enforces cms_ccn as a hard NON_MERGE_KEY_SYSTEMS "
                "date-bounded attribute, and holds multi-PAC NPIs cleanly without colliding with open_held_keys."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=lambda: CMS_OWNERS_VISUAL_REVIEW_REF)
    lineage_entry_ref: str = "evaluation/lineage.md#cms-pecos-ownership"
    identifier_systems: tuple[str, ...] = (
        "cms_pac_id",
        "cms_ccn",
        "npi",
        "sam",
        "sec",
    )
    relationship_types: tuple[str, ...] = (
        "cms_direct_owner_of",
        "cms_indirect_owner_of",
        "cms_managing_control_of",
        "cms_chow_successor_of",
        "cms_ma_parent_of",
    )
    asserters: tuple[str, ...] = (
        CMS_ASSERTER_OWNERSHIP,
        CMS_ASSERTER_CHOW,
        CMS_ASSERTER_MA_PARENTS,
    )

    def _resolve_pins(self, ctx: ConnectorContext) -> dict[str, ConnectorInputPin]:
        candidates = {
            "cms_provider_enrollments": self.enrollments_pin or ctx.input_pins.get("cms_provider_enrollments"),
            "cms_provider_owners": self.owners_pin or ctx.input_pins.get("cms_provider_owners"),
            "cms_provider_chows": self.chows_pin or ctx.input_pins.get("cms_provider_chows"),
            "cms_ma_plan_parents": self.ma_parents_pin or ctx.input_pins.get("cms_ma_plan_parents"),
            "cms_medicare_provider": self.medicare_provider_pin or ctx.input_pins.get("cms_medicare_provider"),
        }
        resolved = {k: v for k, v in candidates.items() if v is not None}
        if not resolved:
            raise ValueError(
                "CmsOwnersConnector requires at least one pinned CMS input "
                "(cms_provider_enrollments, cms_provider_owners, cms_provider_chows, "
                "cms_ma_plan_parents, or cms_medicare_provider)"
            )
        return resolved

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        pins = self._resolve_pins(ctx)
        verified_shas: dict[str, str] = {}
        ordered_pins: list[ConnectorInputPin] = []
        for key in sorted(pins):
            pin = pins[key]
            actual_sha, _ = verify_input_pin(pin)
            verified_shas[key] = actual_sha
            ordered_pins.append(pin)

        created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        # Load read-only base identifier lookups via DuckDB (glob-safe, 2GB / 3 threads).
        base_pac_ids: dict[str, str] = {}
        base_org_npis: dict[str, str] = {}
        base_person_npis: set[str] = set()
        base_sec_ids: set[str] = set()
        base_sam_ids: set[str] = set()

        enr_rows: list[dict[str, Any]] = []
        owner_rows: list[dict[str, Any]] = []
        chow_rows: list[dict[str, Any]] = []
        ma_rows: list[dict[str, Any]] = []
        med_org_rows: list[dict[str, Any]] = []

        con = _connect_duckdb(ctx.scratch_dir / "duckdb-tmp")
        try:
            ids_path = ctx.base_tables.get("linked/entity-identifiers")
            if ids_path is not None and ids_path.exists():
                _register_parquet_glob_safe(con, "base_ids", ids_path)
                for kind, sys_name, ident, org_id in con.execute(
                    """
                    SELECT entity_kind, source_system, source_identifier, org_id
                    FROM base_ids
                    WHERE source_system IN ('cms_pac_id', 'npi', 'nppes', 'sec', 'sam')
                    """
                ).fetchall():
                    if kind == "organization" and sys_name == "cms_pac_id" and org_id is not None:
                        base_pac_ids[str(ident)] = str(org_id)
                    elif kind == "organization" and sys_name == "npi" and org_id is not None:
                        base_org_npis[str(ident)] = str(org_id)
                    elif kind == "person" and sys_name == "nppes":
                        base_person_npis.add(str(ident))
                    elif kind == "organization" and sys_name == "sec":
                        base_sec_ids.add(str(ident))
                    elif kind == "organization" and sys_name == "sam":
                        base_sam_ids.add(str(ident))

            if "cms_provider_enrollments" in pins:
                _register_parquet_glob_safe(con, "raw_enr", pins["cms_provider_enrollments"].path)
                enr_rows = (
                    con.execute("SELECT * FROM raw_enr ORDER BY pac_id, enrollment_id")
                    .to_arrow_table()
                    .to_pylist()
                )

            if "cms_provider_owners" in pins:
                _register_parquet_glob_safe(con, "raw_owners", pins["cms_provider_owners"].path)
                # HARD PRIVACY WALL: filter strictly to organization owners ('O') in SQL BEFORE reading into Python!
                owner_rows = (
                    con.execute(
                        """
                        SELECT *
                        FROM raw_owners
                        WHERE upper(trim(coalesce(type_owner::VARCHAR, ''))) = 'O'
                        ORDER BY enrollee_pac_id, owner_pac_id, ownership_record_id
                        """
                    )
                    .to_arrow_table()
                    .to_pylist()
                )

            if "cms_provider_chows" in pins:
                _register_parquet_glob_safe(con, "raw_chows", pins["cms_provider_chows"].path)
                chow_rows = (
                    con.execute(
                        "SELECT * FROM raw_chows ORDER BY effective_date, seller_pac_id, buyer_pac_id, chow_id"
                    )
                    .to_arrow_table()
                    .to_pylist()
                )

            if "cms_ma_plan_parents" in pins:
                _register_parquet_glob_safe(con, "raw_ma", pins["cms_ma_plan_parents"].path)
                ma_rows = (
                    con.execute("SELECT * FROM raw_ma ORDER BY plan_year, contract_id, legal_entity_name")
                    .to_arrow_table()
                    .to_pylist()
                )

            if "cms_medicare_provider" in pins:
                _register_parquet_glob_safe(con, "raw_med", pins["cms_medicare_provider"].path)
                # HARD PRIVACY WALL: filter live cms_medicare_provider strictly to entity_type = 'O'
                # (exclude ALL entity_type = 'I' individual clinicians!).
                med_org_rows = (
                    con.execute(
                        """
                        SELECT
                            trim(coalesce(npi::VARCHAR, '')) AS npi,
                            trim(coalesce(last_or_organization_name::VARCHAR, '')) AS org_name,
                            trim(coalesce(city::VARCHAR, '')) AS city,
                            upper(trim(coalesce(state::VARCHAR, ''))) AS state,
                            trim(coalesce(zip5::VARCHAR, '')) AS zip5,
                            trim(coalesce(specialty::VARCHAR, '')) AS specialty,
                            upper(trim(coalesce(country::VARCHAR, ''))) AS country
                        FROM raw_med
                        WHERE upper(trim(coalesce(entity_type::VARCHAR, ''))) = 'O'
                        ORDER BY npi, org_name
                        """
                    )
                    .to_arrow_table()
                    .to_pylist()
                )
        finally:
            con.close()

        # ------------------------------------------------------------------
        # 1. Index Medicare Provider entity_type='O' orgs by valid 10-digit NPI
        # ------------------------------------------------------------------
        med_by_npi: dict[str, dict[str, Any]] = {}
        for row in med_org_rows:
            npi = _norm_npi(row.get("npi"))
            org_name = _norm_text(row.get("org_name"))
            if not npi or not org_name or npi in base_person_npis:
                continue
            if npi not in med_by_npi:
                med_by_npi[npi] = {
                    "npi": npi,
                    "org_name": org_name,
                    "name_key": _bridge_name_key(org_name),
                    "state": _norm_state(row.get("state")),
                    "city": _norm_text(row.get("city")) or None,
                    "zip5": _norm_text(row.get("zip5")) or None,
                    "specialty": _norm_text(row.get("specialty")) or None,
                    "country": "US" if (row.get("country") in ("", "US") or _norm_state(row.get("state"))) else row.get("country"),
                }

        # ------------------------------------------------------------------
        # 2. Collect Tier-1 enrolled facilities & CHOW operators by 10-digit PAC ID
        # ------------------------------------------------------------------
        tier1_pac_info: dict[str, dict[str, Any]] = {}
        pac_dbas: dict[str, set[tuple[str, str]]] = {}  # pac_id -> {(dba_name, sha)}
        npi_to_pacs: dict[str, set[str]] = {}
        pac_ccn_sources: dict[tuple[str, str], dict[str, Any]] = {}  # (pac_id, ccn) -> metadata

        enr_sha = verified_shas.get("cms_provider_enrollments", "")
        chow_sha = verified_shas.get("cms_provider_chows", "")
        owner_sha = verified_shas.get("cms_provider_owners", "")
        ma_sha = verified_shas.get("cms_ma_plan_parents", "")
        med_sha = verified_shas.get("cms_medicare_provider", "")

        for row in enr_rows:
            pac_id = _norm_pac_id(row.get("pac_id"))
            legal_name = _norm_text(row.get("legal_name"))
            if not pac_id or not legal_name:
                continue
            dba_name = _norm_text(row.get("dba_name"))
            state = _norm_state(row.get("state"))
            ccn = _norm_ccn(row.get("ccn"))
            npi = _norm_npi(row.get("npi"))
            enrollment_id = _norm_text(row.get("enrollment_id"))
            provider_type = _norm_text(row.get("provider_type")) or "facility"

            if pac_id not in tier1_pac_info:
                tier1_pac_info[pac_id] = {
                    "pac_id": pac_id,
                    "canonical_name": legal_name,
                    "dba_names": set(),
                    "state": state,
                    "country": "US",
                    "source_sha256": enr_sha,
                    "evidence_locator": (
                        f"spicy-regs:cms_provider_enrollments@sha256:{enr_sha}#"
                        + _json_compact(
                            {
                                "enrollment_id": enrollment_id,
                                "pac_id": pac_id,
                                "provider_type": provider_type,
                            }
                        )
                    ),
                }
            if dba_name and dba_name.casefold() != tier1_pac_info[pac_id]["canonical_name"].casefold():
                tier1_pac_info[pac_id]["dba_names"].add(dba_name)
                pac_dbas.setdefault(pac_id, set()).add((dba_name, enr_sha))

            if npi and npi not in base_person_npis:
                npi_to_pacs.setdefault(npi, set()).add(pac_id)
            if ccn:
                pac_ccn_sources.setdefault(
                    (pac_id, ccn),
                    {
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": enr_sha,
                        "evidence_locator": (
                            f"spicy-regs:cms_provider_enrollments@sha256:{enr_sha}#"
                            + _json_compact({"ccn": ccn, "enrollment_id": enrollment_id, "pac_id": pac_id})
                        ),
                    },
                )

        # Process CHOW buyer/seller transitions:
        # - NEVER merge seller & buyer on shared CCN!
        # - Bound seller cms_ccn valid_through = effective_date - 1 day
        # - Bound buyer cms_ccn valid_from = effective_date
        # - Emit cms_chow_successor_of (buyer_pac_id -> seller_pac_id)
        chow_seller_end: dict[tuple[str, str], date] = {}
        chow_buyer_start: dict[tuple[str, str], date] = {}
        chow_rel_rows: list[dict[str, Any]] = []
        seen_chow_keys: set[tuple[str, str, date]] = set()

        for row in chow_rows:
            seller_pac = _norm_pac_id(row.get("seller_pac_id"))
            buyer_pac = _norm_pac_id(row.get("buyer_pac_id"))
            eff_date = _parse_date(row.get("effective_date"))
            if not seller_pac or not buyer_pac or eff_date is None:
                continue
            seller_name = _norm_text(row.get("seller_name"))
            buyer_name = _norm_text(row.get("buyer_name"))
            seller_ccn = _norm_ccn(row.get("seller_ccn")) or _norm_ccn(row.get("ccn"))
            buyer_ccn = _norm_ccn(row.get("buyer_ccn")) or _norm_ccn(row.get("ccn"))
            primary_ccn = _norm_ccn(row.get("ccn")) or buyer_ccn or seller_ccn
            seller_npi = _norm_npi(row.get("seller_npi"))
            buyer_npi = _norm_npi(row.get("buyer_npi"))
            chow_id = _norm_text(row.get("chow_id"))
            chow_type = _norm_text(row.get("chow_type")) or "CH"
            provider_type = _norm_text(row.get("provider_type")) or "facility"
            rel_date = _parse_date(row.get("release_date")) or eff_date

            # Ensure both buyer & seller PAC IDs exist in tier1_pac_info so CHOW endpoints resolve!
            if seller_pac not in tier1_pac_info and seller_name:
                tier1_pac_info[seller_pac] = {
                    "pac_id": seller_pac,
                    "canonical_name": seller_name,
                    "dba_names": set(),
                    "state": None,
                    "country": "US",
                    "source_sha256": chow_sha,
                    "evidence_locator": (
                        f"spicy-regs:cms_provider_chows@sha256:{chow_sha}#"
                        + _json_compact({"chow_id": chow_id, "pac_id": seller_pac, "role": "seller"})
                    ),
                }
            if buyer_pac not in tier1_pac_info and buyer_name:
                tier1_pac_info[buyer_pac] = {
                    "pac_id": buyer_pac,
                    "canonical_name": buyer_name,
                    "dba_names": set(),
                    "state": None,
                    "country": "US",
                    "source_sha256": chow_sha,
                    "evidence_locator": (
                        f"spicy-regs:cms_provider_chows@sha256:{chow_sha}#"
                        + _json_compact({"chow_id": chow_id, "pac_id": buyer_pac, "role": "buyer"})
                    ),
                }

            # Track NPI-to-PAC links from CHOW too (catches buyer/seller shared-NPI CHOWs!).
            if seller_npi and seller_npi not in base_person_npis:
                npi_to_pacs.setdefault(seller_npi, set()).add(seller_pac)
            if buyer_npi and buyer_npi not in base_person_npis:
                npi_to_pacs.setdefault(buyer_npi, set()).add(buyer_pac)

            if seller_pac == buyer_pac:
                # Same legal operator re-enrollment; never emit a self-loop edge.
                continue

            # Bound seller & buyer CCN intervals when seller_pac <> buyer_pac!
            seller_end = eff_date - timedelta(days=1)
            if seller_ccn:
                prev_end = chow_seller_end.get((seller_pac, seller_ccn))
                if prev_end is None or seller_end < prev_end:
                    chow_seller_end[(seller_pac, seller_ccn)] = seller_end
                pac_ccn_sources.setdefault(
                    (seller_pac, seller_ccn),
                    {
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": chow_sha,
                        "evidence_locator": (
                            f"spicy-regs:cms_provider_chows@sha256:{chow_sha}#"
                            + _json_compact(
                                {
                                    "ccn": seller_ccn,
                                    "chow_id": chow_id,
                                    "effective_date": eff_date.isoformat(),
                                    "role": "seller",
                                    "seller_pac_id": seller_pac,
                                }
                            )
                        ),
                    },
                )
            if buyer_ccn:
                prev_start = chow_buyer_start.get((buyer_pac, buyer_ccn))
                if prev_start is None or eff_date < prev_start:
                    chow_buyer_start[(buyer_pac, buyer_ccn)] = eff_date
                pac_ccn_sources.setdefault(
                    (buyer_pac, buyer_ccn),
                    {
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": chow_sha,
                        "evidence_locator": (
                            f"spicy-regs:cms_provider_chows@sha256:{chow_sha}#"
                            + _json_compact(
                                {
                                    "buyer_pac_id": buyer_pac,
                                    "ccn": buyer_ccn,
                                    "chow_id": chow_id,
                                    "effective_date": eff_date.isoformat(),
                                    "role": "buyer",
                                }
                            )
                        ),
                    },
                )

            chow_edge_key = (buyer_pac, seller_pac, eff_date)
            if chow_edge_key in seen_chow_keys:
                continue
            seen_chow_keys.add(chow_edge_key)
            chow_rel_rows.append(
                {
                    "relationship_type": "cms_chow_successor_of",
                    "subject_kind": "organization",
                    "subject_system": "cms_pac_id",
                    "subject_identifier": buyer_pac,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "cms_pac_id",
                    "object_identifier": seller_pac,
                    "object_mention_text": None,
                    "valid_from": eff_date,
                    "valid_through": None,
                    "validity_basis": "stated",
                    "first_observed_on": min(eff_date, rel_date),
                    "last_observed_on": max(eff_date, rel_date),
                    "observation_count": 1,
                    "role_detail": f"chow_type={chow_type};provider_type={provider_type}"
                    + (f";ccn={primary_ccn}" if primary_ccn else ""),
                    "asserted_by": CMS_ASSERTER_CHOW,
                    "method_version": CMS_OWNERS_METHOD_VERSION,
                    "evidence_locator": (
                        f"spicy-regs:cms_provider_chows@sha256:{chow_sha}#"
                        + _json_compact(
                            {
                                "buyer_pac_id": buyer_pac,
                                "ccn": primary_ccn,
                                "chow_id": chow_id,
                                "chow_type": chow_type,
                                "effective_date": eff_date.isoformat(),
                                "seller_pac_id": seller_pac,
                            }
                        )
                    ),
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": chow_sha,
                }
            )

        # ------------------------------------------------------------------
        # 3. Process corporate owners (type_owner == 'O' ONLY) -> Tier-2 shells & ownership edges
        # ------------------------------------------------------------------
        tier2_owner_info: dict[str, dict[str, Any]] = {}
        owner_rel_by_key: dict[tuple[str, str, str, date], dict[str, Any]] = {}

        for row in owner_rows:
            # Belt-and-suspenders Python privacy wall: NEVER admit anything other than 'O'.
            if str(row.get("type_owner") or "").strip().upper() != "O":
                continue
            enrollee_pac = _norm_pac_id(row.get("enrollee_pac_id"))
            owner_pac = _norm_pac_id(row.get("owner_pac_id"))
            owner_name = _norm_text(row.get("owner_org_name"))
            if not enrollee_pac or not owner_pac or not owner_name:
                continue
            if enrollee_pac == owner_pac:
                # Self-ownership row (observed in live CMS CHOW owners); never emit self-loop.
                continue

            # Ensure enrollee exists in tier1 or base; if absent from enrollments table, register Tier-1
            # only if we have a name, else skip unresolvable orphan edge.
            if enrollee_pac not in tier1_pac_info and enrollee_pac not in base_pac_ids:
                fallback_name = _norm_text(row.get("enrollee_name"))
                if not fallback_name:
                    continue
                tier1_pac_info[enrollee_pac] = {
                    "pac_id": enrollee_pac,
                    "canonical_name": fallback_name,
                    "dba_names": set(),
                    "state": None,
                    "country": "US",
                    "source_sha256": owner_sha,
                    "evidence_locator": (
                        f"spicy-regs:cms_provider_owners@sha256:{owner_sha}#"
                        + _json_compact({"enrollee_pac_id": enrollee_pac})
                    ),
                }

            # Register corporate owner as Tier-2 ref_org when not already an enrolled Tier-1 facility or base org.
            if owner_pac not in tier1_pac_info and owner_pac not in base_pac_ids:
                if not ctx.allow_tier2_mint:
                    continue
                if owner_pac not in tier2_owner_info:
                    tier2_owner_info[owner_pac] = {
                        "pac_id": owner_pac,
                        "canonical_name": owner_name,
                        "role_or_kind": _classify_owner_org_kind(row),
                        "state": _norm_state(row.get("owner_state")),
                        "country": "US",
                        "source_sha256": owner_sha,
                        "evidence_locator": (
                            f"spicy-regs:cms_provider_owners@sha256:{owner_sha}#"
                            + _json_compact(
                                {
                                    "owner_pac_id": owner_pac,
                                    "ownership_record_id": _norm_text(row.get("ownership_record_id")),
                                    "type_owner": "O",
                                }
                            )
                        ),
                    }
                else:
                    # Upgrade generic healthcare_organization tag if another row marks PE/REIT/holding.
                    if tier2_owner_info[owner_pac]["role_or_kind"] == "healthcare_organization":
                        tier2_owner_info[owner_pac]["role_or_kind"] = _classify_owner_org_kind(row)

            pred = _classify_owner_predicate(
                _norm_text(row.get("owner_role_code")),
                _norm_text(row.get("owner_role_text")),
            )
            assoc_date = _parse_date(row.get("association_date"))
            rel_date = _parse_date(row.get("release_date")) or ctx.as_of
            if assoc_date is not None:
                valid_from = assoc_date
                validity_basis = "stated"
            else:
                valid_from = rel_date
                validity_basis = "snapshot"

            edge_key = (pred, owner_pac, enrollee_pac, valid_from)
            if edge_key in owner_rel_by_key:
                existing = owner_rel_by_key[edge_key]
                existing["observation_count"] += 1
                existing["first_observed_on"] = min(existing["first_observed_on"], valid_from, rel_date)
                existing["last_observed_on"] = max(existing["last_observed_on"], valid_from, rel_date)
                continue

            owner_rel_by_key[edge_key] = {
                "relationship_type": pred,
                "subject_kind": "organization",
                "subject_system": "cms_pac_id",
                "subject_identifier": owner_pac,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": "cms_pac_id",
                "object_identifier": enrollee_pac,
                "object_mention_text": None,
                "valid_from": valid_from,
                "valid_through": None,
                "validity_basis": validity_basis,
                "first_observed_on": min(valid_from, rel_date),
                "last_observed_on": max(valid_from, rel_date),
                "observation_count": 1,
                "role_detail": _format_owner_role_detail(row),
                "asserted_by": CMS_ASSERTER_OWNERSHIP,
                "method_version": CMS_OWNERS_METHOD_VERSION,
                "evidence_locator": (
                    f"spicy-regs:cms_provider_owners@sha256:{owner_sha}#"
                    + _json_compact(
                        {
                            "enrollee_pac_id": enrollee_pac,
                            "enrollment_id": _norm_text(row.get("enrollment_id")),
                            "owner_pac_id": owner_pac,
                            "ownership_record_id": _norm_text(row.get("ownership_record_id")),
                            "type_owner": "O",
                        }
                    )
                ),
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": owner_sha,
            }

        owner_rel_rows = list(owner_rel_by_key.values())

        # ------------------------------------------------------------------
        # 4. Multi-PAC NPI disambiguation & Medicare Provider org NPI enrichment
        #    (Key review_queue holds STRICTLY on left_source_system='npi', right=NULL
        #     so open_held_keys NEVER collides with cms_pac_id entity_obs/label_claim!)
        # ------------------------------------------------------------------
        id_claim_rows: list[dict[str, Any]] = []
        queue_rows: list[dict[str, Any]] = []
        held_npis: set[str] = set()
        attached_npis: set[str] = set()

        for npi, pacs in sorted(npi_to_pacs.items()):
            sorted_pacs = sorted(pacs)
            pin_sha_for_npi = enr_sha or chow_sha or med_sha
            if len(sorted_pacs) > 1:
                held_npis.add(npi)
                queue_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "npi",
                        "left_source_identifier": npi,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "hold",
                        "evidence_grade": None,
                        "method_version": CMS_OWNERS_METHOD_VERSION,
                        "actor": CMS_OWNERS_ACTOR,
                        "created_at": created_at,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"NPI {npi} appears across {len(sorted_pacs)} distinct CMS PAC IDs "
                            f"({', '.join(sorted_pacs)}); held without auto-attaching or merging"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "cms-npi-multi-pac",
                        "reason": "Single NPI maps to multiple distinct CMS PAC IDs (e.g. CHOW transfer)",
                        "locator": (
                            f"spicy-regs:cms_provider_enrollments@sha256:{pin_sha_for_npi}#"
                            + _json_compact({"npi": npi, "pac_ids": sorted_pacs})
                        ),
                        "disposition": "held",
                        "ruling": CMS_RULING_NPI_MULTI_PAC,
                        "source_sha256": pin_sha_for_npi,
                    }
                )
                continue

            pac_id = sorted_pacs[0]
            if npi in base_org_npis:
                if base_org_npis[npi] == base_pac_ids.get(pac_id):
                    # Already linked to the exact same base org; no duplicate claim or hold needed.
                    attached_npis.add(npi)
                    continue
                # Already owned by a distinct base org; hold on npi without auto-merge.
                held_npis.add(npi)
                queue_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "npi",
                        "left_source_identifier": npi,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "hold",
                        "evidence_grade": None,
                        "method_version": CMS_OWNERS_METHOD_VERSION,
                        "actor": CMS_OWNERS_ACTOR,
                        "created_at": created_at,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"NPI {npi} is already indexed on base org {base_org_npis[npi]}; "
                            f"held against PECOS PAC ID {pac_id} without auto-merge"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "cms-npi-multi-pac",
                        "reason": "NPI already indexed on an existing base organization",
                        "locator": (
                            f"spicy-regs:cms_provider_enrollments@sha256:{pin_sha_for_npi}#"
                            + _json_compact({"base_org_id": base_org_npis[npi], "npi": npi, "pac_id": pac_id})
                        ),
                        "disposition": "held",
                        "ruling": CMS_RULING_NPI_MULTI_PAC,
                        "source_sha256": pin_sha_for_npi,
                    }
                )
                continue

            pac_meta = tier1_pac_info.get(pac_id)
            med_meta = med_by_npi.get(npi)
            if med_meta is not None and pac_meta is not None:
                # Corroborate normalized name (legal or DBA) + state agreement before attaching!
                pac_name_keys = {_bridge_name_key(pac_meta["canonical_name"])}
                for dba in pac_meta["dba_names"]:
                    pac_name_keys.add(_bridge_name_key(dba))
                pac_name_keys.discard("")
                name_ok = bool(med_meta["name_key"] and med_meta["name_key"] in pac_name_keys)
                state_ok = (
                    pac_meta["state"] is None
                    or med_meta["state"] is None
                    or pac_meta["state"] == med_meta["state"]
                )
                if not (name_ok and state_ok):
                    held_npis.add(npi)
                    queue_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "npi",
                            "left_source_identifier": npi,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "hold",
                            "evidence_grade": None,
                            "method_version": CMS_OWNERS_METHOD_VERSION,
                            "actor": CMS_OWNERS_ACTOR,
                            "created_at": created_at,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"NPI {npi} name/state mismatch between cms_medicare_provider "
                                f"({med_meta['org_name']}/{med_meta['state']}) and PECOS PAC {pac_id} "
                                f"({pac_meta['canonical_name']}/{pac_meta['state']})"
                            ),
                            "audience": "internal_evidence_only",
                            "category": "cms-npi-multi-pac",
                            "reason": "CMS Medicare Provider org NPI disagrees with PECOS enrollment name or state",
                            "locator": (
                                f"spicy-regs:cms_medicare_provider@sha256:{med_sha}#"
                                + _json_compact({"npi": npi, "pac_id": pac_id})
                            ),
                            "disposition": "held",
                            "ruling": CMS_RULING_NPI_MULTI_PAC,
                            "source_sha256": med_sha,
                        }
                    )
                    continue
                grade = "E1"
                npi_claim_sha = med_sha or pin_sha_for_npi
                npi_locator = (
                    f"spicy-regs:cms_medicare_provider@sha256:{npi_claim_sha}#"
                    + _json_compact({"corroborated_pac_id": pac_id, "entity_type": "O", "npi": npi})
                )
            else:
                grade = "E2"
                npi_claim_sha = pin_sha_for_npi
                npi_locator = (
                    f"spicy-regs:cms_provider_enrollments@sha256:{npi_claim_sha}#"
                    + _json_compact({"npi": npi, "pac_id": pac_id})
                )

            attached_npis.add(npi)
            id_claim_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": "cms_pac_id",
                    "anchor_identifier": pac_id,
                    "source_system": "npi",
                    "source_identifier": npi,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": grade,
                    "method_version": CMS_OWNERS_METHOD_VERSION,
                    "source_sha256": npi_claim_sha,
                    "evidence_locator": npi_locator,
                }
            )

        # ------------------------------------------------------------------
        # 5. Emit dated cms_ccn non-merge secondary id_claims (CHOW date-bounded!)
        # ------------------------------------------------------------------
        for (pac_id, ccn), meta in sorted(pac_ccn_sources.items()):
            v_from = chow_buyer_start.get((pac_id, ccn), meta["valid_from"])
            v_through = chow_seller_end.get((pac_id, ccn), meta["valid_through"])
            if v_from is not None and v_through is not None and v_from > v_through:
                # Same-day double CHOW clamp so valid_from <= valid_through never fails!
                v_through = v_from
            id_claim_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": "cms_pac_id",
                    "anchor_identifier": pac_id,
                    "source_system": "cms_ccn",
                    "source_identifier": ccn,
                    "is_primary": False,
                    "valid_from": v_from,
                    "valid_through": v_through,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": CMS_OWNERS_METHOD_VERSION,
                    "source_sha256": meta["source_sha256"],
                    "evidence_locator": meta["evidence_locator"],
                }
            )

        # ------------------------------------------------------------------
        # 6. Build entity_obs & label_claim tables (Tier-1 facilities + Tier-1 Part B org NPIs + Tier-2 owners)
        # ------------------------------------------------------------------
        obs_rows: list[dict[str, Any]] = []
        label_rows: list[dict[str, Any]] = []

        for pac_id in sorted(tier1_pac_info):
            if pac_id in base_pac_ids:
                continue
            info = tier1_pac_info[pac_id]
            norm_name = normalize_name(info["canonical_name"]) or info["canonical_name"].lower()
            obs_rows.append(
                {
                    "obs_key": f"cms-pac-t1:{pac_id}",
                    "entity_kind": "organization",
                    "anchor_system": "cms_pac_id",
                    "anchor_identifier": pac_id,
                    "canonical_name": info["canonical_name"],
                    "normalized_name": norm_name,
                    "role_or_kind": "healthcare_organization",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": info["state"],
                    "country": info["country"],
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier1_minted",
                    "source_sha256": info["source_sha256"],
                    "evidence_locator": info["evidence_locator"],
                }
            )
            for dba_name, dba_sha in sorted(pac_dbas.get(pac_id, set())):
                label_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "cms_pac_id",
                        "anchor_identifier": pac_id,
                        "label_kind": "dba",
                        "label": dba_name,
                        "tenure": 0,
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": dba_sha,
                    }
                )

        # Standalone cms_medicare_provider entity_type='O' org NPIs not linked to a PECOS PAC ID or held!
        for npi in sorted(med_by_npi):
            if npi in attached_npis or npi in held_npis or npi in base_org_npis:
                continue
            med = med_by_npi[npi]
            norm_name = normalize_name(med["org_name"]) or med["org_name"].lower()
            obs_rows.append(
                {
                    "obs_key": f"cms-med-org-npi:{npi}",
                    "entity_kind": "organization",
                    "anchor_system": "npi",
                    "anchor_identifier": npi,
                    "canonical_name": med["org_name"],
                    "normalized_name": norm_name,
                    "role_or_kind": "healthcare_organization",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": med["state"],
                    "country": med["country"],
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier1_minted",
                    "source_sha256": med_sha,
                    "evidence_locator": (
                        f"spicy-regs:cms_medicare_provider@sha256:{med_sha}#"
                        + _json_compact(
                            {
                                "entity_type": "O",
                                "npi": npi,
                                "specialty": med["specialty"],
                            }
                        )
                    ),
                }
            )

        # Tier-2 corporate owner shells (non-enrollee PE/REIT/holding/LLC owners, type_owner='O' ONLY)
        for pac_id in sorted(tier2_owner_info):
            info = tier2_owner_info[pac_id]
            norm_name = normalize_name(info["canonical_name"]) or info["canonical_name"].lower()
            obs_rows.append(
                {
                    "obs_key": f"cms-pac-t2:{pac_id}",
                    "entity_kind": "organization",
                    "anchor_system": "cms_pac_id",
                    "anchor_identifier": pac_id,
                    "canonical_name": info["canonical_name"],
                    "normalized_name": norm_name,
                    "role_or_kind": info["role_or_kind"],
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": info["state"],
                    "country": info["country"],
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": info["source_sha256"],
                    "evidence_locator": info["evidence_locator"],
                }
            )

        # ------------------------------------------------------------------
        # 7. Process Medicare Advantage / Part D Parent Organizations -> cms_ma_parent_of
        # ------------------------------------------------------------------
        ma_rel_rows: list[dict[str, Any]] = []
        seen_ma_edges: set[tuple[str, str, str, str, date]] = set()

        for row in ma_rows:
            cid = _norm_text(row.get("contract_id")).upper()
            if not _CONTRACT_ID_RE.fullmatch(cid):
                continue
            legal_name = _norm_text(row.get("legal_entity_name"))
            parent_name = _norm_text(row.get("parent_organization_name"))
            if not legal_name or not parent_name:
                continue
            legal_norm = normalize_name(legal_name)
            parent_norm = normalize_name(parent_name)
            if not legal_norm or not parent_norm or legal_norm == parent_norm:
                continue

            plan_year_raw = row.get("plan_year")
            if plan_year_raw is None:
                continue
            plan_year = int(plan_year_raw)
            valid_from = date(plan_year, 1, 1)
            valid_through = date(plan_year, 12, 31)
            rel_date = _parse_date(row.get("release_date")) or valid_from

            # Optional explicit external anchors if pre-corroborated (NEVER bare name merges!).
            subj_pac = _norm_pac_id(row.get("legal_entity_pac_id"))
            if subj_pac and (subj_pac in tier1_pac_info or subj_pac in base_pac_ids):
                subj_sys, subj_id, subj_mention = "cms_pac_id", subj_pac, None
            else:
                subj_sys = "org_mention"
                subj_id = mention_identifier("cms-ma-entity", legal_norm)
                subj_mention = legal_name

            parent_cik = _norm_text(row.get("parent_cik"))
            parent_uei = _norm_text(row.get("parent_uei")).upper()
            if parent_cik and parent_cik in base_sec_ids:
                obj_sys, obj_id, obj_mention = "sec", parent_cik, None
            elif parent_uei and parent_uei in base_sam_ids:
                obj_sys, obj_id, obj_mention = "sam", parent_uei, None
            else:
                obj_sys = "org_mention"
                obj_id = mention_identifier("cms-ma-parent", parent_norm)
                obj_mention = parent_name

            if subj_sys == obj_sys and subj_id == obj_id:
                continue

            edge_key = (subj_sys, subj_id, obj_sys, obj_id, valid_from)
            if edge_key in seen_ma_edges:
                continue
            seen_ma_edges.add(edge_key)

            both_indexed = subj_sys != "org_mention" and obj_sys != "org_mention"
            org_type = _norm_text(row.get("organization_type"))
            plan_type = _norm_text(row.get("plan_type"))
            detail_parts = [f"contract={cid}"]
            if org_type:
                detail_parts.append(f"org_type={org_type}")
            if plan_type:
                detail_parts.append(f"plan_type={plan_type}")

            ma_rel_rows.append(
                {
                    "relationship_type": "cms_ma_parent_of",
                    "subject_kind": "organization",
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
                    "first_observed_on": min(valid_from, rel_date),
                    "last_observed_on": max(valid_through, rel_date),
                    "observation_count": 1,
                    "role_detail": ";".join(detail_parts),
                    "asserted_by": CMS_ASSERTER_MA_PARENTS,
                    "method_version": CMS_OWNERS_METHOD_VERSION,
                    "evidence_locator": (
                        f"spicy-regs:cms_ma_plan_parents@sha256:{ma_sha}#"
                        + _json_compact({"contract_id": cid, "plan_year": plan_year})
                    ),
                    "assertion_basis": "publisher_stated" if both_indexed else "publisher_stated_name_endpoint",
                    "audience": "publishable" if both_indexed else "internal_evidence_only",
                    "source_sha256": ma_sha,
                }
            )

        all_rel_rows = [*owner_rel_rows, *chow_rel_rows, *ma_rel_rows]
        all_rel_rows.sort(
            key=lambda r: (
                r["relationship_type"],
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["valid_from"],
            )
        )
        id_claim_rows.sort(
            key=lambda r: (
                r["anchor_system"],
                r["anchor_identifier"],
                r["source_system"],
                r["source_identifier"],
            )
        )
        label_rows.sort(key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["label_kind"], r["label"]))
        queue_rows.sort(key=lambda r: (r["left_source_system"], r["left_source_identifier"], r["locator"]))

        out = ConnectorOutput(
            entity_obs=_table_from_rows(obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=_table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=_table_from_rows(all_rel_rows, REL_CLAIM_SCHEMA),
            label_claim=_table_from_rows(label_rows, LABEL_CLAIM_SCHEMA),
            judgement_or_queue=_table_from_rows(queue_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=tuple(ordered_pins),
        )
        validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="cms_owners.entity_obs")
        validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="cms_owners.id_claim")
        validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="cms_owners.rel_claim")
        validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="cms_owners.label_claim")
        validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="cms_owners.jq")
        return out


__all__ = [
    "CMS_ASSERTER_CHOW",
    "CMS_ASSERTER_MA_PARENTS",
    "CMS_ASSERTER_OWNERSHIP",
    "CMS_OWNERS_ACTOR",
    "CMS_OWNERS_METHOD_VERSION",
    "CMS_OWNERS_VISUAL_REVIEW_REF",
    "CMS_RULING_NPI_MULTI_PAC",
    "CmsOwnersConnector",
]
