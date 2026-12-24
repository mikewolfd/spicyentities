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
4. **Hard ``cms_ccn`` Non-Merge Key + Chronological CHOW Tenure Solving (``guard:no-ccn-merge``):**
   ``cms_ccn`` NEVER anchors ``entity_obs``, NEVER carries ``is_primary = True``, and
   NEVER emits a positive merge judgement. Chronological CHOW events (including chain
   ``A -> B -> C``, same-day double CHOW, and boomerang ``A -> B -> A`` transfers) compute
   exact operator CCN tenures; at most ONE ``cms_ccn`` ``id_claim`` is emitted per CCN
   strictly for the unique current active holder (preventing Stage 4A multi-target
   collisions), while complete seller-to-buyer CCN history and date bounds ride on
   directed ``cms_chow_successor_of`` edges (``buyer_pac_id -> seller_pac_id``).
5. **Multi-PAC & Multi-NPI Disambiguation (``cms-npi-multi-pac-held``) & Zero ``open_held_keys`` Collisions:**
   An NPI uniquely linked 1:1 to one PAC ID (and corroborated by ``cms_medicare_provider``
   when present) attaches as an ``id_claim`` (``source_system = 'npi'``). Multi-PAC NPIs,
   multi-NPI hospital subparts (``MULTIPLE NPI FLAG = 'Y'``), base-org NPI conflicts, and
   corroboration mismatches route to ``review_queue`` keyed strictly on
   ``left_source_system = 'npi'`` (with ``right_source_system = NULL``) and omitted from
   ``entity_obs`` / ``id_claim`` / ``label_claim`` so ``connector_engine.py``'s
   ``open_held_keys`` view NEVER blocks facility minting or Stage 4E label resolution.
6. **Base Redirect & Pre-Held Queue Hygiene:**
   Resolves ``linked/entity-identifiers`` through 1-hop ``linked/entity-redirects`` and
   honors existing open ``disposition = 'held'`` rows from ``linked/review-queue`` so
   no pre-held anchor ever receives ``entity_obs``, ``label_claim``, or ``id_claim``.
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
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors._federal_agencies import (
    corp_match_key,
    corp_match_key_sql,
    corp_stem_key,
    corp_stem_key_sql,
    is_safe_corporate_match_name,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

CMS_OWNERS_METHOD_VERSION = "cms-owners@1.0"
CMS_OWNERS_ACTOR = "connector:cms-owners@1.0.0"

CMS_ASSERTER_OWNERSHIP = "cms:pecos-ownership"
CMS_ASSERTER_CHOW = "cms:pecos-chow"
CMS_ASSERTER_MA_PARENTS = "cms:ma-plan-parents"

CMS_RULING_NPI_MULTI_PAC = "cms-npi-multi-pac-held"
CMS_RULING_CCN_MULTI_HOLDER = "cms-ccn-multi-holder-held"
CMS_MA_PLAN_SYSTEM = "cms_ma_plan"
_CMS_BASE_ID_SYSTEMS: tuple[str, ...] = (
    "cms_pac_id",
    "cms_ccn",
    "npi",
    "sam",
    "sec",
)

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


@dataclass(frozen=True, slots=True)
class CcnTenure:
    """Chronological CCN holding interval for one operator PAC ID."""

    pac_id: str
    valid_from: date | None
    valid_through: date | None
    is_active: bool


def _compute_ccn_tenures(
    chow_events: list[tuple[date, str | None, str | None]],
    enrolled_pacs: set[str],
) -> tuple[dict[str, CcnTenure], list[CcnTenure]]:
    """Compute exact per-operator CCN tenures and current active holders from ordered CHOW events.

    Each entry in ``chow_events`` is ``(effective_date, seller_pac_or_none, buyer_pac_or_none)``
    for one specific CCN. Handles simple transfers (``A -> B``), multi-hop chains
    (``A -> B -> C``), same-day double CHOWs (clamping ``valid_through = valid_from``), and
    boomerang re-acquisitions (``A -> B`` on ``d1`` then ``B -> A`` on ``d2`` so ``A`` is active
    with ``(d2, None)`` rather than corrupted to an expired interval).
    """
    ordered = sorted(
        chow_events,
        key=lambda ev: (ev[0], ev[1] or "", ev[2] or ""),
    )
    buys_by_pac: dict[str, list[date]] = {}
    sells_by_pac: dict[str, list[date]] = {}
    for eff_date, seller_pac, buyer_pac in ordered:
        if seller_pac is not None:
            sells_by_pac.setdefault(seller_pac, []).append(eff_date)
        if buyer_pac is not None:
            buys_by_pac.setdefault(buyer_pac, []).append(eff_date)

    all_pacs = sorted(set(enrolled_pacs) | set(buys_by_pac) | set(sells_by_pac))
    tenures: dict[str, CcnTenure] = {}
    active: list[CcnTenure] = []

    for pac_id in all_pacs:
        buys = buys_by_pac.get(pac_id, [])
        sells = sells_by_pac.get(pac_id, [])
        latest_buy = buys[-1] if buys else None
        latest_sell = sells[-1] if sells else None

        if latest_buy is None and latest_sell is None:
            # Enrolled with no CHOW events on this CCN.
            tenure = CcnTenure(
                pac_id=pac_id, valid_from=None, valid_through=None, is_active=True
            )
        elif latest_buy is not None and (
            latest_sell is None or latest_buy > latest_sell
        ):
            # Bought and never sold afterward (includes boomerang A -> B -> A!).
            tenure = CcnTenure(
                pac_id=pac_id, valid_from=latest_buy, valid_through=None, is_active=True
            )
        elif latest_buy is None and latest_sell is not None:
            # Original holder sold this CCN.
            tenure = CcnTenure(
                pac_id=pac_id,
                valid_from=None,
                valid_through=latest_sell - timedelta(days=1),
                is_active=False,
            )
        else:
            # Both bought and subsequently (or same-day) sold: latest_sell >= latest_buy.
            assert latest_buy is not None and latest_sell is not None
            sell_end = latest_sell - timedelta(days=1)
            if latest_sell == latest_buy:
                sell_end = latest_buy
            tenure = CcnTenure(
                pac_id=pac_id,
                valid_from=latest_buy,
                valid_through=sell_end,
                is_active=False,
            )
        tenures[pac_id] = tenure
        if tenure.is_active:
            active.append(tenure)

    return tenures, active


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


def _register_parquet_glob_safe(
    con: duckdb.DuckDBPyConnection, view_name: str, path: Path
) -> None:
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
    return json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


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
                "CHOW-bounded attribute, and holds multi-PAC/multi-NPI conflicts strictly on npi/cms_ccn."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: CMS_OWNERS_VISUAL_REVIEW_REF
    )
    lineage_entry_ref: str = "evaluation/lineage.md#cms-pecos-ownership"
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

    @property
    def identifier_systems(self) -> tuple[str, ...]:
        ma_sig = guards.RELATIONSHIP_TYPES.get("cms_ma_parent_of")
        sig_subjs = set(ma_sig[0]) if ma_sig else set()
        sig_objs = set(ma_sig[1]) if ma_sig else set()
        extra: list[str] = []
        if CMS_MA_PLAN_SYSTEM in guards.SYSTEM_DEFINITIONS and CMS_MA_PLAN_SYSTEM in sig_subjs:
            extra.append(CMS_MA_PLAN_SYSTEM)
        for sys_name in ("lei", "pudl_ex21_sub"):
            if sys_name in guards.SYSTEM_DEFINITIONS and sys_name in sig_objs:
                extra.append(sys_name)
        return (*_CMS_BASE_ID_SYSTEMS, *extra)

    def _resolve_pins(self, ctx: ConnectorContext) -> dict[str, ConnectorInputPin]:
        candidates = {
            "cms_provider_enrollments": self.enrollments_pin
            or ctx.input_pins.get("cms_provider_enrollments"),
            "cms_provider_owners": self.owners_pin
            or ctx.input_pins.get("cms_provider_owners"),
            "cms_provider_chows": self.chows_pin
            or ctx.input_pins.get("cms_provider_chows"),
            "cms_ma_plan_parents": self.ma_parents_pin
            or ctx.input_pins.get("cms_ma_plan_parents"),
            "cms_medicare_provider": self.medicare_provider_pin
            or ctx.input_pins.get("cms_medicare_provider"),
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

        created_at = datetime(
            ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC
        )

        # Load redirect-resolved base identifiers, active publishable MA parent orgs & open held keys.
        base_pac_ids: dict[str, str] = {}
        base_org_npis: dict[str, str] = {}
        base_org_to_npis: dict[str, set[str]] = {}
        base_ccns: dict[str, str] = {}
        base_person_npis: set[str] = set()
        base_sec_ids: set[str] = set()
        base_sam_ids: set[str] = set()
        base_held_org_keys: set[tuple[str, str]] = set()
        base_ma_parents_by_ckey: dict[str, list[tuple[str, str, str, bool]]] = {}
        base_ma_sec_canon_by_stem: dict[str, list[tuple[str, str, str, bool]]] = {}
        base_pac_by_ckey: dict[str, set[str]] = {}

        ma_sig = guards.RELATIONSHIP_TYPES.get("cms_ma_parent_of")
        ma_allowed_obj_systems = tuple(
            s
            for s in ("sec", "sam", "lei", "pudl_ex21_sub")
            if s in guards.SYSTEM_DEFINITIONS and (ma_sig is None or s in ma_sig[1])
        )
        ma_plan_t2_enabled = (
            ctx.allow_tier2_mint
            and CMS_MA_PLAN_SYSTEM in guards.SYSTEM_DEFINITIONS
            and ma_sig is not None
            and CMS_MA_PLAN_SYSTEM in ma_sig[0]
        )
        allow_multi_npi = (
            guards.system_multiplicity("npi") == "multiple"
            if "npi" in guards.SYSTEM_DEFINITIONS
            else False
        )

        enr_rows: list[dict[str, Any]] = []
        owner_rows: list[dict[str, Any]] = []
        chow_rows: list[dict[str, Any]] = []
        ma_rows: list[dict[str, Any]] = []
        med_org_rows: list[dict[str, Any]] = []

        con = _connect_duckdb(ctx.scratch_dir / "duckdb-tmp")
        try:
            # P0-1: Read raw MA plan rows FIRST (~400 distinct corporate names) so base_orgs &
            # base_labels SEMI JOIN cleanly in DuckDB SQL before .fetchall() (zero OOM!).
            if "cms_ma_plan_parents" in pins:
                _register_parquet_glob_safe(
                    con, "raw_ma", pins["cms_ma_plan_parents"].path
                )
                ma_rows = (
                    con.execute(
                        "SELECT * FROM raw_ma ORDER BY plan_year, contract_id, legal_entity_name"
                    )
                    .to_arrow_table()
                    .to_pylist()
                )

            ma_cand_ckeys: set[str] = set()
            ma_cand_stems: set[str] = set()
            ma_cand_ciks: set[str] = set()
            ma_cand_ueis: set[str] = set()
            for row in ma_rows:
                for col_n in ("parent_organization_name", "legal_entity_name"):
                    v = _norm_text(row.get(col_n))
                    if v:
                        ck = corp_match_key(v)
                        if ck:
                            ma_cand_ckeys.add(ck)
                        if col_n == "parent_organization_name":
                            st_k = corp_stem_key(v)
                            if st_k:
                                ma_cand_stems.add(st_k)
                pcik = _norm_text(row.get("parent_cik"))
                if pcik:
                    ma_cand_ciks.add(pcik)
                puei = _norm_text(row.get("parent_uei")).upper()
                if puei:
                    ma_cand_ueis.add(puei)

            ids_path = ctx.base_tables.get("linked/entity-identifiers")
            orgs_path = ctx.base_tables.get("linked/organizations")
            labels_path = ctx.base_tables.get("linked/entity-labels")
            redirects_path = ctx.base_tables.get("linked/entity-redirects")
            review_q_path = ctx.base_tables.get("linked/review-queue")

            if ids_path is not None and ids_path.exists():
                _register_parquet_glob_safe(con, "base_ids", ids_path)
                b_ids_cols = {
                    str(r[0]).lower()
                    for r in con.execute("DESCRIBE base_ids").fetchall()
                }
                as_of_iso = ctx.as_of.isoformat()
                id_aud_clause = (
                    "AND i.audience = 'publishable'"
                    if "audience" in b_ids_cols
                    else ""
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
                if redirects_path is not None and redirects_path.exists():
                    _register_parquet_glob_safe(con, "base_redirects", redirects_path)
                else:
                    con.execute(
                        "CREATE TEMP VIEW base_redirects AS "
                        "SELECT NULL::VARCHAR AS superseded_id, NULL::VARCHAR AS current_id WHERE FALSE"
                    )
                for kind, sys_name, ident, cur_org_id in con.execute(
                    f"""
                    SELECT
                        i.entity_kind,
                        i.source_system,
                        i.source_identifier,
                        COALESCE(r.current_id, i.org_id) AS cur_org_id
                    FROM base_ids AS i
                    LEFT JOIN base_redirects AS r ON r.superseded_id = i.org_id
                    WHERE i.source_system IN ('cms_pac_id', 'cms_ccn', 'npi', 'nppes')
                      {id_vf_clause}
                      {id_vt_clause}
                    ORDER BY i.entity_kind, i.source_system, i.source_identifier
                    """
                ).fetchall():
                    ident_s = str(ident)
                    if (
                        kind == "organization"
                        and sys_name == "cms_pac_id"
                        and cur_org_id is not None
                    ):
                        base_pac_ids[ident_s] = str(cur_org_id)
                    elif (
                        kind == "organization"
                        and sys_name == "cms_ccn"
                        and cur_org_id is not None
                    ):
                        base_ccns[ident_s] = str(cur_org_id)
                    elif (
                        kind == "organization"
                        and sys_name == "npi"
                        and cur_org_id is not None
                    ):
                        cur_org_s = str(cur_org_id)
                        base_org_npis[ident_s] = cur_org_s
                        base_org_to_npis.setdefault(cur_org_s, set()).add(ident_s)
                    elif kind == "person" and sys_name == "nppes":
                        base_person_npis.add(ident_s)

                # Semi-join explicit MA parent_cik / parent_uei against base_ids (P0-1 + P2-3).
                if ma_cand_ciks:
                    con.register(
                        "ma_cand_ciks",
                        pa.table({"v": pa.array(sorted(ma_cand_ciks), type=pa.string())}),
                    )
                    for (ident,) in con.execute(
                        f"""
                        SELECT DISTINCT i.source_identifier
                        FROM base_ids AS i
                        WHERE i.entity_kind = 'organization'
                          AND i.source_system = 'sec'
                          AND i.source_identifier IN (SELECT v FROM ma_cand_ciks)
                          {id_aud_clause}
                          {id_vf_clause}
                          {id_vt_clause}
                        """
                    ).fetchall():
                        base_sec_ids.add(str(ident))
                if ma_cand_ueis:
                    con.register(
                        "ma_cand_ueis",
                        pa.table({"v": pa.array(sorted(ma_cand_ueis), type=pa.string())}),
                    )
                    for (ident,) in con.execute(
                        f"""
                        SELECT DISTINCT i.source_identifier
                        FROM base_ids AS i
                        WHERE i.entity_kind = 'organization'
                          AND i.source_system = 'sam'
                          AND i.source_identifier IN (SELECT v FROM ma_cand_ueis)
                          {id_aud_clause}
                          {id_vf_clause}
                          {id_vt_clause}
                        """
                    ).fetchall():
                        base_sam_ids.add(str(ident))

                # P0-1, P1-2, P2-3: Semi-join active publishable base parent orgs (sec/sam/lei/pudl_ex21_sub)
                # + base cms_pac_id names in DuckDB SQL against MA candidate keys ONLY!
                if orgs_path is not None and orgs_path.exists() and (ma_cand_ckeys or ma_cand_stems):
                    _register_parquet_glob_safe(con, "base_orgs", orgs_path)
                    con.register(
                        "ma_cand_ckeys",
                        pa.table({"k": pa.array(sorted(ma_cand_ckeys), type=pa.string())}),
                    )
                    con.register(
                        "ma_cand_stems",
                        pa.table({"k": pa.array(sorted(ma_cand_stems), type=pa.string())}),
                    )
                    obj_sys_sql = ", ".join(
                        f"'{s}'" for s in (*ma_allowed_obj_systems, "cms_pac_id")
                    )
                    o_ckey_sql = corp_match_key_sql("o.canonical_name")
                    o_stem_sql = corp_stem_key_sql("o.canonical_name")
                    seen_p_ckey: set[tuple[str, str, str]] = set()
                    seen_p_stem: set[tuple[str, str, str]] = set()

                    def _index_ma_parent_name(
                        raw_n: str,
                        oid_s: str,
                        ssys_s: str,
                        sid_s: str,
                        is_t1: bool,
                        *,
                        is_sec_canonical: bool,
                    ) -> None:
                        ck = corp_match_key(raw_n)
                        if not ck:
                            return
                        if ssys_s == "cms_pac_id":
                            base_pac_by_ckey.setdefault(ck, set()).add(sid_s)
                            return
                        if (ck, ssys_s, oid_s) not in seen_p_ckey:
                            seen_p_ckey.add((ck, ssys_s, oid_s))
                            base_ma_parents_by_ckey.setdefault(ck, []).append(
                                (oid_s, ssys_s, sid_s, is_t1)
                            )
                        if is_sec_canonical and ssys_s == "sec":
                            st_k = corp_stem_key(raw_n)
                            if st_k and (st_k, ssys_s, oid_s) not in seen_p_stem:
                                seen_p_stem.add((st_k, ssys_s, oid_s))
                                base_ma_sec_canon_by_stem.setdefault(st_k, []).append(
                                    (oid_s, ssys_s, sid_s, is_t1)
                                )

                    for oid_v, cname, ssys_v, sid_v in con.execute(
                        f"""
                        SELECT o.org_id, o.canonical_name, i.source_system, i.source_identifier
                        FROM base_ids AS i
                        LEFT JOIN base_redirects AS r ON r.superseded_id = i.org_id
                        JOIN base_orgs AS o ON o.org_id = COALESCE(r.current_id, i.org_id)
                        WHERE i.entity_kind = 'organization'
                          AND i.is_primary = TRUE
                          AND o.status IN ('active', 'inactive')
                          AND o.audience = 'publishable'
                          AND i.source_system IN ({obj_sys_sql})
                          {id_aud_clause}
                          {id_vf_clause}
                          {id_vt_clause}
                          AND (
                              {o_ckey_sql} IN (SELECT k FROM ma_cand_ckeys)
                              OR (i.source_system = 'sec' AND {o_stem_sql} IN (SELECT k FROM ma_cand_stems))
                          )
                        """
                    ).fetchall():
                        oid_s = str(oid_v)
                        ssys_s = str(ssys_v)
                        sid_s = str(sid_v)
                        is_t1 = not oid_s.startswith("ref_org:")
                        _index_ma_parent_name(
                            str(cname or ""),
                            oid_s,
                            ssys_s,
                            sid_s,
                            is_t1,
                            is_sec_canonical=True,
                        )

                    # P1-2: Semi-join base_labels strictly on canonical/dba/alias (NEVER former/short!).
                    if labels_path is not None and labels_path.exists() and ma_cand_ckeys:
                        _register_parquet_glob_safe(con, "base_labels", labels_path)
                        l_ckey_sql = corp_match_key_sql("l.label")
                        lbl_cols = {
                            str(r[0]).lower()
                            for r in con.execute("DESCRIBE base_labels").fetchall()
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
                        for oid_v, lbl, ssys_v, sid_v in con.execute(
                            f"""
                            SELECT o.org_id, l.label, i.source_system, i.source_identifier
                            FROM base_labels AS l
                            JOIN base_orgs AS o ON o.org_id = l.entity_id
                            JOIN base_ids AS i ON i.org_id = o.org_id AND i.entity_kind = 'organization' AND i.is_primary = TRUE
                            WHERE l.entity_kind = 'organization'
                              AND l.label_kind IN ('canonical', 'dba', 'alias')
                              AND o.status IN ('active', 'inactive')
                              AND o.audience = 'publishable'
                              AND i.source_system IN ({obj_sys_sql})
                              {id_aud_clause}
                              {id_vf_clause}
                              {id_vt_clause}
                              {lbl_vf}
                              {lbl_vt}
                              AND {l_ckey_sql} IN (SELECT k FROM ma_cand_ckeys)
                            """
                        ).fetchall():
                            oid_s = str(oid_v)
                            ssys_s = str(ssys_v)
                            sid_s = str(sid_v)
                            is_t1 = not oid_s.startswith("ref_org:")
                            _index_ma_parent_name(
                                str(lbl or ""),
                                oid_s,
                                ssys_s,
                                sid_s,
                                is_t1,
                                is_sec_canonical=False,
                            )

            if review_q_path is not None and review_q_path.exists():
                _register_parquet_glob_safe(con, "base_review_queue", review_q_path)
                for sys_name, ident in con.execute(
                    """
                    SELECT DISTINCT source_system, source_identifier
                    FROM (
                        SELECT left_source_system AS source_system, left_source_identifier AS source_identifier
                        FROM base_review_queue
                        WHERE disposition = 'held' AND entity_kind = 'organization'
                        UNION ALL
                        SELECT right_source_system AS source_system, right_source_identifier AS source_identifier
                        FROM base_review_queue
                        WHERE disposition = 'held'
                          AND entity_kind = 'organization'
                          AND right_source_system IS NOT NULL
                          AND right_source_identifier IS NOT NULL
                    )
                    ORDER BY source_system, source_identifier
                    """
                ).fetchall():
                    if sys_name is not None and ident is not None:
                        base_held_org_keys.add((str(sys_name), str(ident)))

            if "cms_provider_enrollments" in pins:
                _register_parquet_glob_safe(
                    con, "raw_enr", pins["cms_provider_enrollments"].path
                )
                enr_rows = (
                    con.execute("SELECT * FROM raw_enr ORDER BY pac_id, enrollment_id")
                    .to_arrow_table()
                    .to_pylist()
                )

            if "cms_provider_owners" in pins:
                _register_parquet_glob_safe(
                    con, "raw_owners", pins["cms_provider_owners"].path
                )
                # HARD PRIVACY & HYGIENE WALL: filter strictly to organization owners ('O')
                # with non-blank owner_org_name in SQL BEFORE reading into Python!
                owner_rows = (
                    con.execute(
                        """
                        SELECT *
                        FROM raw_owners
                        WHERE upper(trim(coalesce(type_owner::VARCHAR, ''))) = 'O'
                          AND trim(coalesce(owner_org_name::VARCHAR, '')) <> ''
                        ORDER BY enrollee_pac_id, owner_pac_id, ownership_record_id
                        """
                    )
                    .to_arrow_table()
                    .to_pylist()
                )

            if "cms_provider_chows" in pins:
                _register_parquet_glob_safe(
                    con, "raw_chows", pins["cms_provider_chows"].path
                )
                chow_rows = (
                    con.execute(
                        "SELECT * FROM raw_chows ORDER BY effective_date, seller_pac_id, buyer_pac_id, chow_id"
                    )
                    .to_arrow_table()
                    .to_pylist()
                )

            if "cms_medicare_provider" in pins:
                _register_parquet_glob_safe(
                    con, "raw_med", pins["cms_medicare_provider"].path
                )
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

        def _pac_is_held(pac_id: str) -> bool:
            return ("cms_pac_id", pac_id) in base_held_org_keys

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
                    "country": (
                        "US"
                        if (
                            row.get("country") in ("", "US")
                            or _norm_state(row.get("state"))
                        )
                        else row.get("country")
                    ),
                }

        # ------------------------------------------------------------------
        # 2. Collect Tier-1 enrolled facilities & CHOW operators by 10-digit PAC ID
        # ------------------------------------------------------------------
        tier1_pac_info: dict[str, dict[str, Any]] = {}
        pac_dbas: dict[str, set[tuple[str, str]]] = {}  # pac_id -> {(dba_name, sha)}
        npi_to_pacs: dict[str, set[str]] = {}
        pac_to_npis: dict[str, set[str]] = {}
        enrolled_pacs_by_ccn: dict[str, set[str]] = {}
        ccn_chow_events: dict[str, list[tuple[date, str | None, str | None]]] = {}
        pac_ccn_locator: dict[
            tuple[str, str], tuple[str, str]
        ] = {}  # (pac_id, ccn) -> (sha, evidence_locator)

        enr_sha = verified_shas.get("cms_provider_enrollments", "")
        chow_sha = verified_shas.get("cms_provider_chows", "")
        owner_sha = verified_shas.get("cms_provider_owners", "")
        ma_sha = verified_shas.get("cms_ma_plan_parents", "")
        med_sha = verified_shas.get("cms_medicare_provider", "")

        for row in enr_rows:
            pac_id = _norm_pac_id(row.get("pac_id"))
            legal_name = _norm_text(row.get("legal_name"))
            if not pac_id or not legal_name or _pac_is_held(pac_id):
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
            if (
                dba_name
                and dba_name.casefold()
                != tier1_pac_info[pac_id]["canonical_name"].casefold()
            ):
                tier1_pac_info[pac_id]["dba_names"].add(dba_name)
                pac_dbas.setdefault(pac_id, set()).add((dba_name, enr_sha))

            if npi and npi not in base_person_npis:
                npi_to_pacs.setdefault(npi, set()).add(pac_id)
                pac_to_npis.setdefault(pac_id, set()).add(npi)
            if ccn:
                enrolled_pacs_by_ccn.setdefault(ccn, set()).add(pac_id)
                pac_ccn_locator.setdefault(
                    (pac_id, ccn),
                    (
                        enr_sha,
                        f"spicy-regs:cms_provider_enrollments@sha256:{enr_sha}#"
                        + _json_compact(
                            {
                                "ccn": ccn,
                                "enrollment_id": enrollment_id,
                                "pac_id": pac_id,
                            }
                        ),
                    ),
                )

        # Process CHOW buyer/seller transitions:
        # - Guard every CHOW party so only resolvable (tier1_pac_info | base_pac_ids), non-held PACs emit!
        # - Track chronological CHOW events per CCN for active-holder resolution (Findings 1 & 4).
        # - Emit cms_chow_successor_of (buyer_pac_id -> seller_pac_id) carrying full seller/buyer CCN date history!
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

            # Mint unblocked CHOW operators when absent from enrollments & base_pac_ids.
            if (
                seller_pac not in tier1_pac_info
                and seller_pac not in base_pac_ids
                and seller_name
                and not _pac_is_held(seller_pac)
            ):
                tier1_pac_info[seller_pac] = {
                    "pac_id": seller_pac,
                    "canonical_name": seller_name,
                    "dba_names": set(),
                    "state": None,
                    "country": "US",
                    "source_sha256": chow_sha,
                    "evidence_locator": (
                        f"spicy-regs:cms_provider_chows@sha256:{chow_sha}#"
                        + _json_compact(
                            {"chow_id": chow_id, "pac_id": seller_pac, "role": "seller"}
                        )
                    ),
                }
            if (
                buyer_pac not in tier1_pac_info
                and buyer_pac not in base_pac_ids
                and buyer_name
                and not _pac_is_held(buyer_pac)
            ):
                tier1_pac_info[buyer_pac] = {
                    "pac_id": buyer_pac,
                    "canonical_name": buyer_name,
                    "dba_names": set(),
                    "state": None,
                    "country": "US",
                    "source_sha256": chow_sha,
                    "evidence_locator": (
                        f"spicy-regs:cms_provider_chows@sha256:{chow_sha}#"
                        + _json_compact(
                            {"chow_id": chow_id, "pac_id": buyer_pac, "role": "buyer"}
                        )
                    ),
                }

            seller_resolved = (
                seller_pac in tier1_pac_info or seller_pac in base_pac_ids
            ) and not _pac_is_held(seller_pac)
            buyer_resolved = (
                buyer_pac in tier1_pac_info or buyer_pac in base_pac_ids
            ) and not _pac_is_held(buyer_pac)

            # Track NPI-to-PAC links only for resolved unblocked PACs (Finding 3).
            if seller_resolved and seller_npi and seller_npi not in base_person_npis:
                npi_to_pacs.setdefault(seller_npi, set()).add(seller_pac)
                pac_to_npis.setdefault(seller_pac, set()).add(seller_npi)
            if buyer_resolved and buyer_npi and buyer_npi not in base_person_npis:
                npi_to_pacs.setdefault(buyer_npi, set()).add(buyer_pac)
                pac_to_npis.setdefault(buyer_pac, set()).add(buyer_npi)

            if seller_pac == buyer_pac:
                # Same legal operator re-enrollment; never emit a self-loop edge.
                continue

            # Record chronological CHOW events per CCN (supports same CCN & merger CCN changes).
            if seller_ccn and buyer_ccn and seller_ccn == buyer_ccn:
                ccn_chow_events.setdefault(seller_ccn, []).append(
                    (
                        eff_date,
                        seller_pac if seller_resolved else None,
                        buyer_pac if buyer_resolved else None,
                    )
                )
            else:
                if seller_ccn and seller_resolved:
                    ccn_chow_events.setdefault(seller_ccn, []).append(
                        (eff_date, seller_pac, None)
                    )
                if buyer_ccn and buyer_resolved:
                    ccn_chow_events.setdefault(buyer_ccn, []).append(
                        (eff_date, None, buyer_pac)
                    )

            if buyer_ccn and buyer_resolved:
                pac_ccn_locator[(buyer_pac, buyer_ccn)] = (
                    chow_sha,
                    f"spicy-regs:cms_provider_chows@sha256:{chow_sha}#"
                    + _json_compact(
                        {
                            "buyer_pac_id": buyer_pac,
                            "ccn": buyer_ccn,
                            "chow_id": chow_id,
                            "effective_date": eff_date.isoformat(),
                            "role": "buyer",
                        }
                    ),
                )

            if not (seller_resolved and buyer_resolved):
                continue

            chow_edge_key = (buyer_pac, seller_pac, eff_date)
            if chow_edge_key in seen_chow_keys:
                continue
            seen_chow_keys.add(chow_edge_key)

            seller_end_iso = (eff_date - timedelta(days=1)).isoformat()
            buyer_start_iso = eff_date.isoformat()
            role_parts = [f"chow_type={chow_type}", f"provider_type={provider_type}"]
            if primary_ccn:
                role_parts.append(f"ccn={primary_ccn}")
            if seller_ccn:
                role_parts.append(f"seller_ccn_valid_through={seller_end_iso}")
            if buyer_ccn:
                role_parts.append(f"buyer_ccn_valid_from={buyer_start_iso}")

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
                    "role_detail": ";".join(role_parts),
                    "asserted_by": CMS_ASSERTER_CHOW,
                    "method_version": CMS_OWNERS_METHOD_VERSION,
                    "evidence_locator": (
                        f"spicy-regs:cms_provider_chows@sha256:{chow_sha}#"
                        + _json_compact(
                            {
                                "buyer_ccn": buyer_ccn,
                                "buyer_ccn_valid_from": buyer_start_iso
                                if buyer_ccn
                                else None,
                                "buyer_pac_id": buyer_pac,
                                "ccn": primary_ccn,
                                "chow_id": chow_id,
                                "chow_type": chow_type,
                                "effective_date": buyer_start_iso,
                                "seller_ccn": seller_ccn,
                                "seller_ccn_valid_through": seller_end_iso
                                if seller_ccn
                                else None,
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
            if _pac_is_held(enrollee_pac) or _pac_is_held(owner_pac):
                continue

            # Ensure enrollee exists in tier1 or base; supports CHOW-Owner historical enrollees via enrollee_org_name!
            if enrollee_pac not in tier1_pac_info and enrollee_pac not in base_pac_ids:
                fallback_name = _norm_text(row.get("enrollee_org_name")) or _norm_text(
                    row.get("enrollee_name")
                )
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
                                    "ownership_record_id": _norm_text(
                                        row.get("ownership_record_id")
                                    ),
                                    "type_owner": "O",
                                }
                            )
                        ),
                    }
                elif (
                    tier2_owner_info[owner_pac]["role_or_kind"]
                    == "healthcare_organization"
                ):
                    tier2_owner_info[owner_pac]["role_or_kind"] = (
                        _classify_owner_org_kind(row)
                    )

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
                existing["first_observed_on"] = min(
                    existing["first_observed_on"], valid_from, rel_date
                )
                existing["last_observed_on"] = max(
                    existing["last_observed_on"], valid_from, rel_date
                )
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
                            "ownership_record_id": _norm_text(
                                row.get("ownership_record_id")
                            ),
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
        # 4. Multi-PAC & Multi-NPI Disambiguation + Medicare Provider Org NPI Enrichment
        #    (Key review_queue holds STRICTLY on left_source_system='npi', right=NULL
        #     so open_held_keys NEVER collides with cms_pac_id entity_obs/label_claim!)
        # ------------------------------------------------------------------
        id_claim_rows: list[dict[str, Any]] = []
        queue_rows: list[dict[str, Any]] = []
        held_npis: set[str] = set()
        attached_npis: set[str] = set()

        def _hold_npi(
            npi: str, *, reason: str, detail: str, locator: str, pin_sha: str
        ) -> None:
            held_npis.add(npi)
            if ("npi", npi) in base_held_org_keys:
                return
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
                    "rationale_or_detail": detail,
                    "audience": "internal_evidence_only",
                    "category": "cms-npi-multi-pac",
                    "reason": reason,
                    "locator": locator,
                    "disposition": "held",
                    "ruling": CMS_RULING_NPI_MULTI_PAC,
                    "source_sha256": pin_sha,
                }
            )

        for npi, pacs in sorted(npi_to_pacs.items()):
            sorted_pacs = sorted(pacs)
            pin_sha_for_npi = enr_sha or chow_sha or med_sha

            if ("npi", npi) in base_held_org_keys:
                held_npis.add(npi)
                continue

            # Guard A: Single NPI spans multiple distinct PAC IDs (e.g. CHOW shared NPI).
            if len(sorted_pacs) > 1:
                _hold_npi(
                    npi,
                    reason="Single NPI maps to multiple distinct CMS PAC IDs (e.g. CHOW transfer)",
                    detail=(
                        f"NPI {npi} appears across {len(sorted_pacs)} distinct CMS PAC IDs "
                        f"({', '.join(sorted_pacs)}); held without auto-attaching or merging"
                    ),
                    locator=(
                        f"spicy-regs:cms_provider_enrollments@sha256:{pin_sha_for_npi}#"
                        + _json_compact({"npi": npi, "pac_ids": sorted_pacs})
                    ),
                    pin_sha=pin_sha_for_npi,
                )
                continue

            pac_id = sorted_pacs[0]
            # Guard B (Finding 2 / J0-8): Multi-NPI hospital subparts under ONE legal operator PAC.
            # When guards.system_multiplicity("npi") == "multiple" (Type-2 org subparts allowed
            # while clinician `nppes` remains once_per_entity), emit clean multi-NPI claims onto
            # that single PAC! When `npi` is still once_per_entity, keep holding without collision.
            pac_npis = sorted(pac_to_npis.get(pac_id, set()))
            existing_base_org = base_pac_ids.get(pac_id)
            existing_base_org_npis = (
                base_org_to_npis.get(existing_base_org, set())
                if existing_base_org
                else set()
            )
            if (not allow_multi_npi) and (
                len(pac_npis) > 1 or bool(existing_base_org_npis - {npi})
            ):
                all_competing_npis = sorted(set(pac_npis) | existing_base_org_npis)
                _hold_npi(
                    npi,
                    reason="CMS PAC ID maps to multiple distinct NPIs (multi-NPI hospital subparts violate once_per_entity)",
                    detail=(
                        f"PAC ID {pac_id} is associated with {len(all_competing_npis)} distinct NPIs "
                        f"({', '.join(all_competing_npis)}); holding subpart NPI {npi} without colliding on once_per_entity"
                    ),
                    locator=(
                        f"spicy-regs:cms_provider_enrollments@sha256:{pin_sha_for_npi}#"
                        + _json_compact(
                            {
                                "npi": npi,
                                "pac_id": pac_id,
                                "pac_npis": all_competing_npis,
                            }
                        )
                    ),
                    pin_sha=pin_sha_for_npi,
                )
                continue

            # Guard C: NPI already owned in base catalog (redirect-resolved).
            if npi in base_org_npis:
                if (
                    existing_base_org is not None
                    and base_org_npis[npi] == existing_base_org
                ):
                    attached_npis.add(npi)
                    continue
                _hold_npi(
                    npi,
                    reason="NPI already indexed on a distinct base organization",
                    detail=(
                        f"NPI {npi} is already indexed on base org {base_org_npis[npi]}; "
                        f"held against PECOS PAC ID {pac_id} without auto-merge"
                    ),
                    locator=(
                        f"spicy-regs:cms_provider_enrollments@sha256:{pin_sha_for_npi}#"
                        + _json_compact(
                            {
                                "base_org_id": base_org_npis[npi],
                                "npi": npi,
                                "pac_id": pac_id,
                            }
                        )
                    ),
                    pin_sha=pin_sha_for_npi,
                )
                continue

            # Guard D: Corroboration check against cms_medicare_provider entity_type='O'.
            pac_meta = tier1_pac_info.get(pac_id)
            med_meta = med_by_npi.get(npi)
            if med_meta is not None and pac_meta is not None:
                pac_name_keys = {_bridge_name_key(pac_meta["canonical_name"])}
                for dba in pac_meta["dba_names"]:
                    pac_name_keys.add(_bridge_name_key(dba))
                pac_name_keys.discard("")
                name_ok = bool(
                    med_meta["name_key"] and med_meta["name_key"] in pac_name_keys
                )
                state_ok = (
                    pac_meta["state"] is None
                    or med_meta["state"] is None
                    or pac_meta["state"] == med_meta["state"]
                )
                if not (name_ok and state_ok):
                    _hold_npi(
                        npi,
                        reason="CMS Medicare Provider org NPI disagrees with PECOS enrollment name or state",
                        detail=(
                            f"NPI {npi} name/state mismatch between cms_medicare_provider "
                            f"({med_meta['org_name']}/{med_meta['state']}) and PECOS PAC {pac_id} "
                            f"({pac_meta['canonical_name']}/{pac_meta['state']})"
                        ),
                        locator=(
                            f"spicy-regs:cms_medicare_provider@sha256:{med_sha}#"
                            + _json_compact({"npi": npi, "pac_id": pac_id})
                        ),
                        pin_sha=med_sha,
                    )
                    continue
                grade = "E1"
                npi_claim_sha = med_sha or pin_sha_for_npi
                npi_locator = (
                    f"spicy-regs:cms_medicare_provider@sha256:{npi_claim_sha}#"
                    + _json_compact(
                        {"corroborated_pac_id": pac_id, "entity_type": "O", "npi": npi}
                    )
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
        # 5. Chronological CCN Tenure Resolution -> At Most ONE Active Holder id_claim per CCN
        #    (Findings 1 & 4: ZERO multi-target Stage 4A collisions; full history on cms_chow_successor_of!)
        # ------------------------------------------------------------------
        all_ccns = sorted(set(enrolled_pacs_by_ccn) | set(ccn_chow_events))
        for ccn in all_ccns:
            if ("cms_ccn", ccn) in base_held_org_keys:
                continue
            _, active_holders = _compute_ccn_tenures(
                ccn_chow_events.get(ccn, []),
                enrolled_pacs_by_ccn.get(ccn, set()),
            )
            pin_sha_for_ccn = enr_sha or chow_sha
            if not active_holders:
                # Retired / merged-away CCN with no active holder.
                continue
            if len(active_holders) > 1:
                competing_pacs = sorted(t.pac_id for t in active_holders)
                queue_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "cms_ccn",
                        "left_source_identifier": ccn,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "hold",
                        "evidence_grade": None,
                        "method_version": CMS_OWNERS_METHOD_VERSION,
                        "actor": CMS_OWNERS_ACTOR,
                        "created_at": created_at,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"CMS CCN {ccn} has {len(competing_pacs)} simultaneous active un-CHOWed holders "
                            f"({', '.join(competing_pacs)}); held strictly on cms_ccn without merging"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "cms-ccn-multi-holder",
                        "reason": "CMS CCN claimed simultaneously by multiple active PAC IDs without a CHOW supersession",
                        "locator": (
                            f"spicy-regs:cms_provider_enrollments@sha256:{pin_sha_for_ccn}#"
                            + _json_compact({"ccn": ccn, "pac_ids": competing_pacs})
                        ),
                        "disposition": "held",
                        "ruling": CMS_RULING_CCN_MULTI_HOLDER,
                        "source_sha256": pin_sha_for_ccn,
                    }
                )
                continue

            holder = active_holders[0]
            holder_base_org = base_pac_ids.get(holder.pac_id)
            existing_ccn_owner = base_ccns.get(ccn)
            if existing_ccn_owner is not None:
                if (
                    holder_base_org is not None
                    and existing_ccn_owner == holder_base_org
                ):
                    # Already owned by the exact same base org; skip duplicate id_claim.
                    continue
                queue_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "cms_ccn",
                        "left_source_identifier": ccn,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "hold",
                        "evidence_grade": None,
                        "method_version": CMS_OWNERS_METHOD_VERSION,
                        "actor": CMS_OWNERS_ACTOR,
                        "created_at": created_at,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"CMS CCN {ccn} is already indexed on base org {existing_ccn_owner}; "
                            f"held against active PECOS PAC {holder.pac_id} without auto-merge"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "cms-ccn-multi-holder",
                        "reason": "CMS CCN already indexed on a distinct base organization",
                        "locator": (
                            f"spicy-regs:cms_provider_enrollments@sha256:{pin_sha_for_ccn}#"
                            + _json_compact(
                                {
                                    "base_org_id": existing_ccn_owner,
                                    "ccn": ccn,
                                    "pac_id": holder.pac_id,
                                }
                            )
                        ),
                        "disposition": "held",
                        "ruling": CMS_RULING_CCN_MULTI_HOLDER,
                        "source_sha256": pin_sha_for_ccn,
                    }
                )
                continue

            loc_pair = pac_ccn_locator.get((holder.pac_id, ccn))
            if loc_pair is None:
                continue
            ccn_sha, ccn_loc = loc_pair
            id_claim_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": "cms_pac_id",
                    "anchor_identifier": holder.pac_id,
                    "source_system": "cms_ccn",
                    "source_identifier": ccn,
                    "is_primary": False,
                    "valid_from": holder.valid_from,
                    "valid_through": holder.valid_through,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": CMS_OWNERS_METHOD_VERSION,
                    "source_sha256": ccn_sha,
                    "evidence_locator": ccn_loc,
                }
            )

        # ------------------------------------------------------------------
        # 6. Build entity_obs & label_claim tables (Tier-1 facilities + Tier-1 Part B org NPIs + Tier-2 owners)
        # ------------------------------------------------------------------
        obs_rows: list[dict[str, Any]] = []
        label_rows: list[dict[str, Any]] = []

        for pac_id in sorted(tier1_pac_info):
            if pac_id in base_pac_ids or _pac_is_held(pac_id):
                continue
            info = tier1_pac_info[pac_id]
            norm_name = (
                normalize_name(info["canonical_name"]) or info["canonical_name"].lower()
            )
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
            if (
                npi in attached_npis
                or npi in held_npis
                or npi in base_org_npis
                or ("npi", npi) in base_held_org_keys
            ):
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
            if pac_id in base_pac_ids or _pac_is_held(pac_id):
                continue
            info = tier2_owner_info[pac_id]
            norm_name = (
                normalize_name(info["canonical_name"]) or info["canonical_name"].lower()
            )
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
        # Index current-run Tier-1 enrolled PAC names alongside base PAC names for MA legal-entity lookup.
        pac_by_ckey: dict[str, set[str]] = {
            k: set(v) for k, v in base_pac_by_ckey.items()
        }
        for pac_id, pinfo in tier1_pac_info.items():
            ck = corp_match_key(pinfo["canonical_name"])
            if ck:
                pac_by_ckey.setdefault(ck, set()).add(pac_id)

        def _resolve_ma_parent_org(raw_parent: str) -> tuple[str, str] | None:
            if not is_safe_corporate_match_name(raw_parent):
                return None
            ck = corp_match_key(raw_parent)
            st_k = corp_stem_key(raw_parent)
            if not ck:
                return None
            ck_hits = base_ma_parents_by_ckey.get(ck, [])
            sec_stem_hits = base_ma_sec_canon_by_stem.get(st_k, []) if st_k else []
            stem_distinctive = bool(st_k) and (len(st_k.split()) >= 2 or len(st_k) >= 6)
            # P1-2: Uniqueness across ALL orgs within each registry (no Tier-1 SAM shadowing
            # multiple Tier-2 SAMs!); stem fallback restricted strictly to SEC canonical names!
            tier_plan: list[tuple[str, bool]] = [
                ("sec", True),
                ("sam", False),
                ("lei", False),
                ("pudl_ex21_sub", False),
            ]
            for sys_n, allow_stem in tier_plan:
                if sys_n not in ma_allowed_obj_systems:
                    continue
                exact = [h for h in ck_hits if h[1] == sys_n]
                e_oids = {h[0] for h in exact}
                if len(e_oids) == 1:
                    return exact[0][1], exact[0][2]
                if len(e_oids) > 1:
                    return None
                if allow_stem and stem_distinctive:
                    st_m = [h for h in sec_stem_hits if h[1] == sys_n]
                    s_oids = {h[0] for h in st_m}
                    if len(s_oids) == 1:
                        return st_m[0][1], st_m[0][2]
                    if len(s_oids) > 1:
                        return None
            return None

        ma_rel_rows: list[dict[str, Any]] = []
        seen_ma_edges: set[tuple[str, str, str, str, date]] = set()
        seen_ma_plan_obs: set[str] = set()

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

            # Resolve parent organization (explicit CIK/UEI first, then J0-8 tiered SEC/SAM/LEI/PUDL lookup;
            # strictly rejects generic strings and family offices like "Mitchell Family Office"!).
            parent_cik = _norm_text(row.get("parent_cik"))
            parent_uei = _norm_text(row.get("parent_uei")).upper()
            if parent_cik and parent_cik in base_sec_ids:
                obj_sys, obj_id, obj_mention = "sec", parent_cik, None
            elif parent_uei and parent_uei in base_sam_ids:
                obj_sys, obj_id, obj_mention = "sam", parent_uei, None
            elif resolved_parent := _resolve_ma_parent_org(parent_name):
                obj_sys, obj_id = resolved_parent
                obj_mention = None
            else:
                obj_sys = "org_mention"
                obj_id = mention_identifier("cms-ma-parent", parent_norm)
                obj_mention = parent_name

            # Resolve MA plan legal entity (explicit PAC ID -> unique non-generic PAC name ->
            # Tier-2 cms_ma_plan when registered and parent resolved -> org_mention fallback).
            subj_pac = _norm_pac_id(row.get("legal_entity_pac_id"))
            legal_ckey = corp_match_key(legal_name)
            if (
                subj_pac
                and not _pac_is_held(subj_pac)
                and (subj_pac in tier1_pac_info or subj_pac in base_pac_ids)
            ):
                subj_sys, subj_id, subj_mention = "cms_pac_id", subj_pac, None
            elif (
                legal_ckey
                and is_safe_corporate_match_name(legal_name)
                and len(pac_by_ckey.get(legal_ckey, set())) == 1
            ):
                matched_pac = next(iter(pac_by_ckey[legal_ckey]))
                if not _pac_is_held(matched_pac):
                    subj_sys, subj_id, subj_mention = "cms_pac_id", matched_pac, None
                else:
                    subj_sys = "org_mention"
                    subj_id = mention_identifier("cms-ma-entity", legal_norm)
                    subj_mention = legal_name
            elif (
                ma_plan_t2_enabled
                and obj_sys != "org_mention"
                and is_safe_corporate_match_name(legal_name)
                and (
                    CMS_MA_PLAN_SYSTEM,
                    mention_identifier("cms-ma-entity", legal_ckey or legal_norm),
                )
                not in base_held_org_keys
            ):
                plan_anchor_id = mention_identifier("cms-ma-entity", legal_ckey or legal_norm)
                subj_sys, subj_id, subj_mention = (
                    CMS_MA_PLAN_SYSTEM,
                    plan_anchor_id,
                    None,
                )
                if plan_anchor_id not in seen_ma_plan_obs:
                    seen_ma_plan_obs.add(plan_anchor_id)
                    obs_rows.append(
                        {
                            "obs_key": f"cms-ma-plan:{plan_anchor_id}",
                            "entity_kind": "organization",
                            "anchor_system": CMS_MA_PLAN_SYSTEM,
                            "anchor_identifier": plan_anchor_id,
                            "canonical_name": legal_name,
                            "normalized_name": legal_norm,
                            "role_or_kind": "medicare_advantage_plan",
                            "parent_anchor_system": None,
                            "parent_anchor_identifier": None,
                            "state": None,
                            "country": "US",
                            "birth_year": None,
                            "status": "active",
                            "audience": "publishable",
                            "mint_tier": "tier2_ref",
                            "source_sha256": ma_sha,
                            "evidence_locator": (
                                f"spicy-regs:cms_ma_plan_parents@sha256:{ma_sha}#"
                                + _json_compact(
                                    {"contract_id": cid, "plan_year": plan_year}
                                )
                            ),
                        }
                    )
            else:
                subj_sys = "org_mention"
                subj_id = mention_identifier("cms-ma-entity", legal_norm)
                subj_mention = legal_name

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
                    "assertion_basis": "publisher_stated"
                    if both_indexed
                    else "publisher_stated_name_endpoint",
                    "audience": "publishable"
                    if both_indexed
                    else "internal_evidence_only",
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
        label_rows.sort(
            key=lambda r: (
                r["anchor_system"],
                r["anchor_identifier"],
                r["label_kind"],
                r["label"],
            )
        )
        queue_rows.sort(
            key=lambda r: (
                r["left_source_system"],
                r["left_source_identifier"],
                r["locator"],
            )
        )

        out = ConnectorOutput(
            entity_obs=_table_from_rows(obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=_table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=_table_from_rows(all_rel_rows, REL_CLAIM_SCHEMA),
            label_claim=_table_from_rows(label_rows, LABEL_CLAIM_SCHEMA),
            judgement_or_queue=_table_from_rows(queue_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=tuple(ordered_pins),
        )
        validate_arrow_table_schema(
            out.entity_obs, ENTITY_OBS_SCHEMA, label="cms_owners.entity_obs"
        )
        validate_arrow_table_schema(
            out.id_claim, ID_CLAIM_SCHEMA, label="cms_owners.id_claim"
        )
        validate_arrow_table_schema(
            out.rel_claim, REL_CLAIM_SCHEMA, label="cms_owners.rel_claim"
        )
        validate_arrow_table_schema(
            out.label_claim, LABEL_CLAIM_SCHEMA, label="cms_owners.label_claim"
        )
        validate_arrow_table_schema(
            out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="cms_owners.jq"
        )
        return out


__all__ = [
    "CMS_ASSERTER_CHOW",
    "CMS_ASSERTER_MA_PARENTS",
    "CMS_ASSERTER_OWNERSHIP",
    "CMS_OWNERS_ACTOR",
    "CMS_OWNERS_METHOD_VERSION",
    "CMS_OWNERS_VISUAL_REVIEW_REF",
    "CMS_RULING_CCN_MULTI_HOLDER",
    "CMS_RULING_NPI_MULTI_PAC",
    "CcnTenure",
    "CmsOwnersConnector",
    "_compute_ccn_tenures",
]
