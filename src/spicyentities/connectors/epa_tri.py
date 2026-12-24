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

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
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
    corp_stem_key,
    is_safe_corporate_match_name,
    load_federal_agency_index,
    resolve_federal_agency_anchor,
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
_FORBIDDEN_CHEMICAL_COLS = frozenset(
    {
        "chemical_name",
        "total_releases",
        "onsite_releases",
        "offsite_releases",
        "unit_of_measure",
    }
)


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


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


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
    allowed_systems: tuple[str, ...],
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
    ``corp_match_key``, ``corp_stem_key``, ``(corp_match_key, state)``, and verified 9-digit DUNS crosswalk.

    Also returns ``org_verified_duns`` (org_id -> verified DUNS set) so cross-state corporate
    matches fail closed when TRI reports a DUNS that contradicts the candidate org's verified SAM DUNS!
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

        sys_in_sql = ", ".join(f"'{s}'" for s in allowed_systems)
        rows = con.execute(
            f"""
            SELECT o.org_id, o.canonical_name, UPPER(COALESCE(o.state, '')) AS st,
                   i.source_system, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.is_primary = TRUE
              AND o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
              AND i.source_system IN ({sys_in_sql})
            """
        ).fetchall()

        org_meta: dict[str, tuple[str, str, str, bool]] = {}
        anchor_to_org: dict[tuple[str, str], str] = {}
        base_fa_anchors: set[tuple[str, str]] = set()
        by_ckey: dict[str, list[tuple[str, str, str, str, bool]]] = {}
        by_stem: dict[str, list[tuple[str, str, str, str, bool]]] = {}
        by_ckey_state: dict[tuple[str, str], list[tuple[str, str, str]]] = {}

        seen_ckey: set[tuple[str, str, str]] = set()
        seen_stem: set[tuple[str, str, str]] = set()
        seen_ckey_state: set[tuple[str, str, str]] = set()

        def _index_name(
            raw_name: str, oid: str, ssys: str, sid: str, st: str, is_t1: bool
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
            stem = corp_stem_key(raw_name)
            if stem and (stem, ssys, oid) not in seen_stem:
                seen_stem.add((stem, ssys, oid))
                by_stem.setdefault(stem, []).append((oid, ssys, sid, st, is_t1))

        for oid_raw, cname, st_raw, ssys_raw, sid_raw in rows:
            oid = str(oid_raw)
            ssys = str(ssys_raw)
            sid = str(sid_raw)
            st = str(st_raw or "")
            is_t1 = not oid.startswith("ref_org:")
            anchor_to_org[(ssys, sid)] = oid
            org_meta.setdefault(oid, (ssys, sid, st, is_t1))
            if ssys == "federal_agencies":
                base_fa_anchors.add((ssys, sid))
            _index_name(str(cname or ""), oid, ssys, sid, st, is_t1)

        if labels_path and Path(labels_path).is_file():
            _register_parquet_literal(con, "b_labels", Path(labels_path))
            for ent_id, lbl in con.execute(
                """
                SELECT entity_id, label
                FROM b_labels
                WHERE entity_kind = 'organization'
                  AND label_kind IN ('canonical', 'dba', 'alias', 'former', 'short')
                """
            ).fetchall():
                oid = str(ent_id or "")
                meta = org_meta.get(oid)
                if meta is not None and lbl:
                    ssys, sid, st, is_t1 = meta
                    _index_name(str(lbl), oid, ssys, sid, st, is_t1)

        # Build verified 9-digit DUNS -> set[org_id] AND reverse org_id -> set[duns] maps
        # strictly from verified SAM source ref or explicit DUNS crosswalk pin!
        verified_duns_orgs: dict[str, set[str]] = {}
        org_verified_duns: dict[str, set[str]] = {}
        sam_ref_path = base_tables.get("source/sam-entities-ref")
        for candidate_path in (sam_ref_path, duns_crosswalk_path):
            if not candidate_path or not Path(candidate_path).is_file():
                continue
            _register_parquet_literal(con, "duns_src", Path(candidate_path))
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
            if "uei" in cols:
                for uei_val, raw_duns in con.execute(
                    f"SELECT CAST({cols['uei']} AS VARCHAR), CAST({duns_col} AS VARCHAR) FROM duns_src"
                ).fetchall():
                    digits = re.sub(r"[^0-9]", "", str(raw_duns or ""))
                    oid = anchor_to_org.get(("sam", str(uei_val or "").strip()))
                    if oid and _DUNS_RE.fullmatch(digits) and int(digits) > 0:
                        verified_duns_orgs.setdefault(digits, set()).add(oid)
                        org_verified_duns.setdefault(oid, set()).add(digits)
            elif "source_system" in cols and "source_identifier" in cols:
                for ssys, sid, raw_duns in con.execute(
                    f"SELECT CAST({cols['source_system']} AS VARCHAR), CAST({cols['source_identifier']} AS VARCHAR), "
                    f"CAST({duns_col} AS VARCHAR) FROM duns_src"
                ).fetchall():
                    digits = re.sub(r"[^0-9]", "", str(raw_duns or ""))
                    oid = anchor_to_org.get(
                        (str(ssys or "").strip(), str(sid or "").strip())
                    )
                    if oid and _DUNS_RE.fullmatch(digits) and int(digits) > 0:
                        verified_duns_orgs.setdefault(digits, set()).add(oid)
                        org_verified_duns.setdefault(oid, set()).add(digits)

        return (
            by_ckey,
            by_stem,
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
    by_stem: Mapping[str, list[tuple[str, str, str, str, bool]]],
    org_verified_duns: Mapping[str, set[str]],
    allowed_systems: tuple[str, ...],
) -> tuple[tuple[str, str], str] | None:
    """Resolve an unambiguous Fortune 500 / multi-state corporate parent across tiered authoritative registries.

    Enforces:
    1. ``is_safe_corporate_match_name(std_parent)`` (blocks generic tokens & family offices/trusts).
    2. Strict tier priority (``sec`` -> Tier-1 ``sam`` -> all-tier ``sam`` -> ``lei`` -> ``pudl_ex21_sub``);
       multi-org ambiguity within ANY authoritative tier fails closed (never falls through!).
    3. DUNS non-contradiction: if TRI reports a 9-digit DUNS and the candidate org carries verified
       SAM DUNS record(s) that exclude it, reject fail-closed (preserving conflicting-DUNS holds!).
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
    stem_hits = by_stem.get(stem, []) if stem else []
    stem_distinctive = bool(stem) and (len(stem.split()) >= 2 or len(stem) >= 6)

    tiers: list[tuple[str, str, bool | None, bool]] = [
        ("sec", "cross_state_unique_sec", None, True),
        ("sam", "cross_state_unique_sam_t1", True, True),
        ("sam", "cross_state_unique_sam", None, False),
    ]
    if "lei" in allowed_systems:
        tiers.append(("lei", "cross_state_unique_lei", None, True))
    if "pudl_ex21_sub" in allowed_systems:
        tiers.append(("pudl_ex21_sub", "cross_state_unique_pudl", None, False))

    for sys_name, mode_label, require_t1, allow_stem in tiers:
        exact_tier = [
            h
            for h in ckey_hits
            if h[1] == sys_name and (require_t1 is None or h[4] is require_t1)
        ]
        exact_oids = {h[0] for h in exact_tier}
        if len(exact_oids) == 1:
            oid, tsys, tid, _hq_st, _t1 = exact_tier[0]
            if _check_duns_ok(oid):
                return (tsys, tid), mode_label
            return None
        if len(exact_oids) > 1:
            return None  # Ambiguous within authoritative tier -> hold fail-closed!

        if allow_stem and stem_distinctive:
            stem_tier = [
                h
                for h in stem_hits
                if h[1] == sys_name and (require_t1 is None or h[4] is require_t1)
            ]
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
            ticket_id="ss-wave3d-epa-tri",
            review_doc_path="evaluation/visual-reviews/epa-tri-basic.md",
            original_path="raw/epa-tri/tri_2024_us.zip",
            original_sha256="f" * 64,
            locator_or_page="2024_us.csv#record=2",
            viewed_image_path="evaluation/visual-reviews/epa-tri-sample.png",
            sample_limits="Phase A fixture-verified contract; full live EPA TRI Basic CSV visual review pinned prior to 3-INT Step 5.",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#epa-tri"
    relationship_types: tuple[str, ...] = ("epa_tri_parent_of",)
    asserters: tuple[str, ...] = ("epa:tri-basic",)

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
        pin_sha, _ = verify_input_pin(pin)

        duns_pin = ctx.input_pins.get("sam_duns_crosswalk")
        used_pins = [pin]
        if duns_pin is not None:
            verify_input_pin(duns_pin)
            used_pins.append(duns_pin)

        allowed_systems = _allowed_epa_parent_systems()
        (
            by_ckey,
            by_stem,
            by_ckey_state,
            verified_duns_orgs,
            org_verified_duns,
            base_fa_anchors,
        ) = _probe_base_spine_parents(
            ctx.base_tables,
            allowed_systems=allowed_systems,
            duns_crosswalk_path=Path(duns_pin.path) if duns_pin is not None else None,
        )
        fa_index = (
            load_federal_agency_index(ctx.base_tables)
            if "federal_agencies" in allowed_systems
            else None
        )
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "tri_fac", Path(pin.path))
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
            year = int(year_raw)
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
            if not std_parent:
                continue

            norm_parent = normalize_name(std_parent)
            ckey_parent = corp_match_key(std_parent)
            if not norm_parent or not ckey_parent:
                continue

            # J0-5 Tiered Parent Resolution:
            # 0) Authoritative federal agency match (e.g. US DEPARTMENT OF DEFENSE -> defense-department).
            # 1) Exact normalized corporate name + facility state match.
            # 2) Exact normalized corporate name + verified DUNS crosswalk match.
            # 3) Unambiguous cross-state Fortune 500 / multi-state corporate parent across
            #    SEC -> Tier-1 SAM -> all-tier SAM -> LEI -> PUDL (guarded by generic-token
            #    rejection + DUNS non-contradiction so conflicting DUNS still hold!).
            matched_target: tuple[str, str] | None = None
            corroboration_mode = ""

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
                    _oid, tsys, tid = state_hits[0]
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
                    by_stem=by_stem,
                    org_verified_duns=org_verified_duns,
                    allowed_systems=allowed_systems,
                )
                if cross_hit is not None:
                    matched_target, corroboration_mode = cross_hit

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
                                f"tri_facility_id={tri_id}; standardized_parent={std_parent}; "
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
        entity_obs = (
            pa.Table.from_pylist(entity_obs_list, schema=ENTITY_OBS_SCHEMA)
            if entity_obs_list
            else ENTITY_OBS_SCHEMA.empty_table()
        )
        id_claim = (
            pa.Table.from_pylist(id_claim_rows, schema=ID_CLAIM_SCHEMA)
            if id_claim_rows
            else ID_CLAIM_SCHEMA.empty_table()
        )
        rel_claim = (
            pa.Table.from_pylist(rel_claim_rows, schema=REL_CLAIM_SCHEMA)
            if rel_claim_rows
            else REL_CLAIM_SCHEMA.empty_table()
        )
        label_claim = LABEL_CLAIM_SCHEMA.empty_table()
        judgement_or_queue = (
            pa.Table.from_pylist(jq_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
            if jq_rows
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )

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
