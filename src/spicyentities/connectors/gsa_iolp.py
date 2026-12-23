"""Declarative Wave 2C connector for GSA IOLP Federal Leases & Properties.

Consumes pinned ``gsa_iolp_leases`` (and optional ``gsa_iolp_properties``)
Parquet tables from ``data.spicygov.ai`` (``generations/gsa-iolp/``).

Hard invariants:
1. NEVER mints physical buildings as ``organizations`` (``entity_obs`` is ALWAYS
   empty!).
2. Validates ``lease_effective_date <= lease_expiration_date``; inverted dates
   are held in ``review_queue`` and never emitted as invalid relationship intervals.
3. Emits bounded ``leases_facility_from`` relationships and agency facility
   ``label_claim``s ONLY when ``asset_name`` / ``installation_name`` unambiguously
   resolves to a curated ``federal_agencies`` slug (never guessing on bare street
   addresses like ``'2 UNION PLAZA'``).
4. Holds uncorroborated facility/lessor strings in ``review_queue`` (zero bare
   name-only merges!).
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
from spicyentities.relationships import NO_VALUE_NAMES, mention_identifier

GSA_IOLP_METHOD_VERSION = "gsa-iolp-connector@1.0"
GSA_IOLP_RULING_INVERTED_DATES = "gsa-iolp-inverted-dates-held"
GSA_IOLP_RULING_UNCORROBORATED_LESSOR = "gsa-iolp-lessor-uncorroborated-held"
MAX_GSA_IOLP_REL_ROWS = 7_500

_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES)

# Verified against spicyentities.agencies.load_agency_view() (RefSpec Agency Registry View 1.9).
# Exact agency-code lookup used ONLY when an explicit agency-code column is present.
EXACT_AGENCY_CODE_SLUGS: Mapping[str, str] = {
    "ATF": "alcohol-tobacco-firearms-and-explosives-bureau",
    "BLM": "land-management-bureau",
    "BOP": "prisons-bureau",
    "CBP": "u-s-customs-and-border-protection",
    "DEA": "drug-enforcement-administration",
    "DHS": "homeland-security-department",
    "DOD": "defense-department",
    "DOE": "energy-department",
    "DOI": "interior-department",
    "DOJ": "justice-department",
    "DOL": "labor-department",
    "DOT": "transportation-department",
    "EPA": "environmental-protection-agency",
    "FAA": "federal-aviation-administration",
    "FBI": "federal-bureau-of-investigation",
    "FCC": "federal-communications-commission",
    "FDA": "food-and-drug-administration",
    "FEMA": "federal-emergency-management-agency",
    "FTC": "federal-trade-commission",
    "FWS": "fish-and-wildlife-service",
    "GSA": "general-services-administration",
    "HHS": "health-and-human-services-department",
    "HUD": "housing-and-urban-development-department",
    "ICE": "u-s-immigration-and-customs-enforcement",
    "IRS": "internal-revenue-service",
    "NOAA": "national-oceanic-and-atmospheric-administration",
    "OSHA": "occupational-safety-and-health-administration",
    "SBA": "small-business-administration",
    "SEC": "securities-and-exchange-commission",
    "SSA": "social-security-administration",
    "USCG": "coast-guard",
    "USCIS": "u-s-citizenship-and-immigration-services",
    "USDA": "agriculture-department",
    "VA": "veterans-affairs-department",
}

# Strict unambiguous free-text leading phrases/prefixes in GSA IOLP asset_name / installation_name.
# Short ambiguous 2-3 char tokens that collide with state abbreviations or English words
# (e.g. "VA BEACH PLAZA", "ICE HOUSE", "DOE RUN", "DOT PLAZA", "SEC BLDG") are NEVER matched bare;
# they require either an explicit agency_code column, a full agency name, or a qualified federal
# sub-office phrase (e.g. "ICE HSI", "ICE ERO", "VA MEDICAL", "VA CLINIC", "U.S. DOE").
CURATED_FACILITY_AGENCY_PREFIXES: tuple[tuple[str, str], ...] = (
    ("SOCIAL SECURITY ADMINISTRATION", "social-security-administration"),
    ("INTERNAL REVENUE SERVICE", "internal-revenue-service"),
    ("FEDERAL BUREAU OF INVESTIGATION", "federal-bureau-of-investigation"),
    ("DEPARTMENT OF VETERANS AFFAIRS", "veterans-affairs-department"),
    ("VETERANS AFFAIRS", "veterans-affairs-department"),
    ("ENVIRONMENTAL PROTECTION AGENCY", "environmental-protection-agency"),
    ("FOOD AND DRUG ADMINISTRATION", "food-and-drug-administration"),
    ("CUSTOMS AND BORDER PROTECTION", "u-s-customs-and-border-protection"),
    ("IMMIGRATION AND CUSTOMS ENFORCEMENT", "u-s-immigration-and-customs-enforcement"),
    ("DRUG ENFORCEMENT ADMINISTRATION", "drug-enforcement-administration"),
    ("SMALL BUSINESS ADMINISTRATION", "small-business-administration"),
    ("FEDERAL AVIATION ADMINISTRATION", "federal-aviation-administration"),
    ("FEDERAL EMERGENCY MANAGEMENT AGENCY", "federal-emergency-management-agency"),
    ("GENERAL SERVICES ADMINISTRATION", "general-services-administration"),
    ("DEPARTMENT OF AGRICULTURE", "agriculture-department"),
    ("DEPARTMENT OF HOMELAND SECURITY", "homeland-security-department"),
    ("DEPARTMENT OF JUSTICE", "justice-department"),
    ("DEPARTMENT OF LABOR", "labor-department"),
    ("DEPARTMENT OF ENERGY", "energy-department"),
    ("DEPARTMENT OF THE INTERIOR", "interior-department"),
    ("DEPARTMENT OF TRANSPORTATION", "transportation-department"),
    ("ICE HSI", "u-s-immigration-and-customs-enforcement"),
    ("ICE ERO", "u-s-immigration-and-customs-enforcement"),
    ("ICE OPLA", "u-s-immigration-and-customs-enforcement"),
    ("VA MEDICAL", "veterans-affairs-department"),
    ("VA CLINIC", "veterans-affairs-department"),
    ("VA HOSPITAL", "veterans-affairs-department"),
    ("VA CBOC", "veterans-affairs-department"),
    ("VA REGIONAL", "veterans-affairs-department"),
    ("VA VET CENTER", "veterans-affairs-department"),
    ("VA HEALTHCARE", "veterans-affairs-department"),
    ("VA HEALTH CARE", "veterans-affairs-department"),
    ("U.S. DOE", "energy-department"),
    ("US DOE", "energy-department"),
    ("U.S. DOT", "transportation-department"),
    ("US DOT", "transportation-department"),
    ("USDA", "agriculture-department"),
    ("OSHA", "occupational-safety-and-health-administration"),
    ("USCIS", "u-s-citizenship-and-immigration-services"),
    ("FEMA", "federal-emergency-management-agency"),
    ("NOAA", "national-oceanic-and-atmospheric-administration"),
    ("USCG", "coast-guard"),
    ("SSA", "social-security-administration"),
    ("IRS", "internal-revenue-service"),
    ("FBI", "federal-bureau-of-investigation"),
)
_PREFIX_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = tuple(
    (re.compile(rf"(?i)^(?:U\.?S\.?\s+)?{re.escape(prefix)}(?:\b|[\s,/-])"), slug)
    for prefix, slug in CURATED_FACILITY_AGENCY_PREFIXES
)


def _clean_text(value: object) -> str:
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _parse_date(value: object) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    raw = _clean_text(value)
    if not raw:
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(raw[:10], fmt).date()
        except ValueError:
            continue
    return None


def _open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _register_parquet_literal(con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path) -> None:
    raw = str(parquet_path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(parquet_path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def resolve_facility_agency_slug(
    asset_name: str,
    installation_name: str,
    *,
    agency_code: str = "",
) -> str | None:
    """Resolve a federal agency slug from an explicit agency_code or unmistakable agency phrase."""
    code = _clean_text(agency_code).upper()
    if code and code in EXACT_AGENCY_CODE_SLUGS:
        return EXACT_AGENCY_CODE_SLUGS[code]
    for candidate in (_clean_text(asset_name), _clean_text(installation_name)):
        if not candidate or normalize_name(candidate) in _NO_VALUE_SET:
            continue
        for pat, slug in _PREFIX_PATTERNS:
            if pat.match(candidate):
                return slug
    return None


@dataclass(frozen=True, slots=True)
class GsaIolpConnector:
    """Declarative Wave 2C connector for GSA IOLP federal leases and agency facilities."""

    name: str = "gsa_iolp"
    version: str = "2c.1.0"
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
                "Reads public GSA IOLP real-property lease and building inventories; never mints "
                "physical buildings as organizations; emits agency-facility edges strictly on "
                "unambiguous federal agency anchors and holds uncorroborated facility/lessor strings."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave2c-gsa-iolp",
            review_doc_path="artifacts/spicyentities-wave2-visual-reviews-20261223/VISUAL-REVIEW.md",
            original_path="corpora/spicyregs/raw/objects/sha256/1e/1e735434fa9b684f2edf189edf604785886bef7034967347dab2c84893b2c36d",
            original_sha256="1e735434fa9b684f2edf189edf604785886bef7034967347dab2c84893b2c36d",
            locator_or_page="2026-11-6-iolp-leases.xlsx#Sheet1!Row2-4;2026-11-6-iolp-buildings.xlsx#Sheet1!Row2-4",
            viewed_image_path="artifacts/spicyentities-wave2-visual-reviews-20261223/images/08_gsa_iolp.png",
            sample_limits=(
                "Visually inspected retained XLSX originals (leases + companion buildings SHA-256 b4218dd3...): "
                "confirmed zero lessor/UEI/tenant columns, M/D/YYYY date parsing (0 true inversions), and physical building non-minting."
            ),
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#gsa-iolp"
    identifier_systems: tuple[str, ...] = ("federal_agencies",)
    relationship_types: tuple[str, ...] = ("leases_facility_from",)
    asserters: tuple[str, ...] = ("gsa:iolp-leases",)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract corroborated agency-facility lease edges and metadata without minting buildings."""
        if "gsa_iolp_leases" not in ctx.input_pins:
            raise ValueError("GsaIolpConnector requires pinned input 'gsa_iolp_leases' in ctx.input_pins")

        lease_pin = ctx.input_pins["gsa_iolp_leases"]
        prop_pin = ctx.input_pins.get("gsa_iolp_properties")
        used_pins: list[ConnectorInputPin] = [lease_pin]
        verify_input_pin(lease_pin)
        if prop_pin is not None:
            verify_input_pin(prop_pin)
            used_pins.append(prop_pin)

        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "gsa_leases_raw", Path(lease_pin.path))
            prop_by_loc: dict[str, tuple[str, str, str]] = {}
            prop_rows_for_labels: list[tuple[Any, ...]] = []
            lease_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE gsa_leases_raw").fetchall()}
            lease_ag_expr = "agency_code" if "agency_code" in lease_cols else "NULL::VARCHAR AS agency_code"
            if prop_pin is not None:
                _register_parquet_literal(con, "gsa_props_raw", Path(prop_pin.path))
                prop_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE gsa_props_raw").fetchall()}
                prop_ag_expr = "agency_code" if "agency_code" in prop_cols else "NULL::VARCHAR AS agency_code"
                prop_rows_for_labels = con.execute(
                    f"""
                    SELECT location_code, asset_name, installation_name, city, state,
                           ownership, building_status, snapshot_date, {prop_ag_expr}
                    FROM gsa_props_raw
                    ORDER BY location_code ASC
                    """
                ).fetchall()
                for loc_code, p_asset, p_inst, _city, _st, _own, b_status, _snap, _pag in prop_rows_for_labels:
                    lc = _clean_text(loc_code)
                    if lc:
                        prop_by_loc[lc] = (_clean_text(p_asset), _clean_text(p_inst), _clean_text(b_status))

            lease_rows = con.execute(
                f"""
                SELECT location_code, asset_name, installation_name, gsa_region,
                       city, state, ownership, asset_type, lease_number,
                       lease_effective_date, lease_expiration_date, snapshot_date,
                       source_record_id, {lease_ag_expr}
                FROM gsa_leases_raw
                ORDER BY COALESCE(lease_number, '') ASC, COALESCE(location_code, '') ASC
                """
            ).fetchall()
        finally:
            con.close()

        rel_agg: dict[tuple[str, str, date], dict[str, Any]] = {}
        label_rows: list[dict[str, Any]] = []
        queue_rows: list[dict[str, Any]] = []
        seen_labels: set[tuple[str, str, str]] = set()
        queued_lessors: set[str] = set()

        for (
            location_code,
            asset_name,
            installation_name,
            gsa_region,
            city,
            state,
            ownership,
            asset_type,
            lease_number,
            eff_date_raw,
            exp_date_raw,
            snap_date_raw,
            src_rec_id,
            lease_ag_code_raw,
        ) in lease_rows:
            loc_code = _clean_text(location_code)
            lease_num = _clean_text(lease_number)
            asset_clean = _clean_text(asset_name)
            inst_clean = _clean_text(installation_name)
            if loc_code in prop_by_loc:
                p_asset, p_inst, _ = prop_by_loc[loc_code]
                if not asset_clean:
                    asset_clean = p_asset
                if (not inst_clean or normalize_name(inst_clean) in _NO_VALUE_SET) and p_inst:
                    inst_clean = p_inst

            eff_d = _parse_date(eff_date_raw)
            exp_d = _parse_date(exp_date_raw)
            snap_d = _parse_date(snap_date_raw)

            loc_payload: dict[str, Any] = {
                "location_code": loc_code,
                "lease_number": lease_num,
                "gsa_region": _clean_text(gsa_region),
            }
            if _clean_text(src_rec_id):
                loc_payload["source_record_id"] = _clean_text(src_rec_id)
            ev_locator = (
                f"spicy-regs:gsa_iolp_leases@sha256:{lease_pin.sha256}"
                f"#{_compact_json(loc_payload)}"
            )

            # Validate lease_effective_date <= lease_expiration_date!
            if eff_d is not None and exp_d is not None and eff_d > exp_d:
                inv_key = normalize_name(f"{lease_num} {loc_code} {asset_clean}") or "inverted"
                queue_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "org_mention",
                    "left_source_identifier": mention_identifier("gsa-iolp-facility", inv_key),
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "held",
                    "evidence_grade": None,
                    "method_version": GSA_IOLP_METHOD_VERSION,
                    "actor": "connector:gsa_iolp",
                    "created_at": now_utc,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"Inverted GSA IOLP lease dates ({eff_d} > {exp_d}) for "
                        f"lease={lease_num!r} location={loc_code!r}"
                    ),
                    "audience": "internal_evidence_only",
                    "category": "gsa-iolp-inverted-lease-dates",
                    "reason": "lease_expiration_date precedes lease_effective_date",
                    "locator": ev_locator,
                    "disposition": "held",
                    "ruling": GSA_IOLP_RULING_INVERTED_DATES,
                    "source_sha256": lease_pin.sha256,
                })
                continue

            agency_slug = resolve_facility_agency_slug(
                asset_clean, inst_clean, agency_code=_clean_text(lease_ag_code_raw)
            )
            if agency_slug is None:
                continue  # Unmapped physical buildings/addresses stay strictly out of organizations & rel_claim!

            city_clean = _clean_text(city)
            state_clean = _clean_text(state).upper()
            facility_parts = [p for p in (asset_clean, lease_num, city_clean, state_clean) if p]
            facility_desc = " | ".join(facility_parts)
            facility_norm = normalize_name(f"{loc_code} {lease_num} {asset_clean}")
            if not facility_norm:
                continue

            valid_from = eff_d or snap_d or ctx.as_of
            validity_basis = "stated" if eff_d is not None else "snapshot"
            # last_observed_on comes strictly from snapshot/as_of, NEVER future lease_expiration_date!
            obs_anchor = snap_d or ctx.as_of
            last_obs = max(valid_from, obs_anchor)
            obj_mention_id = mention_identifier("gsa-iolp-facility", facility_norm)

            role_parts = [p for p in (f"lease:{lease_num}" if lease_num else "", f"region:{_clean_text(gsa_region)}" if _clean_text(gsa_region) else "", _clean_text(ownership)) if p]
            role_detail = "|".join(role_parts) if role_parts else None

            rkey = (agency_slug, obj_mention_id, valid_from)
            existing = rel_agg.get(rkey)
            if existing is None:
                rel_agg[rkey] = {
                    "relationship_type": "leases_facility_from",
                    "subject_kind": "organization",
                    "subject_system": "federal_agencies",
                    "subject_identifier": agency_slug,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "org_mention",
                    "object_identifier": obj_mention_id,
                    "object_mention_text": facility_desc,
                    "valid_from": valid_from,
                    "valid_through": exp_d,
                    "validity_basis": validity_basis,
                    "first_observed_on": valid_from,
                    "last_observed_on": last_obs,
                    "observation_count": 1,
                    "role_detail": role_detail,
                    "asserted_by": "gsa:iolp-leases",
                    "method_version": GSA_IOLP_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": "publisher_stated_name_endpoint",
                    "audience": "publishable",
                    "source_sha256": lease_pin.sha256,
                }
            else:
                existing["observation_count"] += 1

            # Hold uncorroborated facility/lessor mention in review_queue (zero bare name-only merges)
            if obj_mention_id not in queued_lessors:
                queued_lessors.add(obj_mention_id)
                queue_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "org_mention",
                    "left_source_identifier": obj_mention_id,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "held",
                    "evidence_grade": None,
                    "method_version": GSA_IOLP_METHOD_VERSION,
                    "actor": "connector:gsa_iolp",
                    "created_at": now_utc,
                    "retracted_at": None,
                    "rationale_or_detail": f"Uncorroborated GSA IOLP leased facility/lessor: {facility_desc}",
                    "audience": "internal_evidence_only",
                    "category": "gsa-iolp-uncorroborated-lessor",
                    "reason": "GSA IOLP lease record has no corroborated commercial lessor UEI/CIK anchor",
                    "locator": ev_locator,
                    "disposition": "held",
                    "ruling": GSA_IOLP_RULING_UNCORROBORATED_LESSOR,
                    "source_sha256": lease_pin.sha256,
                })

            # Bounded agency-facility location metadata label on federal_agencies
            lbl_text = f"GSA Lease {lease_num or loc_code}: {asset_clean}"
            if city_clean and state_clean:
                lbl_text = f"{lbl_text} ({city_clean}, {state_clean})"
            lk = (agency_slug, "matching_alias", lbl_text)
            if lk not in seen_labels:
                seen_labels.add(lk)
                label_rows.append({
                    "entity_kind": "organization",
                    "anchor_system": "federal_agencies",
                    "anchor_identifier": agency_slug,
                    "label_kind": "matching_alias",
                    "label": lbl_text,
                    "tenure": 0,
                    "valid_from": eff_d,
                    "valid_through": exp_d,
                    "source_sha256": lease_pin.sha256,
                })

        # Optional owned/managed property metadata labels on corroborated federal_agencies (zero org minting!)
        if prop_pin is not None:
            for loc_code, p_asset, p_inst, city, state, ownership, _b_status, snap_d_raw, prop_ag_raw in prop_rows_for_labels:
                agency_slug = resolve_facility_agency_slug(
                    _clean_text(p_asset), _clean_text(p_inst), agency_code=_clean_text(prop_ag_raw)
                )
                if agency_slug is None:
                    continue
                lc = _clean_text(loc_code)
                asset_clean = _clean_text(p_asset)
                city_clean = _clean_text(city)
                state_clean = _clean_text(state).upper()
                own_clean = _clean_text(ownership) or "facility"
                lbl_text = f"GSA {own_clean.title()} {lc}: {asset_clean}"
                if city_clean and state_clean:
                    lbl_text = f"{lbl_text} ({city_clean}, {state_clean})"
                lk = (agency_slug, "matching_alias", lbl_text)
                if lk not in seen_labels:
                    seen_labels.add(lk)
                    label_rows.append({
                        "entity_kind": "organization",
                        "anchor_system": "federal_agencies",
                        "anchor_identifier": agency_slug,
                        "label_kind": "matching_alias",
                        "label": lbl_text,
                        "tenure": 0,
                        "valid_from": _parse_date(snap_d_raw),
                        "valid_through": None,
                        "source_sha256": prop_pin.sha256,
                    })

        rel_rows = sorted(
            rel_agg.values(),
            key=lambda r: (r["subject_identifier"], r["object_identifier"], r["valid_from"]),
        )
        if len(rel_rows) > MAX_GSA_IOLP_REL_ROWS:
            raise ValueError(
                f"GsaIolpConnector exceeded bounded rel_claim budget ({len(rel_rows)} > {MAX_GSA_IOLP_REL_ROWS})"
            )
        label_rows.sort(key=lambda r: (r["anchor_identifier"], r["label_kind"], r["label"], r["tenure"]))
        queue_rows.sort(key=lambda r: (r["category"] or "", r["left_source_identifier"], r["locator"]))

        out = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=_table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=_table_from_rows(label_rows, LABEL_CLAIM_SCHEMA),
            judgement_or_queue=_table_from_rows(queue_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=tuple(used_pins),
        )
        validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="gsa_iolp.entity_obs")
        validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="gsa_iolp.id_claim")
        validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="gsa_iolp.rel_claim")
        validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="gsa_iolp.label_claim")
        validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="gsa_iolp.judgement_or_queue")
        return out


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


__all__ = [
    "CURATED_FACILITY_AGENCY_PREFIXES",
    "EXACT_AGENCY_CODE_SLUGS",
    "GSA_IOLP_METHOD_VERSION",
    "GSA_IOLP_RULING_INVERTED_DATES",
    "GSA_IOLP_RULING_UNCORROBORATED_LESSOR",
    "MAX_GSA_IOLP_REL_ROWS",
    "GsaIolpConnector",
    "resolve_facility_agency_slug",
]
