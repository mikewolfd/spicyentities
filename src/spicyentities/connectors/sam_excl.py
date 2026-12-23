"""Declarative Wave 2C connector for SAM.gov Exclusions (non-individual debarments).

Consumes pinned ``sam_exclusion_observations`` Parquet from ``data.spicygov.ai``
(``generations/sam-exclusions/``).

Hard privacy & identity invariants:
1. HARD PRIVACY FILTER: strictly requires
   ``LOWER(TRIM(COALESCE(classification_raw, ''))) <> 'individual'`` AND blank
   ``first_name_raw``, ``middle_name_raw``, ``last_name_raw``, ``prefix_raw``,
   ``suffix_raw`` — ZERO private individual debarments in public export!
2. Exact identifier linking: validates ``uei`` against SAM UEI grammar
   (``^[A-Z0-9]{12}$``) before attaching ``sam_exclusion_id`` (`multiple`) onto
   an existing ``sam`` spine org (or a ``tier2_ref`` org); records validated
   ``cage_code`` and ``npi`` in ``evidence_locator`` metadata without violating
   ``guard:system-single-kind``.
3. Exact date handling: treats ``termination_date_raw = 'Indefinite'`` as
   ``valid_through = None, validity_basis = 'stated'`` (when ``active_date_raw``
   is valid), and holds inverted ``termination_date < active_date`` in
   ``review_queue``.
4. Curated federal agency crosswalk mapping ``excluding_agency_raw`` to
   ``federal_agencies`` slugs (unmapped codes fall back cleanly to ``org_mention``
   ``sam-excl-agency:<sha16>``; zero fuzzy guessing).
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

SAM_EXCLUSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
SAM_UEI_RE = re.compile(r"^[A-Z0-9]{12}$")
CAGE_RE = re.compile(r"^[A-Z0-9]{5}$")
NPI_RE = re.compile(r"^[0-9]{10}$")
SAM_EXCL_METHOD_VERSION = "sam-excl-connector@1.0"
SAM_EXCL_RULING_INVERTED_DATES = "sam-excl-inverted-dates-held"

ALLOWED_SAM_EXCL_CLASSIFICATIONS: tuple[str, ...] = (
    "firm",
    "special entity designation",
    "vessel",
)

_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES)

# Verified against spicyentities.agencies.load_agency_view() (RefSpec Agency Registry View 1.9).
CURATED_EXCLUDING_AGENCY_SLUGS: Mapping[str, str] = {
    "ATF": "alcohol-tobacco-firearms-and-explosives-bureau",
    "BOP": "prisons-bureau",
    "CBP": "u-s-customs-and-border-protection",
    "DHS": "homeland-security-department",
    "DLA": "defense-logistics-agency",
    "DOC": "commerce-department",
    "DOD": "defense-department",
    "DOE": "energy-department",
    "DOI": "interior-department",
    "DOJ": "justice-department",
    "DOL": "labor-department",
    "DOT": "transportation-department",
    "ED": "education-department",
    "EPA": "environmental-protection-agency",
    "FBI": "federal-bureau-of-investigation",
    "FCC": "federal-communications-commission",
    "FDIC": "federal-deposit-insurance-corporation",
    "FEMA": "federal-emergency-management-agency",
    "FTC": "federal-trade-commission",
    "GSA": "general-services-administration",
    "HHS": "health-and-human-services-department",
    "HUD": "housing-and-urban-development-department",
    "ICE": "u-s-immigration-and-customs-enforcement",
    "IRS": "internal-revenue-service",
    "NASA": "national-aeronautics-and-space-administration",
    "NARA": "national-archives-and-records-administration",
    "NRC": "nuclear-regulatory-commission",
    "NSF": "national-science-foundation",
    "OFAC": "foreign-assets-control-office",
    "OPM": "personnel-management-office",
    "SBA": "small-business-administration",
    "SEC": "securities-and-exchange-commission",
    "SSA": "social-security-administration",
    "STATE": "state-department",
    "TREAS": "treasury-department",
    "USA": "army-department",
    "USAF": "air-force-department",
    "USAID": "agency-for-international-development",
    "USCG": "coast-guard",
    "USDA": "agriculture-department",
    "USN": "navy-department",
    "USPS": "postal-service",
    "VA": "veterans-affairs-department",
}


def _clean_text(value: object) -> str:
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _parse_sam_date(value: object) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    raw = _clean_text(value)
    if not raw or raw.lower() in {"indefinite", "none", "n/a", "null"}:
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d", "%Y%m%d"):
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


def _load_base_sam_ueis(con: duckdb.DuckDBPyConnection, base_tables: Mapping[str, Path]) -> set[str]:
    ids_path = base_tables.get("linked/entity-identifiers")
    if ids_path is None or not Path(ids_path).is_file():
        return set()
    _register_parquet_literal(con, "base_sam_ids", Path(ids_path))
    rows = con.execute(
        """
        SELECT DISTINCT source_identifier
        FROM base_sam_ids
        WHERE entity_kind = 'organization'
          AND source_system = 'sam'
          AND audience = 'publishable'
        """
    ).fetchall()
    return {str(r[0]) for r in rows if r[0]}


def _load_agency_code_map(con: duckdb.DuckDBPyConnection, base_tables: Mapping[str, Path]) -> dict[str, str]:
    mapping = dict(CURATED_EXCLUDING_AGENCY_SLUGS)
    ag_path = base_tables.get("source/federal-agencies")
    if ag_path is None or not Path(ag_path).is_file():
        return mapping
    _register_parquet_literal(con, "base_agencies", Path(ag_path))
    rows = con.execute(
        """
        SELECT UPPER(TRIM(short_name)), TRIM(agency_id)
        FROM base_agencies
        WHERE NULLIF(TRIM(short_name), '') IS NOT NULL
          AND NULLIF(TRIM(agency_id), '') IS NOT NULL
        """
    ).fetchall()
    counts: dict[str, set[str]] = {}
    for code, slug in rows:
        counts.setdefault(str(code), set()).add(str(slug))
    for code, slugs in counts.items():
        if len(slugs) == 1 and code not in mapping:
            mapping[code] = next(iter(slugs))
    return mapping


@dataclass(frozen=True, slots=True)
class SamExclConnector:
    """Declarative Wave 2C connector for SAM.gov non-individual entity exclusions."""

    name: str = "sam_excl"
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
                "Strictly drops all Individual debarments (classification_raw = 'individual' or "
                "non-blank personal name fields); links organizations via validated UEI and "
                "multiple-multiplicity sam_exclusion_id."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave2c-sam-excl",
            review_doc_path="artifacts/spicyentities-wave2-visual-reviews-20261223/VISUAL-REVIEW.md",
            original_path="corpora/spicyregs/raw/objects/sha256/12/1236ac288a8c0490072bf37cd6b452a8be815d76f5763c0e192831c9abae1822",
            original_sha256="1236ac288a8c0490072bf37cd6b452a8be815d76f5763c0e192831c9abae1822",
            locator_or_page="SAM_Exclusions_Public_Extract_V2_26316.CSV#L1,L2,L133938,L133974,L134114,L136037,L138955",
            viewed_image_path="artifacts/spicyentities-wave2-visual-reviews-20261223/images/05_sam_exclusions.png",
            sample_limits=(
                "Visually inspected SAM_Exclusions_Public_Extract_V2_26316.CSV (169,188 rows: 133,936 Individual PII excluded; "
                "malformed UEI '00000' at L138955 rejected; 'Indefinite' termination dates and spelling drift verified)."
            ),
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#sam-exclusions"
    identifier_systems: tuple[str, ...] = ("sam_exclusion_id", "sam", "federal_agencies")
    relationship_types: tuple[str, ...] = ("excluded_by_agency",)
    asserters: tuple[str, ...] = ("sam:exclusions",)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract non-individual SAM exclusions, sam_exclusion_id claims, and excluded_by_agency edges."""
        if "sam_exclusion_observations" not in ctx.input_pins:
            raise ValueError("SamExclConnector requires pinned input 'sam_exclusion_observations' in ctx.input_pins")

        pin = ctx.input_pins["sam_exclusion_observations"]
        verify_input_pin(pin)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "sam_excl_raw", Path(pin.path))
            base_sam_ueis = _load_base_sam_ueis(con, ctx.base_tables)
            agency_map = _load_agency_code_map(con, ctx.base_tables)

            # HARD PRIVACY FILTER IN DUCKDB: explicit non-individual allowlist + blank personal name fields.
            rows = con.execute(
                """
                SELECT native_id, classification_raw, name_raw, uei, cage_code, npi,
                       exclusion_program_raw, excluding_agency_raw, exclusion_type_raw,
                       active_date_raw, termination_date_raw, creation_date_raw,
                       snapshot_date, record_status_raw
                FROM sam_excl_raw
                WHERE LOWER(TRIM(COALESCE(classification_raw, ''))) IN (
                    'firm', 'special entity designation', 'vessel'
                )
                  AND NULLIF(TRIM(COALESCE(first_name_raw, '')), '') IS NULL
                  AND NULLIF(TRIM(COALESCE(middle_name_raw, '')), '') IS NULL
                  AND NULLIF(TRIM(COALESCE(last_name_raw, '')), '') IS NULL
                  AND NULLIF(TRIM(COALESCE(prefix_raw, '')), '') IS NULL
                  AND NULLIF(TRIM(COALESCE(suffix_raw, '')), '') IS NULL
                ORDER BY native_id ASC
                """
            ).fetchall()
        finally:
            con.close()

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        label_claim_rows: list[dict[str, Any]] = []
        rel_agg: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
        queue_rows: list[dict[str, Any]] = []

        emitted_obs: set[str] = set()
        seen_id_claims: set[tuple[str, str, str, str]] = set()
        seen_labels: set[tuple[str, str, str, str]] = set()

        for (
            native_id,
            classification_raw,
            name_raw,
            uei_raw,
            cage_raw,
            npi_raw,
            program_raw,
            agency_raw,
            excl_type_raw,
            active_raw,
            term_raw,
            creation_raw,
            snapshot_raw,
            rec_status_raw,
        ) in rows:
            excl_id = _clean_text(native_id)
            if not SAM_EXCLUSION_ID_RE.fullmatch(excl_id):
                continue

            name_clean = _clean_text(name_raw)
            norm_name = normalize_name(name_clean)
            if not name_clean or not norm_name or norm_name in _NO_VALUE_SET:
                continue

            uei_clean = _clean_text(uei_raw).upper()
            valid_uei = uei_clean if SAM_UEI_RE.fullmatch(uei_clean) else None
            cage_clean = _clean_text(cage_raw).upper()
            valid_cage = cage_clean if CAGE_RE.fullmatch(cage_clean) else None
            npi_clean = _clean_text(npi_raw)
            valid_npi = npi_clean if NPI_RE.fullmatch(npi_clean) else None

            if valid_uei is not None:
                anchor_sys = "sam"
                anchor_id = valid_uei
                emit_obs_needed = valid_uei not in base_sam_ueis
            else:
                anchor_sys = "sam_exclusion_id"
                anchor_id = excl_id
                emit_obs_needed = True

            active_d = _parse_sam_date(active_raw)
            term_text = _clean_text(term_raw)
            is_indefinite = term_text.lower() == "indefinite"
            term_d = None if is_indefinite else _parse_sam_date(term_raw)
            creation_d = _parse_sam_date(creation_raw)
            snapshot_d = _parse_sam_date(snapshot_raw)

            valid_from = active_d or creation_d or snapshot_d or ctx.as_of
            validity_basis = "stated" if active_d is not None else "observed_span"

            loc_payload: dict[str, Any] = {
                "native_id": excl_id,
                "classification": _clean_text(classification_raw),
                "excluding_agency_raw": _clean_text(agency_raw),
                "active_date_raw": _clean_text(active_raw),
                "termination_date_raw": term_text,
            }
            if valid_uei is not None:
                loc_payload["uei"] = valid_uei
            if valid_cage is not None:
                loc_payload["cage_code"] = valid_cage
            if valid_npi is not None:
                loc_payload["npi"] = valid_npi
            if _clean_text(rec_status_raw):
                loc_payload["record_status_raw"] = _clean_text(rec_status_raw)
            ev_locator = (
                f"spicy-regs:sam_exclusion_observations@sha256:{pin.sha256}"
                f"#{_compact_json(loc_payload)}"
            )

            # Guard against inverted dates (keyed strictly on the bad exclusion record, NEVER poisoning parent SAM UEI!)
            if term_d is not None and term_d < valid_from:
                queue_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "sam_exclusion_id",
                    "left_source_identifier": excl_id,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "held",
                    "evidence_grade": None,
                    "method_version": SAM_EXCL_METHOD_VERSION,
                    "actor": "connector:sam_excl",
                    "created_at": now_utc,
                    "retracted_at": None,
                    "rationale_or_detail": f"Inverted SAM exclusion dates ({valid_from} > {term_d}) on {excl_id}",
                    "audience": "internal_evidence_only",
                    "category": "sam-excl-inverted-dates",
                    "reason": "termination_date_raw precedes active_date_raw",
                    "locator": ev_locator,
                    "disposition": "held",
                    "ruling": SAM_EXCL_RULING_INVERTED_DATES,
                    "source_sha256": pin.sha256,
                })
                continue

            obs_key = f"sam_excl:{anchor_sys}:{anchor_id}"
            is_new_obs = emit_obs_needed and obs_key not in emitted_obs
            if is_new_obs:
                emitted_obs.add(obs_key)
                rec_inactive = _clean_text(rec_status_raw).lower() in {"inactive", "expired", "terminated"}
                entity_obs_rows.append({
                    "obs_key": obs_key,
                    "entity_kind": "organization",
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "canonical_name": name_clean,
                    "normalized_name": norm_name,
                    "role_or_kind": "excluded_organization",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": None,
                    "country": None,
                    "birth_year": None,
                    "status": "inactive" if rec_inactive else "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": ev_locator,
                })

            # Attach sam_exclusion_id claim (primary only when non-UEI anchor; secondary on SAM UEI)
            id_key = (anchor_sys, anchor_id, "sam_exclusion_id", excl_id)
            if id_key not in seen_id_claims:
                seen_id_claims.add(id_key)
                id_claim_rows.append({
                    "entity_kind": "organization",
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "source_system": "sam_exclusion_id",
                    "source_identifier": excl_id,
                    "is_primary": anchor_sys == "sam_exclusion_id",
                    "valid_from": valid_from,
                    "valid_through": term_d,
                    "audience": "publishable",
                    "evidence_grade": "E1" if anchor_sys == "sam_exclusion_id" else "E2",
                    "method_version": SAM_EXCL_METHOD_VERSION,
                    "source_sha256": pin.sha256,
                    "evidence_locator": ev_locator,
                })

            lbl_kind = "canonical" if is_new_obs else "alias"
            lk = (anchor_sys, anchor_id, lbl_kind, name_clean)
            if lk not in seen_labels:
                seen_labels.add(lk)
                label_claim_rows.append({
                    "entity_kind": "organization",
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "label_kind": lbl_kind,
                    "label": name_clean,
                    "tenure": 0,
                    "valid_from": valid_from,
                    "valid_through": term_d,
                    "source_sha256": pin.sha256,
                })

            # Emit excluded_by_agency edge when excluding_agency_raw is non-blank
            ag_clean = _clean_text(agency_raw)
            if not ag_clean or normalize_name(ag_clean) in _NO_VALUE_SET:
                continue

            ag_slug = agency_map.get(ag_clean.upper())
            if ag_slug is not None:
                obj_sys = "federal_agencies"
                obj_id = ag_slug
                obj_mention_text: str | None = None
                assertion_basis = "publisher_stated"
            else:
                obj_sys = "org_mention"
                obj_id = mention_identifier("sam-excl-agency", normalize_name(ag_clean))
                obj_mention_text = ag_clean
                assertion_basis = "publisher_stated_name_endpoint"

            prog_clean = _clean_text(program_raw)
            type_clean = _clean_text(excl_type_raw)
            role_parts = [p for p in (prog_clean, type_clean) if p]
            role_detail = ":".join(role_parts) if role_parts else None
            # Observed date derives strictly from snapshot/as_of, NEVER future termination_date!
            obs_anchor = snapshot_d or ctx.as_of
            last_obs = max(valid_from, obs_anchor)

            rkey = (anchor_sys, anchor_id, obj_sys, obj_id, valid_from)
            existing = rel_agg.get(rkey)
            if existing is None:
                rel_agg[rkey] = {
                    "relationship_type": "excluded_by_agency",
                    "subject_kind": "organization",
                    "subject_system": anchor_sys,
                    "subject_identifier": anchor_id,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": obj_sys,
                    "object_identifier": obj_id,
                    "object_mention_text": obj_mention_text,
                    "valid_from": valid_from,
                    "valid_through": term_d,
                    "validity_basis": validity_basis,
                    "first_observed_on": valid_from,
                    "last_observed_on": last_obs,
                    "observation_count": 1,
                    "role_detail": role_detail,
                    "asserted_by": "sam:exclusions",
                    "method_version": SAM_EXCL_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": assertion_basis,
                    "audience": "publishable",
                    "source_sha256": pin.sha256,
                }
            else:
                existing["observation_count"] += 1
                if last_obs > existing["last_observed_on"]:
                    existing["last_observed_on"] = last_obs
                if existing["valid_through"] is not None:
                    if term_d is None:
                        existing["valid_through"] = None
                    elif term_d > existing["valid_through"]:
                        existing["valid_through"] = term_d

        rel_rows = sorted(
            rel_agg.values(),
            key=lambda r: (r["subject_system"], r["subject_identifier"], r["object_system"], r["object_identifier"], r["valid_from"]),
        )
        entity_obs_rows.sort(key=lambda r: r["obs_key"])
        id_claim_rows.sort(key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["source_system"], r["source_identifier"]))
        label_claim_rows.sort(key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["label_kind"], r["label"], r["tenure"]))
        queue_rows.sort(key=lambda r: (r["left_source_system"], r["left_source_identifier"], r["locator"]))

        out = ConnectorOutput(
            entity_obs=_table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=_table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=_table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=_table_from_rows(label_claim_rows, LABEL_CLAIM_SCHEMA),
            judgement_or_queue=_table_from_rows(queue_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=(pin,),
        )
        validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="sam_excl.entity_obs")
        validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="sam_excl.id_claim")
        validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="sam_excl.rel_claim")
        validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="sam_excl.label_claim")
        validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="sam_excl.judgement_or_queue")
        return out


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


__all__ = [
    "ALLOWED_SAM_EXCL_CLASSIFICATIONS",
    "CAGE_RE",
    "CURATED_EXCLUDING_AGENCY_SLUGS",
    "NPI_RE",
    "SAM_EXCLUSION_ID_RE",
    "SAM_EXCL_METHOD_VERSION",
    "SAM_EXCL_RULING_INVERTED_DATES",
    "SAM_UEI_RE",
    "SamExclConnector",
]
