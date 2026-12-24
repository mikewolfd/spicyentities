"""Declarative Wave 2C connector for OMB OIRA Executive Order 12866 Meetings.

Consumes pinned ``oira_meetings`` Parquet from ``data.spicygov.ai``
(``generations/oira-meetings/``).

Hard invariants:
1. Drops ``meeting_status`` in ``('Cancelled', 'Canceled', 'Postponed', 'No Show', 'No-Show')``
   and blank/placeholder ``requestor_organization`` values.
2. Privacy: ``requestor_name`` is NEVER read, minted, or emitted anywhere.
3. Exact agency crosswalk: maps ``agency_code`` strictly via curated OIRA
   agency-code / RIN-prefix crosswalk + ``source/federal-agencies`` (never fuzzy
   name guessing); unmapped agency codes route to ``review_queue``.
4. Zero name-only merges: emits org-level ``oira_meeting_with``
   (``org_mention`` ``oira-requestor-org:<sha16>`` -> ``federal_agencies``) as
   dated point events (``valid_from = valid_through = meeting_date``), carrying
   ``rin`` and ``meeting_id`` in ``evidence_locator``, and holds uncorroborated
   requestor strings in ``review_queue`` (never auto-merging on bare name).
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
from spicyentities.connectors._federal_agencies import (
    OIRA_EXTENDED_AGENCY_SLUGS,
    OIRA_RIN_PREFIX_DISAMBIG,
    clean_agency_text,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import NO_VALUE_NAMES, mention_identifier

OIRA_METHOD_VERSION = "oira-connector@1.0"
OIRA_RULING_UNMAPPED_AGENCY = "oira-unmapped-agency-held"
OIRA_RULING_UNCORROBORATED_REQUESTOR = "oira-requestor-uncorroborated-held"

DROPPED_MEETING_STATUSES: frozenset[str] = frozenset({
    "cancelled",
    "canceled",
    "postponed",
    "no show",
    "no-show",
})

_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")
# Include 'personal' caught on raw reginfo.gov XML (<REQUESTOR>Personal</REQUESTOR>, H1 ROW[3]).
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES) | frozenset({"personal"})

# Verified against spicyentities.agencies.load_agency_view() (RefSpec Agency Registry View 1.9).
CURATED_OIRA_AGENCY_SLUGS: Mapping[str, str] = {
    "AMS": "agricultural-marketing-service",
    "APHIS": "animal-and-plant-health-inspection-service",
    "ATF": "alcohol-tobacco-firearms-and-explosives-bureau",
    "BIS": "industry-and-security-bureau",
    "BLM": "land-management-bureau",
    "BOEM": "ocean-energy-management-bureau",
    "BSEE": "safety-and-environmental-enforcement-bureau",
    "CBP": "u-s-customs-and-border-protection",
    "CDC": "centers-for-disease-control-and-prevention",
    "CFPB": "consumer-financial-protection-bureau",
    "CMS": "centers-for-medicare-medicaid-services",
    "DEA": "drug-enforcement-administration",
    "DHS": "homeland-security-department",
    "DOC": "commerce-department",
    "DOD": "defense-department",
    "DOE": "energy-department",
    "DOI": "interior-department",
    "DOJ": "justice-department",
    "DOL": "labor-department",
    "DOS": "state-department",
    "DOT": "transportation-department",
    "EBSA": "employee-benefits-security-administration",
    "ED": "education-department",
    "EERE": "energy-efficiency-and-renewable-energy-office",
    "EPA": "environmental-protection-agency",
    "ETA": "employment-and-training-administration",
    "FAA": "federal-aviation-administration",
    "FAR": "general-services-administration",
    "FDA": "food-and-drug-administration",
    "FEMA": "federal-emergency-management-agency",
    "FHWA": "federal-highway-administration",
    "FINCEN": "financial-crimes-enforcement-network",
    "FMCSA": "federal-motor-carrier-safety-administration",
    "FNS": "food-and-nutrition-service",
    "FRA": "federal-railroad-administration",
    "FSA": "farm-service-agency",
    "FSIS": "food-safety-and-inspection-service",
    "FWS": "fish-and-wildlife-service",
    "GSA": "general-services-administration",
    "HHS": "health-and-human-services-department",
    "HRSA": "health-resources-and-services-administration",
    "HUD": "housing-and-urban-development-department",
    "ICE": "u-s-immigration-and-customs-enforcement",
    "IRS": "internal-revenue-service",
    "MSHA": "mine-safety-and-health-administration",
    "NHTSA": "national-highway-traffic-safety-administration",
    "NOAA": "national-oceanic-and-atmospheric-administration",
    "OAR": "environmental-protection-agency",
    "OCSPP": "environmental-protection-agency",
    "OLEM": "environmental-protection-agency",
    "OPM": "personnel-management-office",
    "OSHA": "occupational-safety-and-health-administration",
    "OW": "environmental-protection-agency",
    "PHMSA": "pipeline-and-hazardous-materials-safety-administration",
    "SBA": "small-business-administration",
    "SSA": "social-security-administration",
    "TREAS": "treasury-department",
    "TSA": "transportation-security-administration",
    "USCG": "coast-guard",
    "USCIS": "u-s-citizenship-and-immigration-services",
    "USDA": "agriculture-department",
    "VA": "veterans-affairs-department",
    "WHD": "wage-and-hour-division",
    **OIRA_EXTENDED_AGENCY_SLUGS,
}

# Disambiguate shared office acronyms (e.g., OCR, OS, ADMIN) strictly by authoritative 2-digit RIN agency prefix.
RIN_PREFIX_OCR_DISAMBIG: Mapping[str, str] = OIRA_RIN_PREFIX_DISAMBIG["OCR"]


def _clean_text(value: object) -> str:
    return clean_agency_text(value)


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


def _load_agency_map(con: duckdb.DuckDBPyConnection, base_tables: Mapping[str, Path]) -> dict[str, str]:
    mapping = dict(CURATED_OIRA_AGENCY_SLUGS)
    ag_path = base_tables.get("source/federal-agencies")
    if ag_path is None or not Path(ag_path).is_file():
        return mapping
    _register_parquet_literal(con, "base_agencies", Path(ag_path))
    fa_cols = {
        str(r[0]).lower(): str(r[0])
        for r in con.execute("DESCRIBE base_agencies").fetchall()
    }
    status_clause = (
        f"AND ({fa_cols['status']} IS NULL OR UPPER(TRIM(CAST({fa_cols['status']} AS VARCHAR))) <> 'INACTIVE')"
        if "status" in fa_cols
        else ""
    )
    rows = con.execute(
        f"""
        SELECT UPPER(TRIM(short_name)), TRIM(agency_id)
        FROM base_agencies
        WHERE NULLIF(TRIM(short_name), '') IS NOT NULL
          AND NULLIF(TRIM(agency_id), '') IS NOT NULL
          {status_clause}
        """
    ).fetchall()
    counts: dict[str, set[str]] = {}
    for code, slug in rows:
        counts.setdefault(str(code), set()).add(str(slug))
    for code, slugs in counts.items():
        if (
            len(slugs) == 1
            and code not in mapping
            and code not in OIRA_RIN_PREFIX_DISAMBIG
        ):
            mapping[code] = next(iter(slugs))
    return mapping


def _load_base_org_label_hints(
    con: duckdb.DuckDBPyConnection,
    base_tables: Mapping[str, Path],
) -> dict[str, tuple[str, str]]:
    """Optional 1:1 normalized label hint -> (anchor_system, anchor_id) strictly for review_queue hints (never auto-merge!)."""
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    if orgs_path is None or ids_path is None:
        return {}
    if not Path(orgs_path).is_file() or not Path(ids_path).is_file():
        return {}
    _register_parquet_literal(con, "base_orgs", Path(orgs_path))
    _register_parquet_literal(con, "base_org_ids", Path(ids_path))
    rows = con.execute(
        """
        WITH prim AS (
            SELECT org_id, source_system, source_identifier,
                   ROW_NUMBER() OVER (
                       PARTITION BY org_id
                       ORDER BY is_primary DESC, source_system ASC, source_identifier ASC
                   ) AS rn
            FROM base_org_ids
            WHERE entity_kind = 'organization'
              AND audience = 'publishable'
              AND org_id IS NOT NULL
              AND source_system <> 'ein'
        )
        SELECT o.org_id, o.canonical_name, p.source_system, p.source_identifier
        FROM base_orgs AS o
        JOIN prim AS p ON p.org_id = o.org_id AND p.rn = 1
        WHERE o.audience = 'publishable'
          AND o.status IN ('active', 'inactive')
        """
    ).fetchall()
    by_norm: dict[str, list[tuple[str, str, str]]] = {}
    for org_id, cname, sys_name, ident in rows:
        norm = normalize_name(_clean_text(cname))
        if norm:
            by_norm.setdefault(norm, []).append((str(org_id), str(sys_name), str(ident)))
    hints: dict[str, tuple[str, str]] = {}
    for norm, matches in by_norm.items():
        if len({m[0] for m in matches}) == 1:
            hints[norm] = (matches[0][1], matches[0][2])
    return hints


def resolve_oira_agency_slug(
    agency_code: str,
    rin: str,
    agency_map: Mapping[str, str],
) -> str | None:
    """Resolve an OIRA agency_code to a canonical federal_agencies slug without fuzzy guessing."""
    code = _clean_text(agency_code).upper()
    if not code:
        return None
    if code in OIRA_RIN_PREFIX_DISAMBIG:
        rin_clean = _clean_text(rin)
        if len(rin_clean) >= 2:
            return OIRA_RIN_PREFIX_DISAMBIG[code].get(rin_clean[:2])
        return None
    return agency_map.get(code)


@dataclass(frozen=True, slots=True)
class OiraConnector:
    """Declarative Wave 2C connector for OMB OIRA EO 12866 regulatory meetings."""

    name: str = "oira"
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
                "Reads OMB OIRA EO 12866 meeting log; requestor_name is never read or emitted; "
                "requestor_organization emits org_mention edges and holds uncorroborated strings "
                "in review_queue with zero bare name-only merges."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave2c-oira",
            review_doc_path="artifacts/spicyentities-wave2-visual-reviews-20261223/VISUAL-REVIEW.md",
            original_path="work/oira-visual-review-20261125/raw/EO_12866_Meeting_Data_First_Half_2024.xml",
            original_sha256="be901147dd22ab5dde70f9cc992032e196d1946b0b44f16d065ce27be04d4536",
            locator_or_page="EO_12866_Meeting_Data_First_Half_2024.xml#ROW[26,28,3,632];Second_Half_2024.xml#ROW[0,50]",
            viewed_image_path="artifacts/spicyentities-wave2-visual-reviews-20261223/images/06_oira_meetings.png",
            sample_limits=(
                "Visually inspected First/Second Half 2024 OIRA XML & AGY_AGENCY_LIST.xml (1,197 rows): "
                "excluded 'Personal' placeholder requestor, kept REQUESTOR_NAME PII unread, verified H1 MEETING_ID & TYPE_CD."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#omb-oira-meetings"
    identifier_systems: tuple[str, ...] = ("federal_agencies",)
    relationship_types: tuple[str, ...] = ("oira_meeting_with",)
    asserters: tuple[str, ...] = ("omb:oira-meetings",)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract dated OIRA meeting edges and review-queue holds for uncorroborated requestors."""
        if "oira_meetings" not in ctx.input_pins:
            raise ValueError("OiraConnector requires pinned input 'oira_meetings' in ctx.input_pins")

        pin = ctx.input_pins["oira_meetings"]
        verify_input_pin(pin)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "oira_raw", Path(pin.path))
            agency_map = _load_agency_map(con, ctx.base_tables)
            org_hints = _load_base_org_label_hints(con, ctx.base_tables)
            # Strictly NEVER select requestor_name!
            rows = con.execute(
                """
                SELECT meeting_id, rin, agency_code, agency_name, title,
                       rule_stage, meeting_date, meeting_status,
                       requestor_organization, url
                FROM oira_raw
                ORDER BY meeting_date ASC, meeting_id ASC
                """
            ).fetchall()
        finally:
            con.close()

        rel_agg: dict[tuple[str, str, date], dict[str, Any]] = {}
        queue_rows: list[dict[str, Any]] = []
        queued_requestor_mentions: set[str] = set()
        queued_unmapped_agencies: set[tuple[str, str]] = set()

        for (
            meeting_id,
            rin,
            agency_code,
            agency_name,
            title,
            rule_stage,
            meeting_date_raw,
            meeting_status,
            req_org_raw,
            url,
        ) in rows:
            status_norm = _clean_text(meeting_status).lower()
            if status_norm in DROPPED_MEETING_STATUSES:
                continue

            req_clean = _clean_text(req_org_raw)
            req_norm = normalize_name(req_clean)
            if not req_clean or not req_norm or req_norm in _NO_VALUE_SET:
                continue

            m_date = _parse_date(meeting_date_raw)
            if m_date is None:
                continue

            m_id = _clean_text(meeting_id)
            rin_clean = _clean_text(rin)
            ag_code_clean = _clean_text(agency_code)
            stage_clean = _clean_text(rule_stage)
            mention_id = mention_identifier("oira-requestor-org", req_norm)

            loc_payload: dict[str, Any] = {
                "meeting_id": m_id,
                "rin": rin_clean,
                "agency_code": ag_code_clean,
            }
            if stage_clean:
                loc_payload["rule_stage"] = stage_clean
            if _clean_text(url):
                loc_payload["url"] = _clean_text(url)
            ev_locator = (
                f"spicy-regs:oira_meetings@sha256:{pin.sha256}"
                f"#{_compact_json(loc_payload)}"
            )

            agency_slug = resolve_oira_agency_slug(ag_code_clean, rin_clean, agency_map)
            if agency_slug is None:
                unmapped_key = (ag_code_clean.upper(), mention_id)
                if unmapped_key not in queued_unmapped_agencies:
                    queued_unmapped_agencies.add(unmapped_key)
                    queue_rows.append({
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "org_mention",
                        "left_source_identifier": mention_id,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "held",
                        "evidence_grade": None,
                        "method_version": OIRA_METHOD_VERSION,
                        "actor": "connector:oira",
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"Unmapped OIRA agency_code={ag_code_clean!r} ({_clean_text(agency_name)}) "
                            f"for RIN={rin_clean!r}"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "oira-unmapped-agency-code",
                        "reason": "agency_code outside curated federal_agencies crosswalk",
                        "locator": ev_locator,
                        "disposition": "held",
                        "ruling": OIRA_RULING_UNMAPPED_AGENCY,
                        "source_sha256": pin.sha256,
                    })
                continue

            role_parts = [p for p in (stage_clean, rin_clean) if p]
            role_detail = ":".join(role_parts) if role_parts else None

            rkey = (mention_id, agency_slug, m_date)
            existing = rel_agg.get(rkey)
            if existing is None:
                rel_agg[rkey] = {
                    "relationship_type": "oira_meeting_with",
                    "subject_kind": "organization",
                    "subject_system": "org_mention",
                    "subject_identifier": mention_id,
                    "subject_mention_text": req_clean,
                    "object_kind": "organization",
                    "object_system": "federal_agencies",
                    "object_identifier": agency_slug,
                    "object_mention_text": None,
                    "valid_from": m_date,
                    "valid_through": m_date,
                    "validity_basis": "stated",
                    "first_observed_on": m_date,
                    "last_observed_on": m_date,
                    "observation_count": 1,
                    "role_detail": role_detail,
                    "asserted_by": "omb:oira-meetings",
                    "method_version": OIRA_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": "publisher_stated_name_endpoint",
                    "audience": "publishable",
                    "source_sha256": pin.sha256,
                }
            else:
                existing["observation_count"] += 1

            # Hold uncorroborated requestor_organization in review_queue (zero name-only merges!)
            if mention_id not in queued_requestor_mentions:
                queued_requestor_mentions.add(mention_id)
                hint = org_hints.get(req_norm)
                queue_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "org_mention",
                    "left_source_identifier": mention_id,
                    "right_source_system": hint[0] if hint else None,
                    "right_source_identifier": hint[1] if hint else None,
                    "verdict_or_proposed": "held",
                    "evidence_grade": None,
                    "method_version": OIRA_METHOD_VERSION,
                    "actor": "connector:oira",
                    "created_at": now_utc,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"Uncorroborated OIRA requestor_organization={req_clean!r} "
                        "(kept as org_mention; no name-only merge)"
                    ),
                    "audience": "internal_evidence_only",
                    "category": "oira-requestor-uncorroborated",
                    "reason": "free-text requestor_organization lacks external identifier corroboration",
                    "locator": ev_locator,
                    "disposition": "held",
                    "ruling": OIRA_RULING_UNCORROBORATED_REQUESTOR,
                    "source_sha256": pin.sha256,
                })

        rel_rows = sorted(
            rel_agg.values(),
            key=lambda r: (r["subject_identifier"], r["object_identifier"], r["valid_from"]),
        )
        queue_rows.sort(key=lambda r: (r["category"] or "", r["left_source_identifier"], r["locator"]))

        out = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=_table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=_table_from_rows(queue_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=(pin,),
        )
        validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="oira.entity_obs")
        validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="oira.id_claim")
        validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="oira.rel_claim")
        validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="oira.label_claim")
        validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="oira.judgement_or_queue")
        return out


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


__all__ = [
    "CURATED_OIRA_AGENCY_SLUGS",
    "DROPPED_MEETING_STATUSES",
    "OIRA_METHOD_VERSION",
    "OIRA_RULING_UNCORROBORATED_REQUESTOR",
    "OIRA_RULING_UNMAPPED_AGENCY",
    "OiraConnector",
    "resolve_oira_agency_slug",
]
