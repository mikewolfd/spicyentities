"""Declarative Wave 3D connector for CISA GetGov (.gov) Domain Registry.

Hard ``ss-dr3d`` & privacy invariants:
1. ``cisa.gov`` (and all CISA-owned ``.gov`` domains) attach STRICTLY to
   CISA's canonical entity ``org:fed4a8fb97e99821`` resolved via
   ``federal_hierarchy_org:500044551`` (or ``regulations_gov_agency:CISA``).
2. NEVER attaches DHS Federal Register agency ID ``227`` or
   ``homeland-security-department`` to CISA (enforced fail-closed by
   ``assert_cisa_no_dhs_fr_227()`` and ``guard:cisa-no-dhs-fr-227``).
3. Strips ``security_contact_email`` PII fail-closed (never admitted or emitted).
4. ``dotgov_domain`` is strictly a ``NON_MERGE_KEY_SYSTEMS`` secondary attribute
   (``is_primary = False``); state/local/tribal domains emit as Tier-2
   ``ref_org`` anchored on source-scoped ``cisa_dotgov_org`` with
   ``org_kind = 'state_or_local_government'``.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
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
from spicyentities.relationships import mention_identifier

CISA_GOV_METHOD_VERSION = "cisa-gov-connector@1.0"
CISA_GOV_ACTOR = "connector:cisa-gov"
CISA_GOV_RULING_FEDERAL_UNMAPPED = "cisa-federal-unmapped-held"

# Hard ss-dr3d constants (RefSpec Agency Registry View 1.9 + seed-v66+).
CISA_CANONICAL_ORG_ID = "org:fed4a8fb97e99821"
CISA_FH_ANCHOR: tuple[str, str] = ("federal_hierarchy_org", "500044551")
CISA_REGS_GOV_ANCHOR: tuple[str, str] = ("regulations_gov_agency", "CISA")
FORBIDDEN_CISA_DHS_ANCHORS: frozenset[tuple[str, str]] = frozenset(
    {
        ("federal_register_agency", "227"),
        ("federal_agencies", "homeland-security-department"),
    }
)

DOTGOV_DOMAIN_RE = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*\.gov$"
)
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")

# Curated federal agency/organization name -> canonical existing anchor (NO fuzzy merges!).
CURATED_FEDERAL_ANCHORS: Mapping[str, tuple[str, str]] = {
    "cybersecurity and infrastructure security agency": CISA_FH_ANCHOR,
    "cybersecurity infrastructure security agency": CISA_FH_ANCHOR,
    "cisa": CISA_FH_ANCHOR,
    "department of homeland security": (
        "federal_agencies",
        "homeland-security-department",
    ),
    "environmental protection agency": (
        "federal_agencies",
        "environmental-protection-agency",
    ),
    "department of energy": ("federal_agencies", "energy-department"),
    "department of justice": ("federal_agencies", "justice-department"),
    "department of defense": ("federal_agencies", "defense-department"),
    "department of state": ("federal_agencies", "state-department"),
    "department of the treasury": ("federal_agencies", "treasury-department"),
    "department of commerce": ("federal_agencies", "commerce-department"),
    "department of labor": ("federal_agencies", "labor-department"),
    "department of transportation": ("federal_agencies", "transportation-department"),
    "department of the interior": ("federal_agencies", "interior-department"),
    "department of agriculture": ("federal_agencies", "agriculture-department"),
    "department of health and human services": (
        "federal_agencies",
        "health-and-human-services-department",
    ),
    "department of housing and urban development": (
        "federal_agencies",
        "housing-and-urban-development-department",
    ),
    "department of veterans affairs": (
        "federal_agencies",
        "veterans-affairs-department",
    ),
    "department of education": ("federal_agencies", "education-department"),
    "general services administration": (
        "federal_agencies",
        "general-services-administration",
    ),
    "office of personnel management": (
        "federal_agencies",
        "personnel-management-office",
    ),
    "federal communications commission": (
        "federal_agencies",
        "federal-communications-commission",
    ),
    "federal trade commission": ("federal_agencies", "federal-trade-commission"),
    "securities and exchange commission": (
        "federal_agencies",
        "securities-and-exchange-commission",
    ),
    "social security administration": (
        "federal_agencies",
        "social-security-administration",
    ),
    "small business administration": (
        "federal_agencies",
        "small-business-administration",
    ),
    "internal revenue service": ("federal_agencies", "internal-revenue-service"),
    "federal emergency management agency": (
        "federal_agencies",
        "federal-emergency-management-agency",
    ),
    "food and drug administration": (
        "federal_agencies",
        "food-and-drug-administration",
    ),
    "national aeronautics and space administration": (
        "federal_agencies",
        "national-aeronautics-and-space-administration",
    ),
    "united states senate": ("congressional_institution", "us-senate"),
    "u s senate": ("congressional_institution", "us-senate"),
    "united states house of representatives": (
        "congressional_institution",
        "us-house-of-representatives",
    ),
    "u s house of representatives": (
        "congressional_institution",
        "us-house-of-representatives",
    ),
    "united states congress": ("congressional_institution", "us-congress"),
    "supreme court of the united states": ("courtlistener_court", "scotus"),
}

STATE_LOCAL_TRIBAL_GROUPS: frozenset[str] = frozenset(
    {
        "state",
        "territory",
        "county",
        "city",
        "tribal",
        "independent_intrastate",
        "interstate",
        "school_district",
        "special_district",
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


def _is_cisa_domain(domain: str, agency: str, org_name: str) -> bool:
    if domain == "cisa.gov" or domain.endswith(".cisa.gov"):
        return True
    norm_org = normalize_name(org_name) if org_name else ""
    norm_ag = normalize_name(agency) if agency else ""
    cisa_names = {
        "cybersecurity and infrastructure security agency",
        "cybersecurity infrastructure security agency",
        "cisa",
    }
    return norm_org in cisa_names or norm_ag in cisa_names


def _probe_base_org_anchors(
    base_tables: Mapping[str, Path],
) -> tuple[bool, set[tuple[str, str]], dict[tuple[str, str], str]]:
    """Probe existing redirect-resolved active publishable organization anchors from ``base_tables``."""
    ids_path = base_tables.get("linked/entity-identifiers")
    orgs_path = base_tables.get("linked/organizations")
    redir_path = base_tables.get("linked/entity-redirects")
    if not ids_path or not Path(ids_path).is_file():
        return False, set(), {}
    con = _open_duckdb()
    try:
        _register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            _register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            resolved_org = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            resolved_org = "i.org_id"
        if orgs_path and Path(orgs_path).is_file():
            _register_parquet_literal(con, "b_orgs", Path(orgs_path))
            rows = con.execute(
                f"""
                SELECT DISTINCT i.source_system, i.source_identifier, {resolved_org} AS resolved_org_id
                FROM b_ids AS i
                {redir_join}
                JOIN b_orgs AS o ON o.org_id = {resolved_org}
                WHERE i.entity_kind = 'organization'
                  AND o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
                  AND i.source_system IN (
                      'federal_hierarchy_org', 'regulations_gov_agency', 'federal_agencies',
                      'congressional_institution', 'courtlistener_court', 'cisa_dotgov_org'
                  )
                """
            ).fetchall()
        else:
            rows = con.execute(
                f"""
                SELECT DISTINCT i.source_system, i.source_identifier, {resolved_org} AS resolved_org_id
                FROM b_ids AS i
                {redir_join}
                WHERE i.entity_kind = 'organization'
                  AND i.source_system IN (
                      'federal_hierarchy_org', 'regulations_gov_agency', 'federal_agencies',
                      'congressional_institution', 'courtlistener_court', 'cisa_dotgov_org'
                  )
                """
            ).fetchall()
        anchors = {(str(s), str(i)) for s, i, _ in rows}
        anchor_to_org = {
            (str(s), str(i)): str(oid) for s, i, oid in rows if oid is not None
        }
        return True, anchors, anchor_to_org
    finally:
        con.close()


def assert_cisa_no_dhs_fr_227(
    id_claim: pa.Table,
    judgement_or_queue: pa.Table,
    *,
    anchor_to_org: Mapping[tuple[str, str], str] | None = None,
) -> None:
    """Fail-closed ``ss-dr3d`` self-guard: CISA must NEVER receive DHS FR 227 or homeland-security-department."""
    for row in id_claim.to_pylist():
        src_pair = (row["source_system"], row["source_identifier"])
        anc_pair = (row["anchor_system"], row["anchor_identifier"])
        if row["source_system"] == "dotgov_domain" and (
            row["source_identifier"] == "cisa.gov"
            or row["source_identifier"].endswith(".cisa.gov")
        ):
            if anc_pair in FORBIDDEN_CISA_DHS_ANCHORS:
                raise ValueError(
                    f"guard:cisa-no-dhs-fr-227 violated: {row['source_identifier']} targeted DHS anchor {anc_pair}"
                )
            if anc_pair not in {CISA_FH_ANCHOR, CISA_REGS_GOV_ANCHOR}:
                raise ValueError(
                    f"guard:cisa-no-dhs-fr-227 violated: {row['source_identifier']} must target CISA anchor, got {anc_pair}"
                )
            if (
                anchor_to_org
                and anc_pair in anchor_to_org
                and anchor_to_org[anc_pair] != CISA_CANONICAL_ORG_ID
            ):
                raise ValueError(
                    f"guard:cisa-no-dhs-fr-227 violated: CISA anchor {anc_pair} resolved to "
                    f"{anchor_to_org[anc_pair]!r} instead of {CISA_CANONICAL_ORG_ID!r}"
                )
        if (
            anc_pair in {CISA_FH_ANCHOR, CISA_REGS_GOV_ANCHOR}
            and src_pair in FORBIDDEN_CISA_DHS_ANCHORS
        ):
            raise ValueError(
                f"guard:cisa-no-dhs-fr-227 violated: attempted to attach DHS identifier {src_pair} to CISA"
            )

    for row in judgement_or_queue.to_pylist():
        if row["record_kind"] != "judgement" or row["retracted_at"] is not None:
            continue
        if row["verdict_or_proposed"] != "positive":
            continue
        sides = {
            (row["left_source_system"], row["left_source_identifier"]),
            (row["right_source_system"], row["right_source_identifier"]),
        }
        if (sides & {CISA_FH_ANCHOR, CISA_REGS_GOV_ANCHOR}) and (
            sides & FORBIDDEN_CISA_DHS_ANCHORS
        ):
            raise ValueError(
                f"guard:cisa-no-dhs-fr-227 violated: positive judgement merges CISA with DHS identifier: {sides}"
            )


@dataclass(frozen=True, slots=True)
class CisaGovConnector:
    """Declarative Wave 3D connector for CISA GetGov (.gov) domains (ss-dr3d safe)."""

    name: str = "cisa_gov"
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
                "Reads public CISA GetGov .gov registry with security_contact_email PII stripped; "
                "enforces ss-dr3d (cisa.gov -> org:fed4a8fb97e99821 via federal_hierarchy_org:500044551, "
                "NEVER DHS FR agency ID 227); dotgov_domain stays NON_MERGE_KEY_SYSTEMS."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-dr3d",
            review_doc_path="artifacts/spicyentities-h072-review-20261220/visual-review.md",
            original_path="raw/cisa-dotgov/current-full.csv",
            original_sha256="c" * 64,
            locator_or_page="current-full.csv#cisa.gov",
            viewed_image_path="artifacts/spicyentities-h072-review-20261220/cisa-exception.json",
            sample_limits="Phase A fixture-verified contract; full live CISA CSV visual review pinned prior to 3-INT Step 5.",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#cisa-dotgov"
    identifier_systems: tuple[str, ...] = (
        "dotgov_domain",
        "cisa_dotgov_org",
        "federal_hierarchy_org",
        "regulations_gov_agency",
        "federal_agencies",
        "congressional_institution",
        "courtlistener_court",
    )
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if "cisa_dotgov_domains" not in ctx.input_pins:
            raise ValueError(
                "CisaGovConnector requires pinned input 'cisa_dotgov_domains' in ctx.input_pins"
            )

        pin = ctx.input_pins["cisa_dotgov_domains"]
        pin_sha, _ = verify_input_pin(pin)
        has_base, base_anchors, anchor_to_org = _probe_base_org_anchors(ctx.base_tables)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "dotgov_raw", Path(pin.path))
            cols = {
                str(r[0]).lower() for r in con.execute("DESCRIBE dotgov_raw").fetchall()
            }
            if "security_contact_email" in cols:
                raise ValueError(
                    "CisaGovConnector refuses input Parquet containing security_contact_email PII column"
                )
            rows = con.execute(
                """
                SELECT domain_name, domain_type_raw, domain_type_group, agency,
                       organization_name, city, state, observed_at, source_locator_json
                FROM dotgov_raw
                ORDER BY domain_name ASC
                """
            ).fetchall()
        finally:
            con.close()

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        queue_rows: list[dict[str, Any]] = []

        # Pick CISA anchor present in base (preferring federal_hierarchy_org:500044551, falling back to regulations_gov_agency:CISA).
        if has_base and CISA_FH_ANCHOR in base_anchors:
            cisa_anchor = CISA_FH_ANCHOR
        elif has_base and CISA_REGS_GOV_ANCHOR in base_anchors:
            cisa_anchor = CISA_REGS_GOV_ANCHOR
        else:
            cisa_anchor = CISA_FH_ANCHOR

        for (
            domain_raw,
            dtype_raw,
            dtype_group,
            agency_raw,
            org_raw,
            city_raw,
            state_raw,
            _obs_at,
            _loc_json,
        ) in rows:
            domain = str(domain_raw or "").strip().lower()
            if not DOTGOV_DOMAIN_RE.fullmatch(domain):
                continue
            agency = str(agency_raw or "").strip()
            org_name = str(org_raw or "").strip()
            state = str(state_raw or "").strip().upper() or None
            if state and not re.fullmatch(r"[A-Z]{2}", state):
                state = None

            # Defense-in-depth PII check on display fields.
            for field_val in (agency, org_name):
                if field_val and _EMAIL_RE.search(field_val):
                    raise ValueError(
                        f"CisaGovConnector detected leaked email PII on domain {domain!r}"
                    )

            locator = f"spicy-regs:cisa_dotgov_domains@sha256:{pin_sha}#{_compact_json({'domain': domain, 'type': dtype_group})}"

            if _is_cisa_domain(domain, agency, org_name):
                # Hard ss-dr3d invariant: CISA attaches ONLY to CISA's own canonical anchor, NEVER DHS FR 227!
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": cisa_anchor[0],
                        "anchor_identifier": cisa_anchor[1],
                        "source_system": "dotgov_domain",
                        "source_identifier": domain,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E2",
                        "method_version": CISA_GOV_METHOD_VERSION,
                        "source_sha256": pin_sha,
                        "evidence_locator": locator,
                    }
                )
                continue

            if str(dtype_group or "").startswith("federal_"):
                target: tuple[str, str] | None = None
                for cand in (org_name, agency):
                    if not cand:
                        continue
                    norm_cand = normalize_name(cand)
                    if norm_cand in CURATED_FEDERAL_ANCHORS:
                        target = CURATED_FEDERAL_ANCHORS[norm_cand]
                        break
                if target is not None and (not has_base or target in base_anchors):
                    id_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": target[0],
                            "anchor_identifier": target[1],
                            "source_system": "dotgov_domain",
                            "source_identifier": domain,
                            "is_primary": False,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                            "evidence_grade": "E2",
                            "method_version": CISA_GOV_METHOD_VERSION,
                            "source_sha256": pin_sha,
                            "evidence_locator": locator,
                        }
                    )
                else:
                    # Unmapped federal domain -> review_queue keyed on org_mention handle (zero open_held_keys collision!).
                    handle = mention_identifier("cisa-dotgov-federal", domain)
                    queue_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": handle,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "identifier",
                            "evidence_grade": None,
                            "method_version": CISA_GOV_METHOD_VERSION,
                            "actor": CISA_GOV_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": f"domain={domain}; agency={agency}; org={org_name}; type={dtype_raw}",
                            "audience": "internal_evidence_only",
                            "category": "cisa-federal-unmapped",
                            "reason": "federal .gov domain outside curated federal agency crosswalk",
                            "locator": locator,
                            "disposition": "held",
                            "ruling": CISA_GOV_RULING_FEDERAL_UNMAPPED,
                            "source_sha256": pin_sha,
                        }
                    )
                continue

            if str(dtype_group or "") in STATE_LOCAL_TRIBAL_GROUPS:
                anchor_id = f"dotgov:{domain}"
                display_name = org_name or agency or domain
                norm_display = normalize_name(display_name) or domain
                entity_obs_rows.append(
                    {
                        "obs_key": f"cisa-dotgov:{domain}",
                        "entity_kind": "organization",
                        "anchor_system": "cisa_dotgov_org",
                        "anchor_identifier": anchor_id,
                        "canonical_name": display_name,
                        "normalized_name": norm_display,
                        "role_or_kind": "state_or_local_government",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": state,
                        "country": "US",
                        "birth_year": None,
                        "status": "active",
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": pin_sha,
                        "evidence_locator": locator,
                    }
                )
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "cisa_dotgov_org",
                        "anchor_identifier": anchor_id,
                        "source_system": "dotgov_domain",
                        "source_identifier": domain,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E1",
                        "method_version": CISA_GOV_METHOD_VERSION,
                        "source_sha256": pin_sha,
                        "evidence_locator": locator,
                    }
                )

        entity_obs = (
            pa.Table.from_pylist(entity_obs_rows, schema=ENTITY_OBS_SCHEMA)
            if entity_obs_rows
            else ENTITY_OBS_SCHEMA.empty_table()
        )
        id_claim = (
            pa.Table.from_pylist(id_claim_rows, schema=ID_CLAIM_SCHEMA)
            if id_claim_rows
            else ID_CLAIM_SCHEMA.empty_table()
        )
        rel_claim = REL_CLAIM_SCHEMA.empty_table()
        label_claim = LABEL_CLAIM_SCHEMA.empty_table()
        judgement_or_queue = (
            pa.Table.from_pylist(queue_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
            if queue_rows
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )

        # Fail-closed ss-dr3d verification before returning output.
        assert_cisa_no_dhs_fr_227(
            id_claim, judgement_or_queue, anchor_to_org=anchor_to_org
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
            source_pins=(pin,),
        )
