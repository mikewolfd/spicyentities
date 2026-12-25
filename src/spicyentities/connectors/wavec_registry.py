"""Zero-conflict Wave C Dark-R2 DDK connector registration & schema-hook manifest.

Exposes all 8 new Wave C ``ConnectorSpec`` modules, every new canonical predicate,
CSR ``RELATIONSHIP_FAMILIES`` mapping, asserter-to-table registry, RefSpec scheme
definitions, local identifier grammars, review-queue rulings, and non-identity hold
categories in a single importable module so integrating into ``build.py``,
``guards.py``, ``entity_graph.py``, ``connector_engine.py``, and ``publish_public.py``
requires only a concise merge hook with zero conflicts.
"""

from __future__ import annotations

from collections.abc import Mapping

from spicyentities.connector_spec import (
    CONNECTOR_NAME_RE,
    EXPORT_TIERS,
    MINT_TIERS,
    VISUAL_REVIEW_DISPOSITIONS,
    ConnectorSpec,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    is_hex64,
    is_safe_relative_path,
)
from spicyentities.connectors.civic_oversight_and_vendors import (
    ASSERTER_ELECTION_VENDORS,
    ASSERTER_FCC_ECFS,
    ASSERTER_GAO_PROTESTS,
    ASSERTER_HOUSE_VENDORS,
    ASSERTER_IRS527_VENDORS,
    ASSERTER_SENATE_VENDORS,
    CivicOversightAndVendorsConnector,
)
from spicyentities.connectors.cms_open_payments import (
    CMS_OPEN_PAYMENTS_ASSERTER_HOSP,
    CMS_OPEN_PAYMENTS_ASSERTER_HOSP_PAYMENTS,
    CMS_OPEN_PAYMENTS_ASSERTER_PARTB,
    CmsOpenPaymentsConnector,
)
from spicyentities.connectors.courtlistener_institutional import (
    COURTLISTENER_ASSERTER_DOCKETS,
    COURTLISTENER_ASSERTER_EDUCATIONS,
    COURTLISTENER_ASSERTER_PANELS,
    CourtListenerInstitutionalConnector,
)
from spicyentities.connectors.fec_institutional import (
    FEC_ASSERTER_COMM_COST,
    FEC_ASSERTER_DISB,
    FEC_ASSERTER_EC,
    FEC_ASSERTER_IE,
    FEC_ASSERTER_LEGAL,
    FEC_ASSERTER_LOBBYIST_PAC,
    FecInstitutionalConnector,
)
from spicyentities.connectors.irs990_grants import (
    IRS990_GRANTS_ASSERTER_PF,
    IRS990_GRANTS_ASSERTER_SCH_I,
    Irs990GrantsConnector,
)
from spicyentities.connectors.lobbying_targets import (
    LOBBYING_CONVICTION_ASSERTER,
    LOBBYING_TARGETS_ASSERTER,
    LobbyingTargetsConnector,
)
from spicyentities.connectors.rulemaking_comments import (
    RULEMAKING_COMMENTS_ASSERTER,
    RulemakingCommentsConnector,
)
from spicyentities.connectors.state_lobbying_and_travel import (
    ASSERTER_SENATE_TRAVEL,
    ASSERTER_STATE_LOBBYING,
    StateLobbyingAndTravelConnector,
)
from spicyentities.guards import (
    PUBLIC_FEDERAL_RECORDS,
    RELATIONSHIP_ASSERTERS,
    RELATIONSHIP_TYPES,
    SYSTEM_DEFINITIONS,
)

# ---------------------------------------------------------------------------
# 1. Deterministic Wave C Connector Registry (8 connectors)
# ---------------------------------------------------------------------------

WAVEC_CONNECTOR_CLASSES: tuple[type[ConnectorSpec], ...] = (
    Irs990GrantsConnector,
    LobbyingTargetsConnector,
    RulemakingCommentsConnector,
    CmsOpenPaymentsConnector,
    FecInstitutionalConnector,
    CourtListenerInstitutionalConnector,
    CivicOversightAndVendorsConnector,
    StateLobbyingAndTravelConnector,
)


def get_wavec_connectors() -> tuple[ConnectorSpec, ...]:
    """Return all 8 Wave C ``ConnectorSpec`` instances in deterministic execution order."""
    return tuple(cls() for cls in WAVEC_CONNECTOR_CLASSES)


WAVEC_CONNECTORS: tuple[ConnectorSpec, ...] = get_wavec_connectors()

# ---------------------------------------------------------------------------
# 2. New Identifier Systems, RefSpec Schemes & Local Grammars (P0-2/P1-5/P2-1)
# ---------------------------------------------------------------------------

WAVEC_SYSTEM_DEFINITIONS: Mapping[str, str | None] = {
    "irs990_grant_org": None,
    "irs527_org": None,
    "cms_open_payments_entity": "cms-open-payments-entity-id",
    "cms_open_payments_hospital": None,
    "courtlistener_school": "courtlistener-school-id",
    "scorecard_publisher": "scorecard-publisher-id",
    "election_vendor_org": None,
    "election_jurisdiction": "election-jurisdiction-fips",
    "state_lobbying_firm": "state-lobbying-firm-id",
    "state_lobbying_client": "state-lobbying-client-id",
    "state_lobbyist": "state-lobbyist-id",
    "state_legislature": None,
}

# P1-5: Non-global publisher/state-scoped org schemes carry `multiplicity: "multiple"` so cross-state
# or multi-registration entities never trip guard:merge-gives-two-once-per-entity-values.
WAVEC_NEW_REFSPEC_SCHEMES: Mapping[str, Mapping[str, object]] = {
    "cms-open-payments-entity-id": {
        "system": "cms_open_payments_entity",
        "entity_kind": "organization",
        "pattern": r"^cms-amgpo:[A-Za-z0-9_-]{1,32}$",
        "multiplicity": "multiple",
        "non_merge_key": False,
        "concept_urn": "urn:ddk:healthcare:concept:cms-open-payments-entity-id",
    },
    "courtlistener-school-id": {
        "system": "courtlistener_school",
        "entity_kind": "organization",
        "pattern": r"^cl-school:[1-9][0-9]{0,11}$",
        "multiplicity": "multiple",
        "non_merge_key": False,
        "concept_urn": "urn:ddk:judiciary:concept:courtlistener-school-id",
    },
    "scorecard-publisher-id": {
        "system": "scorecard_publisher",
        "entity_kind": "organization",
        "pattern": r"^scorecard-pub:[a-z0-9][a-z0-9_-]{0,62}$",
        "multiplicity": "multiple",
        "non_merge_key": False,
        "concept_urn": "urn:ddk:civic:concept:scorecard-publisher-id",
    },
    "election-jurisdiction-fips": {
        "system": "election_jurisdiction",
        "entity_kind": "organization",
        "pattern": r"^elec-gov:[A-Z]{2}:[0-9]{2,10}$",
        "multiplicity": "once_per_entity",
        "non_merge_key": False,
        "concept_urn": "urn:ddk:elections:concept:election-jurisdiction-fips",
    },
    "state-lobbying-firm-id": {
        "system": "state_lobbying_firm",
        "entity_kind": "organization",
        "pattern": r"^slob-firm:[a-z]{2}:[a-z0-9_.-]{1,48}$",
        "multiplicity": "multiple",
        "non_merge_key": False,
        "concept_urn": "urn:ddk:lobbying:concept:state-lobbying-firm-id",
    },
    "state-lobbying-client-id": {
        "system": "state_lobbying_client",
        "entity_kind": "organization",
        "pattern": r"^slob-client:[a-z]{2}:[a-z0-9_.-]{1,48}$",
        "multiplicity": "multiple",
        "non_merge_key": False,
        "concept_urn": "urn:ddk:lobbying:concept:state-lobbying-client-id",
    },
    "state-lobbyist-id": {
        "system": "state_lobbyist",
        "entity_kind": "person",
        "pattern": r"^slob-person:[a-z]{2}:[a-z0-9_.-]{1,48}$",
        "multiplicity": "multiple",
        "non_merge_key": False,
        "concept_urn": "urn:ddk:lobbying:concept:state-lobbyist-id",
    },
}

# P0-2: Hash-keyed Tier-2 local grammars (NEVER keyed on bare EIN or bare CMS CCN!).
WAVEC_LOCAL_GRAMMARS: Mapping[str, str] = {
    "irs990_grant_org": r"^irs990-org:[0-9a-f]{16}$",
    "irs527_org": r"^irs527-org:[0-9a-f]{16}$",
    "cms_open_payments_hospital": r"^cms-hosp-op:[0-9a-f]{16}$",
    "election_vendor_org": r"^elec-vendor:[a-z0-9][a-z0-9_-]{0,62}$",
    "state_legislature": r"^state-leg:us-[a-z]{2}$",
}

WAVEC_PERSON_SYSTEMS: tuple[str, ...] = ("state_lobbyist",)
WAVEC_NON_MERGE_KEY_ASSERTIONS: tuple[str, ...] = ("ein", "cms_ccn")

# ---------------------------------------------------------------------------
# 3. New Canonical Relationship Predicates, Families & Asserters
# ---------------------------------------------------------------------------

_CORP_SPINE = (
    "sam",
    "sec",
    "ipeds_unitid",
    "ror",
    "fec_committee",
    "lda_client",
    "lda_registrant",
    "federal_agencies",
    "org_mention",
)

WAVEC_RELATIONSHIP_TYPES: Mapping[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    # 1. IRS 990 Grants (org-to-org ONLY)
    "granted_to": (
        ("irs990_grant_org", "sam", "sec", "ipeds_unitid", "ror"),
        ("irs990_grant_org", "sam", "sec", "ipeds_unitid", "ror"),
    ),
    # 2. Federal LDA Lobbying Targets & Convictions
    "lobbied_agency": (
        ("lda_client", "lda_registrant"),
        ("federal_agencies", "congressional_institution"),
    ),
    "lobbyist_conviction_recorded": (
        ("lda_lobbyist",),
        ("congressional_institution",),
    ),
    # 3. Rulemaking Comments (STRICT ORG-ONLY)
    "commented_on_agency": (
        _CORP_SPINE,
        ("federal_agencies",),
    ),
    "represented_commenter": (
        _CORP_SPINE,
        _CORP_SPINE,
    ),
    # 4. CMS Open Payments (Teaching Hospitals & Manufacturers ONLY) + Part B
    "pharma_payment_to_hospital": (
        ("cms_open_payments_entity", "sam", "sec", "org_mention"),
        ("cms_open_payments_hospital", "cms_pac_id"),
    ),
    "manufactures_covered_drug": (
        ("cms_open_payments_entity", "sam", "sec", "org_mention"),
        ("federal_agencies",),
    ),
    # 5. Institutional FEC (52 U.S.C. 30111(a)(4) Walled)
    "supports_candidate": (
        ("fec_committee", "sam", "sec", "org_mention"),
        ("fec_candidate",),
    ),
    "opposes_candidate": (
        ("fec_committee", "sam", "sec", "org_mention"),
        ("fec_candidate",),
    ),
    "electioneering_about_candidate": (
        ("fec_committee", "sam", "sec", "org_mention"),
        ("fec_candidate",),
    ),
    "fec_enforcement_respondent": (
        ("fec_committee", "fec_candidate", "sam", "sec", "org_mention"),
        ("federal_agencies",),
    ),
    "lobbyist_connected_pac": (
        ("fec_committee",),
        ("federal_agencies",),
    ),
    "paid_vendor": (
        ("fec_committee", "congressional_institution", "irs527_org", "sam", "sec"),
        ("sam", "sec", "ipeds_unitid", "ror", "org_mention"),
    ),
    # 6. CourtListener Institutional (5 U.S.C. 13107 & Daniel Anderl Act Walled)
    "educated_at": (
        ("courtlistener_person",),
        ("ipeds_unitid", "ror", "courtlistener_school"),
    ),
    "panel_colleague_of": (
        ("courtlistener_person",),
        ("courtlistener_person",),
    ),
    "litigated_in_court": (
        ("sam", "sec", "ipeds_unitid", "ror", "org_mention"),
        ("courtlistener_court",),
    ),
    "law_firm_appeared_in_court": (
        ("sam", "sec", "org_mention"),
        ("courtlistener_court",),
    ),
    # 7. Civic Oversight & Election Vendors
    "filed_at_fcc": (
        ("sam", "sec", "ipeds_unitid", "ror", "org_mention"),
        ("federal_agencies",),
    ),
    "represented_before_fcc": (
        ("sam", "sec", "org_mention"),
        ("sam", "sec", "ipeds_unitid", "ror", "org_mention"),
    ),
    "protested_procurement_at": (
        ("sam", "sec", "org_mention"),
        ("federal_agencies",),
    ),
    "election_vendor_paid_by": (
        ("election_vendor_org", "sam", "sec"),
        ("election_jurisdiction",),
    ),
    # 8. State Lobbying (6-state Frontier 1) & Senate Sponsored Travel (P2-1: state_lobbied_bill targets legislature, never synthetic bill org!)
    "state_lobbies_for": (
        ("state_lobbying_firm", "state_charter", "sam", "sec"),
        ("state_lobbying_client", "state_charter", "sam", "sec"),
    ),
    "state_lobbyist_at": (
        ("state_lobbyist",),
        ("state_lobbying_firm", "state_lobbying_client", "state_charter", "sam", "sec"),
    ),
    "state_lobbied_bill": (
        ("state_lobbying_client", "state_lobbying_firm", "state_charter", "sam", "sec"),
        ("ocd_organization", "cisa_dotgov_org", "state_legislature", "org_mention"),
    ),
    "state_official_dual_employment": (
        ("ocd_person",),
        ("state_lobbying_firm", "state_lobbying_client", "state_charter", "sam", "sec"),
    ),
    "sponsored_official_travel": (
        ("sam", "sec", "ipeds_unitid", "ror", "org_mention"),
        ("bioguide", "congressional_institution"),
    ),
}

WAVEC_RELATIONSHIP_FAMILY_MAP: Mapping[str, str] = {
    "lobbied_agency": "lobbying_fara",
    "lobbyist_conviction_recorded": "lobbying_fara",
    "commented_on_agency": "lobbying_fara",
    "represented_commenter": "lobbying_fara",
    "filed_at_fcc": "lobbying_fara",
    "represented_before_fcc": "lobbying_fara",
    "lobbyist_connected_pac": "lobbying_fara",
    "state_lobbies_for": "lobbying_fara",
    "state_lobbyist_at": "lobbying_fara",
    "state_lobbied_bill": "lobbying_fara",
    "sponsored_official_travel": "lobbying_fara",
    "granted_to": "ownership_control",
    "pharma_payment_to_hospital": "ownership_control",
    "manufactures_covered_drug": "ownership_control",
    "paid_vendor": "ownership_control",
    "election_vendor_paid_by": "ownership_control",
    "supports_candidate": "boards_leadership",
    "opposes_candidate": "boards_leadership",
    "electioneering_about_candidate": "boards_leadership",
    "fec_enforcement_respondent": "sanctions_exclusions",
    "protested_procurement_at": "sanctions_exclusions",
    "educated_at": "revolving_door_hearings",
    "panel_colleague_of": "revolving_door_hearings",
    "litigated_in_court": "revolving_door_hearings",
    "law_firm_appeared_in_court": "revolving_door_hearings",
    "state_official_dual_employment": "revolving_door_hearings",
}

WAVEC_CANONICAL_SUBFAMILIES: Mapping[str, tuple[str, ...]] = {
    "philanthropy_grants": ("granted_to",),
    "regulatory_influence": (
        "lobbied_agency",
        "lobbyist_conviction_recorded",
        "commented_on_agency",
        "represented_commenter",
        "filed_at_fcc",
        "represented_before_fcc",
    ),
    "healthcare_payments": (
        "pharma_payment_to_hospital",
        "manufactures_covered_drug",
    ),
    "campaign_institutional": (
        "supports_candidate",
        "opposes_candidate",
        "electioneering_about_candidate",
        "fec_enforcement_respondent",
        "lobbyist_connected_pac",
    ),
    "judicial_litigation": (
        "educated_at",
        "panel_colleague_of",
        "litigated_in_court",
        "law_firm_appeared_in_court",
    ),
    "procurement_and_vendors": (
        "protested_procurement_at",
        "paid_vendor",
        "election_vendor_paid_by",
    ),
    "state_lobbying_and_travel": (
        "state_lobbies_for",
        "state_lobbyist_at",
        "state_lobbied_bill",
        "state_official_dual_employment",
        "sponsored_official_travel",
    ),
}

# P0-4 & P2-4: Exact 1:1 asserter-to-table mapping (includes cms:open-payments-hospital-payments; unused scorecard asserter dropped).
WAVEC_RELATIONSHIP_ASSERTERS: Mapping[str, str] = {
    IRS990_GRANTS_ASSERTER_SCH_I: "irs990_grants",
    IRS990_GRANTS_ASSERTER_PF: "irs990_pf_grants",
    LOBBYING_TARGETS_ASSERTER: "lobbying_activities",
    LOBBYING_CONVICTION_ASSERTER: "lobbying_conviction_disclosures",
    RULEMAKING_COMMENTS_ASSERTER: "comments",
    CMS_OPEN_PAYMENTS_ASSERTER_HOSP: "cms_open_payments_summaries",
    CMS_OPEN_PAYMENTS_ASSERTER_HOSP_PAYMENTS: "cms_open_payments_hospital_payments",
    CMS_OPEN_PAYMENTS_ASSERTER_PARTB: "cms_part_b_manufacturer_associations",
    FEC_ASSERTER_IE: "fec_independent_expenditures",
    FEC_ASSERTER_COMM_COST: "fec_communication_costs",
    FEC_ASSERTER_EC: "fec_electioneering_communications",
    FEC_ASSERTER_LEGAL: "fec_legal_parties",
    FEC_ASSERTER_LOBBYIST_PAC: "fec_lobbyist_registrations",
    FEC_ASSERTER_DISB: "fec_disbursements",
    COURTLISTENER_ASSERTER_EDUCATIONS: "court_people_educations",
    COURTLISTENER_ASSERTER_PANELS: "court_opinion_cluster_panels",
    COURTLISTENER_ASSERTER_DOCKETS: "court_dockets",
    ASSERTER_FCC_ECFS: "fcc_filings",
    ASSERTER_GAO_PROTESTS: "gao_decisions",
    ASSERTER_HOUSE_VENDORS: "house_disbursements",
    ASSERTER_SENATE_VENDORS: "senate_disbursements",
    ASSERTER_IRS527_VENDORS: "irs527_expenditures",
    ASSERTER_ELECTION_VENDORS: "election_vendor_checkbooks",
    ASSERTER_STATE_LOBBYING: "state_lobbying",
    ASSERTER_SENATE_TRAVEL: "senate_travel",
}

WAVEC_LOCATOR_NAMESPACES: Mapping[str, str] = {
    ASSERTER_ELECTION_VENDORS: "eavs-clc",
}

WAVEC_RELATIONSHIP_AUDIENCE_RULES: Mapping[str, str] = {
    rel_type: PUBLIC_FEDERAL_RECORDS for rel_type in WAVEC_RELATIONSHIP_TYPES
}

WAVEC_RULINGS: Mapping[str, Mapping[str, object]] = {
    "irs990-self-grant-held": {
        "disposition": "held",
        "text": "IRS 990 grant row where recipient_ein equals filer ein: held out of granted_to.",
    },
    "lda-target-agency-unmapped-held": {
        "disposition": "held",
        "text": "LDA government_entities label outside curated federal_agencies/congressional crosswalk: held without fuzzy guessing.",
    },
    "reg-comments-agency-unmapped-held": {
        "disposition": "held",
        "text": "Regulations.gov agency_code outside curated federal_agencies crosswalk: held without fuzzy guessing.",
    },
    "state-dual-employment-ambiguous-held": {
        "disposition": "held",
        "text": "State lobbying dual-employment official matched multiple OpenStates candidates: held without bare-name merge.",
    },
}

# P1-5: Category -> ruling map & non-identity hold categories for connector_engine._NON_IDENTITY_HOLD_CATEGORIES!
WAVEC_CATEGORY_RULINGS: Mapping[str, str] = {
    "irs990-self-grant": "irs990-self-grant-held",
    "lda-target-agency-unmapped": "lda-target-agency-unmapped-held",
    "reg-comments-agency-unmapped": "reg-comments-agency-unmapped-held",
    "state-dual-employment-ambiguous": "state-dual-employment-ambiguous-held",
}

WAVEC_NON_IDENTITY_HOLD_CATEGORIES: frozenset[str] = frozenset({
    "irs990-self-grant",
    "lda-target-agency-unmapped",
    "reg-comments-agency-unmapped",
})

# P1-5: Integration notes covering guards.py, connector_engine.py, AND publish_public.py:2399 parity!
WAVEC_GUARD_INTEGRATION_NOTES: Mapping[str, tuple[str, ...]] = {
    "scoped_institutional_tables_allowed": (
        "fec_independent_expenditures",
        "comments",
        "irs527_expenditures",
    ),
    "parity_files_to_update_together": (
        "src/spicyentities/guards.py (CONTRIBUTION_TABLE_PATTERNS, SYSTEM_DEFINITIONS, LOCAL_GRAMMARS, RELATIONSHIP_TYPES, RELATIONSHIP_ASSERTERS, LOCATOR_NAMESPACES)",
        "src/spicyentities/connector_engine.py (_NON_IDENTITY_HOLD_CATEGORIES += WAVEC_NON_IDENTITY_HOLD_CATEGORIES)",
        "src/spicyentities/publish_public.py:2399 (check_locator reads guards.CONTRIBUTION_TABLE_PATTERNS — updating guards.py updates publish_public.py parity automatically; verify via publish_public tests)",
        "src/spicyentities/rulings.py (RULINGS += WAVEC_RULINGS, CATEGORY_RULINGS += WAVEC_CATEGORY_RULINGS)",
        "src/spicyentities/entity_graph.py (_FAMILY_PREDICATES += WAVEC_RELATIONSHIP_FAMILY_MAP)",
    ),
    "permanently_forbidden_52_usc_tables": (
        "fec_receipts",
        "fec_inaugural_donations",
        "irs527_contributions",
        "fec_intercommittee_transactions",
        "fec_bundled_contributions",
        "itcont",
        "dime",
        "org_committee_links",
    ),
    "permanently_forbidden_5_usc_13107_tables": (
        "court_financial_disclosures",
        "court_financial_disclosure_agreements",
        "court_financial_disclosure_debts",
        "court_financial_disclosure_gifts",
        "court_financial_disclosure_investments",
        "court_financial_disclosure_non_investment_income",
        "court_financial_disclosure_positions",
        "court_financial_disclosure_reimbursements",
        "court_financial_disclosure_spousal_income",
        "house_disclosures",
        "senate_disclosures",
        "executive_disclosures",
    ),
}


def validate_wavec_connector_metadata(connector: ConnectorSpec) -> list[str]:
    """Validate a Wave C connector against ConnectorSpec + combined base & Wave C vocabularies."""
    violations: list[str] = []
    if not isinstance(connector, ConnectorSpec):
        return [f"Object {connector!r} does not satisfy ConnectorSpec protocol"]

    name = getattr(connector, "name", "")
    if not isinstance(name, str) or not CONNECTOR_NAME_RE.fullmatch(name):
        violations.append(f"Invalid connector name {name!r}")
    version = getattr(connector, "version", "")
    if not isinstance(version, str) or not version.strip() or version != version.strip():
        violations.append(f"Connector {name}: invalid version {version!r}")
    if connector.export_tier not in EXPORT_TIERS:
        violations.append(f"Connector {name}: invalid export_tier {connector.export_tier!r}")
    if connector.mint_tier not in MINT_TIERS:
        violations.append(f"Connector {name}: invalid mint_tier {connector.mint_tier!r}")

    att = connector.statutory_wall_attestation
    if not isinstance(att, StatutoryWallAttestation):
        violations.append(f"Connector {name}: missing StatutoryWallAttestation")
    else:
        for flag_name in (
            "excludes_52_usc_30111_a_4",
            "excludes_5_usc_13107",
            "excludes_daniel_anderl_pii",
            "ein_never_merge_key",
            "private_individuals_internal",
        ):
            if getattr(att, flag_name) is not True:
                violations.append(f"Connector {name}: statutory_wall_attestation.{flag_name} must be True")

    vref = connector.raw_visual_review_ref
    if not isinstance(vref, RawVisualReviewRef):
        violations.append(f"Connector {name}: missing RawVisualReviewRef")
    else:
        if not is_hex64(vref.original_sha256):
            violations.append(f"Connector {name}: raw_visual_review_ref.original_sha256 must be 64 hex chars")
        if not is_safe_relative_path(vref.review_doc_path):
            violations.append(f"Connector {name}: invalid review_doc_path {vref.review_doc_path!r}")
        if vref.disposition not in VISUAL_REVIEW_DISPOSITIONS:
            violations.append(f"Connector {name}: invalid disposition {vref.disposition!r}")

    all_systems = set(SYSTEM_DEFINITIONS) | set(WAVEC_SYSTEM_DEFINITIONS)
    all_rels = set(RELATIONSHIP_TYPES) | set(WAVEC_RELATIONSHIP_TYPES)
    all_asserters = set(RELATIONSHIP_ASSERTERS) | set(WAVEC_RELATIONSHIP_ASSERTERS)

    if bad_sys := sorted(set(connector.identifier_systems) - all_systems):
        violations.append(f"Connector {name}: unregistered identifier_systems {bad_sys}")
    if bad_rels := sorted(set(connector.relationship_types) - all_rels):
        violations.append(f"Connector {name}: unregistered relationship_types {bad_rels}")
    if bad_ass := sorted(set(connector.asserters) - all_asserters):
        violations.append(f"Connector {name}: unregistered asserters {bad_ass}")

    for rtype in connector.relationship_types:
        if rtype in WAVEC_RELATIONSHIP_TYPES and rtype not in WAVEC_RELATIONSHIP_FAMILY_MAP:
            violations.append(f"Connector {name}: Wave C predicate {rtype!r} missing from WAVEC_RELATIONSHIP_FAMILY_MAP")

    return violations


__all__ = [
    "CivicOversightAndVendorsConnector",
    "CmsOpenPaymentsConnector",
    "CourtListenerInstitutionalConnector",
    "FecInstitutionalConnector",
    "Irs990GrantsConnector",
    "LobbyingTargetsConnector",
    "RulemakingCommentsConnector",
    "StateLobbyingAndTravelConnector",
    "WAVEC_CANONICAL_SUBFAMILIES",
    "WAVEC_CATEGORY_RULINGS",
    "WAVEC_CONNECTORS",
    "WAVEC_CONNECTOR_CLASSES",
    "WAVEC_GUARD_INTEGRATION_NOTES",
    "WAVEC_LOCAL_GRAMMARS",
    "WAVEC_LOCATOR_NAMESPACES",
    "WAVEC_NEW_REFSPEC_SCHEMES",
    "WAVEC_NON_IDENTITY_HOLD_CATEGORIES",
    "WAVEC_NON_MERGE_KEY_ASSERTIONS",
    "WAVEC_PERSON_SYSTEMS",
    "WAVEC_RELATIONSHIP_ASSERTERS",
    "WAVEC_RELATIONSHIP_AUDIENCE_RULES",
    "WAVEC_RELATIONSHIP_FAMILY_MAP",
    "WAVEC_RELATIONSHIP_TYPES",
    "WAVEC_RULINGS",
    "WAVEC_SYSTEM_DEFINITIONS",
    "get_wavec_connectors",
    "validate_wavec_connector_metadata",
]
