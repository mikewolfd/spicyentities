"""Layer declarations and illustrative seed rows for local catalog qualification."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

PROJECT_URN = "urn:spicyentities"


def _col(
    name: str,
    logical_type: str,
    description: str,
    *,
    required: bool = False,
    pk_pos: int | None = None,
    defn: str | None = None,
    pattern: str | None = None,
) -> dict[str, Any]:
    phys_map = {
        "string": "VARCHAR",
        "integer": "BIGINT",
        "number": "DOUBLE",
        "boolean": "BOOLEAN",
        "date": "DATE",
        "timestamp": "TIMESTAMP WITH TIME ZONE",
    }
    prop: dict[str, Any] = {
        "name": name,
        "logicalType": logical_type,
        "physicalType": phys_map[logical_type],
        "description": description,
    }
    if required or pk_pos is not None:
        prop["required"] = True
    if pk_pos is not None:
        prop["primaryKey"] = True
        prop["primaryKeyPosition"] = pk_pos
    if pattern is not None:
        prop["logicalTypeOptions"] = {"pattern": pattern}
    if defn is not None:
        prop["authoritativeDefinitions"] = [{"type": "definition", "url": f"../definitions/{defn}.json"}]
    return prop


def _table(
    alias: str,
    *,
    role: str,
    origin: str,
    granularity: str,
    description: str,
    properties: list[dict[str, Any]],
) -> dict[str, Any]:
    obj_id = alias.replace("-", "_")
    return {
        "alias": alias,
        "role": role,
        "origin": origin,
        "odcs": {
            "id": obj_id,
            "name": obj_id,
            "logicalType": "object",
            "physicalType": "table",
            "dataGranularityDescription": granularity,
            "description": description,
            "properties": properties,
        },
    }


def _rel(
    slug: str,
    source_ds: str,
    source_fields: Sequence[str],
    target_ds: str,
    target_fields: Sequence[str],
    *,
    source_when: Mapping[str, Any] | None = None,
    target_when: Mapping[str, Any] | None = None,
    cardinality: str = "many_to_one",
    nulls: str = "skip",
    resolution: str = "unresolved_allowed",
    meaning: str,
) -> dict[str, Any]:
    source_ep: dict[str, Any] = {"dataset": source_ds, "paths": [[{"field": f}] for f in source_fields]}
    if source_when is not None:
        source_ep["when"] = dict(source_when)
    target_ep: dict[str, Any] = {"dataset": target_ds, "paths": [[{"field": f}] for f in target_fields]}
    if target_when is not None:
        target_ep["when"] = dict(target_when)
    return {
        "id": f"{PROJECT_URN}:relationship:{slug}",
        "source": source_ep,
        "target": target_ep,
        "match": "equal",
        "cardinality": cardinality,
        "scope": "version_pair",
        "resolution": resolution,
        "nulls": nulls,
        "meaning": meaning,
    }


def _layer_definitions() -> dict[str, dict[str, Any]]:
    sha_col = _col(
        "source_sha256",
        "string",
        "SHA-256 digest of the input bytes in original/originals.",
        required=True,
        pattern=r"^[0-9a-f]{64}$",
    )

    l0_tables = [
        _table(
            "originals",
            role="original",
            origin="third_party",
            granularity="One content-addressed seed input.",
            description="Exact bytes of the inputs used in this illustrative release.",
            properties=[
                _col("sha256", "string", "Lowercase SHA-256 digest of the illustrative input bytes.", pk_pos=1, pattern=r"^[0-9a-f]{64}$"),
                _col("byte_size", "integer", "Exact byte length of the retained payload.", required=True),
                _col("media_type", "string", "IANA media type observed at capture.", required=True),
                _col("first_seen_at", "timestamp", "UTC timestamp when this payload was first retained.", required=True),
                _col("storage_locator", "string", "Immutable content-addressed object path.", required=True),
            ],
        ),
        _table(
            "acquisitions",
            role="original",
            origin="third_party",
            granularity="One record of the origin of a seed input.",
            description="Provenance for constructed fixtures and retained extracts.",
            properties=[
                _col("acquisition_id", "string", "Unique input provenance identifier.", pk_pos=1),
                _col("sha256", "string", "SHA-256 digest referencing original/originals.", required=True, pattern=r"^[0-9a-f]{64}$"),
                _col("publisher_system", "string", "Publisher registry identifier.", required=True),
                _col("source_url", "string", "Publisher endpoint for retained input, when known."),
                _col("http_status", "integer", "HTTP status recorded by a fetch receipt, when available."),
                _col("provenance", "string", "Origin of the input bytes, such as constructed fixture or retained extract.", required=True),
                _col("publisher_date_text", "string", "Verbatim Last-Modified or publication date printed by publisher.", defn="publisher-date-text"),
                _col("fetched_at", "timestamp", "UTC timestamp recorded by a fetch receipt, when available."),
            ],
        ),
    ]

    l1_tables = [
        _table(
            "bioguide-members-ref",
            role="source_record",
            origin="human",
            granularity="One Member of Congress in the Biographical Directory of the United States Congress.",
            description="Constructed Bioguide-format examples keyed by bioguide_id.",
            properties=[
                _col("bioguide_id", "string", "Bioguide member identifier.", pk_pos=1, defn="bioguide-id"),
                _col("full_name", "string", "Official display name in Bioguide.", required=True),
                _col("given_name", "string", "Given name as published.", required=True),
                _col("family_name", "string", "Family name as published.", required=True),
                _col("honorific_prefix", "string", "Published honorific prefix when present."),
                _col("birth_year", "integer", "Four-digit birth year."),
                _col("death_year", "integer", "Four-digit death year if deceased."),
                _col("latest_chamber", "string", "Most recent chamber served (house or senate).", required=True),
                _col("latest_state", "string", "Two-letter state or territory postal code.", required=True),
                _col("latest_party", "string", "Most recent party affiliation.", required=True),
                sha_col,
            ],
        ),
        _table(
            "fjc-judges-ref",
            role="source_record",
            origin="human",
            granularity="One federal judge in the Federal Judicial Center Biographical Directory.",
            description="Constructed Federal Judicial Center examples keyed by fjc_nid.",
            properties=[
                _col("fjc_nid", "string", "FJC Biographical Directory numeric judge identifier.", pk_pos=1, defn="fjc-nid"),
                _col("full_name", "string", "Published full judicial name.", required=True),
                _col("given_name", "string", "Given name.", required=True),
                _col("middle_name", "string", "Middle name or initial."),
                _col("family_name", "string", "Family name.", required=True),
                _col("suffix", "string", "Generational suffix."),
                _col("birth_year", "integer", "Four-digit birth year."),
                _col("death_year", "integer", "Four-digit death year if deceased."),
                _col("primary_court_id", "string", "CourtListener court slug for primary commission.", defn="courtlistener-court-id"),
                _col("appointing_president", "string", "Name of appointing President for primary commission."),
                _col("commission_date", "date", "Commission date for primary judicial appointment."),
                sha_col,
            ],
        ),
        _table(
            "federal-agencies",
            role="source_record",
            origin="rule",
            granularity="One federal department, independent agency, or sub-tier unit in the selected extract.",
            description="Selected Federal Register agencies from RefSpec's Agency Registry View 1.5 with identifiers and parent links.",
            properties=[
                _col("agency_id", "string", "Canonical Federal Register agency slug.", pk_pos=1, pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$"),
                _col("fr_numeric_id", "integer", "Federal Register API numeric agency identifier.", required=True),
                _col("canonical_name", "string", "Official published agency name.", required=True),
                _col("short_name", "string", "Federal Register roster short name."),
                _col("parent_agency_id", "string", "Parent agency_id slug in the federal hierarchy.", pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$"),
                _col("treasury_cgac", "string", "Three-digit Treasury Common Governmentwide Accounting Classification code.", pattern=r"^\d{3}$"),
                _col("sam_fhorg_id", "string", "SAM.gov Federal Hierarchy fhorgid.", pattern=r"^[1-9]\d{5,9}$"),
                _col("fpds_agency_code", "string", "FPDS / SAM 4-character awarding agency/office code.", pattern=r"^[0-9A-Z]{2,6}$"),
                _col("ecfr_slug", "string", "eCFR agency slug. seed-v3 emits null: the pinned Agency Registry View records no eCFR identity for these agencies. Values return when the registry view carries an eCFR identity."),
                _col("status", "string", "Operational status (ACTIVE or INACTIVE), when known."),
                _col("start_date", "date", "Statutory establishment or reorganization start date."),
                _col("end_date", "date", "Termination or succession end date when inactive."),
                sha_col,
            ],
        ),
        _table(
            "sam-entities-ref",
            role="source_record",
            origin="human",
            granularity="One public SAM.gov entity registration keyed by 12-character UEI.",
            description="SAM.gov Unique Entity Identifier registration reference records.",
            properties=[
                _col("uei", "string", "SAM.gov 12-character Unique Entity Identifier.", pk_pos=1, defn="uei"),
                _col("legal_business_name", "string", "Registered legal business name.", required=True),
                _col("dba_name", "string", "Doing-business-as name when stated."),
                _col("cage_code", "string", "Five-character DLA CAGE code when observed.", pattern=r"^[A-HJ-NP-Z0-9]{5}$"),
                _col("ein", "string", "Nine-digit IRS Employer Identification Number when cross-referenced.", defn="ein"),
                _col("entity_structure", "string", "Published legal structure code or label."),
                _col("state_or_province", "string", "State or province code."),
                _col("country_code", "string", "ISO 3166 alpha-2/alpha-3 country code when published."),
                _col("registration_status", "string", "SAM registration status (active or inactive).", required=True),
                sha_col,
            ],
        ),
        _table(
            "sec-issuers-ref",
            role="source_record",
            origin="human",
            granularity="One SEC EDGAR registrant/issuer keyed by 10-digit zero-padded CIK.",
            description="Constructed SEC EDGAR registrant example.",
            properties=[
                _col("cik", "string", "SEC 10-digit zero-padded Central Index Key.", pk_pos=1, defn="sec-cik"),
                _col("company_name", "string", "SEC registrant conformed name.", required=True),
                _col("ticker", "string", "Primary exchange ticker symbol when listed."),
                _col("sic_code", "string", "Four-digit Standard Industrial Classification code."),
                _col("ein", "string", "IRS Employer Identification Number reported in EDGAR.", defn="ein"),
                _col("state_of_incorporation", "string", "Two-character EDGAR state/jurisdiction of incorporation."),
                _col("business_state", "string", "Principal business address state code."),
                _col("country_code", "string", "Country code of business address.", required=True),
                sha_col,
            ],
        ),
        _table(
            "irs-exempt-organizations-ref",
            role="source_record",
            origin="human",
            granularity="One tax-exempt organization in the IRS Exempt Organizations Business Master File.",
            description="IRS EO BMF / Form 990 authority roster keyed by 9-digit EIN.",
            properties=[
                _col("ein", "string", "Nine-digit IRS Employer Identification Number.", pk_pos=1, defn="ein"),
                _col("organization_name", "string", "Official exempt organization name on file with IRS.", required=True),
                _col("subsection_code", "string", "Internal Revenue Code 501(c) subsection code.", required=True),
                _col("ruling_year", "integer", "Four-digit IRS exemption ruling year."),
                _col("city", "string", "Mailing address city."),
                _col("state", "string", "Two-letter state code."),
                _col("ntee_code", "string", "National Taxonomy of Exempt Entities classification code."),
                _col("exempt_status", "string", "IRS exempt status code.", required=True),
                sha_col,
            ],
        ),
        _table(
            "nppes-providers-ref",
            role="source_record",
            origin="human",
            granularity="One CMS National Plan and Provider Enumeration System record keyed by 10-digit NPI.",
            description="NPPES individual clinician (NPI-1) and healthcare organization (NPI-2) authority reference.",
            properties=[
                _col("npi", "string", "CMS 10-digit National Provider Identifier.", pk_pos=1, defn="npi"),
                _col("entity_type_code", "string", "NPPES Entity Type Code ('1' individual, '2' organization).", required=True),
                _col("provider_name", "string", "Published provider individual or organization name.", required=True),
                _col("given_name", "string", "Individual provider given name when entity_type_code = '1'."),
                _col("family_name", "string", "Individual provider family name when entity_type_code = '1'."),
                _col("credential_text", "string", "Published clinical credential text (e.g. M.D., MPH)."),
                _col("practice_state", "string", "Primary practice location state."),
                _col("practice_country", "string", "Primary practice location country code.", required=True),
                _col("enumeration_date", "date", "NPI enumeration date."),
                sha_col,
            ],
        ),
        _table(
            "fec-candidates-ref",
            role="source_record",
            origin="human",
            granularity="One Federal Election Commission candidate registration keyed by candidate_id.",
            description="FEC federal candidate master authority records across House, Senate, and Presidential cycles.",
            properties=[
                _col("candidate_id", "string", "FEC nine-character candidate identifier.", pk_pos=1, defn="fec-candidate-id"),
                _col("candidate_name", "string", "Published candidate name in FEC master file.", required=True),
                _col("office", "string", "Office sought code (H, S, or P).", required=True),
                _col("state", "string", "Two-letter state code (US for President).", required=True),
                _col("district", "string", "Two-digit congressional district when House."),
                _col("party_affiliation", "string", "FEC three-letter party code."),
                _col("principal_committee_id", "string", "Designated principal campaign committee ID.", defn="fec-committee-id"),
                _col("election_year", "integer", "Principal election year.", required=True),
                sha_col,
            ],
        ),
        _table(
            "fec-committees-ref",
            role="source_record",
            origin="human",
            granularity="One Federal Election Commission registered political committee keyed by committee_id.",
            description="FEC committee master authority records covering campaign committees, PACs, and party committees.",
            properties=[
                _col("committee_id", "string", "FEC nine-character committee identifier.", pk_pos=1, defn="fec-committee-id"),
                _col("committee_name", "string", "Registered committee name.", required=True),
                _col("committee_type", "string", "Single-letter FEC committee type code.", required=True),
                _col("designation", "string", "FEC committee designation code (P, A, J, U, B, D).", required=True),
                _col("organization_type", "string", "Connected organization type code (C, L, M, T, V, W) when applicable."),
                _col("connected_organization_name", "string", "Connected sponsoring organization name when stated."),
                _col("treasurer_name", "string", "Registered committee treasurer name."),
                _col("state", "string", "Committee mailing state code."),
                sha_col,
            ],
        ),
        _table(
            "lda-registrants-ref",
            role="source_record",
            origin="human",
            granularity="One Lobbying Disclosure Act registrant in Senate Office of Public Records filings.",
            description="Senate OPR LDA lobbying firms and self-filing in-house registrants.",
            properties=[
                _col("registrant_id", "string", "Senate OPR LDA registrant identifier.", pk_pos=1, defn="lda-registrant-id"),
                _col("registrant_name", "string", "Official registrant name.", required=True),
                _col("description", "string", "General business description from LD-1/LD-2."),
                _col("address_state", "string", "Registrant state or territory code."),
                _col("country", "string", "Registrant country code.", required=True),
                _col("contact_name", "string", "Designated lobbying contact name."),
                sha_col,
            ],
        ),
        _table(
            "lda-clients-ref",
            role="source_record",
            origin="human",
            granularity="One Lobbying Disclosure Act client record in Senate Office of Public Records filings.",
            description="Senate OPR LDA lobbying clients linked to their filing registrant.",
            properties=[
                _col("client_id", "string", "Senate OPR LDA client identifier.", pk_pos=1, defn="lda-client-id"),
                _col("client_name", "string", "Published client organization name.", required=True),
                _col("registrant_id", "string", "Filing LDA registrant identifier.", required=True, defn="lda-registrant-id"),
                _col("general_description", "string", "General description of client business."),
                _col("client_state", "string", "Client state code."),
                _col("client_country", "string", "Client country code.", required=True),
                _col("is_government_entity", "boolean", "Whether client is a state/local/public government entity.", required=True),
                sha_col,
            ],
        ),
    ]

    l2_tables = [
        _table(
            "normalized-entity-names",
            role="derived",
            origin="rule",
            granularity="One deterministic normalized name projection per (source_system, source_key) in L1.",
            description="Deterministic corporate suffix, punctuation, and honorific normalization over L1 authority registries.",
            properties=[
                _col("source_system", "string", "Originating L1 registry key.", pk_pos=1),
                _col("source_key", "string", "Publisher primary key in that L1 registry.", pk_pos=2),
                _col("entity_kind", "string", "Entity domain ('person' or 'organization').", required=True),
                _col("raw_name", "string", "Verbatim publisher display name.", required=True),
                _col("normalized_name", "string", "Deterministic lowercase normalized match key.", required=True),
                _col("legal_suffix", "string", "Extracted corporate suffix (inc, corp, co, llc, llp, pac) when present."),
                _col("honorific", "string", "Extracted personal honorific (hon, dr, rep, sen) when present."),
                _col("rule_version", "string", "Deterministic normalization rule version.", required=True),
                sha_col,
            ],
        ),
    ]

    l3_tables = [
        _table(
            "people",
            role="derived",
            origin="rule",
            granularity="One canonical person across legislative, judicial, campaign finance, and healthcare registries.",
            description="Illustrative people for testing joins in SpicyCongress and SpicyGov.",
            properties=[
                _col("person_id", "string", "Canonical person identifier (person:<slug/uuid>).", pk_pos=1, defn="person-id"),
                _col("canonical_name", "string", "Authoritative display name.", required=True),
                _col("normalized_name", "string", "Normalized person name key.", required=True),
                _col("bioguide_id", "string", "Congressional Bioguide identifier when Member of Congress.", defn="bioguide-id"),
                _col("fjc_nid", "string", "Federal Judicial Center judge NID when Article III judge.", defn="fjc-nid"),
                _col("fec_candidate_id", "string", "Primary FEC candidate identifier when federal candidate.", defn="fec-candidate-id"),
                _col("npi", "string", "CMS 10-digit individual NPI when enumerated clinician.", defn="npi"),
                _col("birth_year", "integer", "Four-digit birth year when published in public authority records."),
                _col("primary_role", "string", "Primary civic role (legislator, judge, candidate, clinician, official).", required=True),
            ],
        ),
        _table(
            "organizations",
            role="derived",
            origin="rule",
            granularity="One canonical organization across federal agencies, corporations, nonprofits, PACs, and LDA entities.",
            description="Illustrative organizations for testing joins in SpicyCongress and SpicyGov.",
            properties=[
                _col("org_id", "string", "Canonical organization identifier (org:<slug/uuid>).", pk_pos=1, defn="org-id"),
                _col("canonical_name", "string", "Authoritative display name.", required=True),
                _col("org_kind", "string", "Organization classification (federal_agency, sam_registrant, public_company, nonprofit, pac, lobbying_firm, healthcare_organization).", required=True),
                _col("parent_org_id", "string", "Parent canonical org_id in federal or corporate hierarchy.", defn="org-id"),
                _col("connected_sponsor_org_id", "string", "Separate organization listed as the committee’s connected sponsor.", defn="org-id"),
                _col("agency_id", "string", "Federal Register agency_id slug when federal agency.", pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$"),
                _col("agency_code", "string", "Regulations.gov agency code when supported by mapping evidence.", defn="regulations-gov-agency-code"),
                _col("uei", "string", "SAM.gov 12-character Unique Entity Identifier.", defn="uei"),
                _col("ein", "string", "IRS 9-digit Employer Identification Number.", defn="ein"),
                _col("sec_cik", "string", "SEC 10-digit zero-padded Central Index Key.", defn="sec-cik"),
                _col("fec_committee_id", "string", "FEC 9-character committee identifier.", defn="fec-committee-id"),
                _col("lda_registrant_id", "string", "Senate OPR LDA registrant identifier.", defn="lda-registrant-id"),
                _col("lda_client_id", "string", "Senate OPR LDA client identifier.", defn="lda-client-id"),
                _col("state", "string", "Two-letter state or jurisdiction code."),
                _col("country", "string", "Country code when known."),
            ],
        ),
        _table(
            "person-organization-affiliations",
            role="derived",
            origin="rule",
            granularity="One time-bounded role linking a canonical person to a canonical organization.",
            description="Cross-stack affiliations uniting congressional service, judicial commissions, campaign committees, and organizational leadership.",
            properties=[
                _col("person_id", "string", "Canonical person identifier.", pk_pos=1, defn="person-id"),
                _col("org_id", "string", "Canonical organization identifier.", pk_pos=2, defn="org-id"),
                _col("role_kind", "string", "Normalized affiliation role kind.", pk_pos=3),
                _col("start_date", "date", "Effective start date of the affiliation.", pk_pos=4),
                _col("end_date", "date", "Effective end date when concluded."),
                _col("title", "string", "Published title or office held."),
                _col("source_system", "string", "Registry system used in the constructed affiliation example.", required=True),
            ],
        ),
        _table(
            "entity-identifiers",
            role="derived",
            origin="rule",
            granularity="One external authority identifier mapped to its canonical person_id or org_id.",
            description="Long-form identifier index resolving any (entity_kind, source_system, source_identifier) tuple to canonical entity keys.",
            properties=[
                _col("entity_kind", "string", "Entity kind ('person' or 'organization').", pk_pos=1),
                _col("source_system", "string", "External authority registry system.", pk_pos=2),
                _col("source_identifier", "string", "Normalized identifier in that source system.", pk_pos=3),
                _col("person_id", "string", "Resolved canonical person_id when entity_kind = 'person'.", defn="person-id"),
                _col("org_id", "string", "Resolved canonical org_id when entity_kind = 'organization'.", defn="org-id"),
                _col("is_primary", "boolean", "Whether this is the primary identifier for that source_system on the entity.", required=True),
            ],
        ),
        _table(
            "entity-matches",
            role="derived",
            origin="rule",
            granularity="One deterministic or human-adjudicated resolution decision linking a source record to a canonical entity.",
            description="Auditable entity resolution ledger recording match_method, confidence, and optional human override provenance.",
            properties=[
                _col("match_id", "string", "Deterministic match decision identifier.", pk_pos=1),
                _col("entity_id", "string", "Resolved canonical person_id or org_id.", required=True),
                _col("entity_kind", "string", "Entity kind ('person' or 'organization').", required=True),
                _col("source_system", "string", "Originating L1 registry name.", required=True),
                _col("source_key", "string", "Originating L1 primary key.", required=True),
                _col("match_method", "string", "Deterministic match method or human_override.", required=True),
                _col("confidence", "number", "Match confidence in [0.0, 1.0].", required=True),
                _col("override_id", "string", "Reference to entity-overrides.override_id when adjudicated by human review."),
            ],
        ),
        _table(
            "entity-overrides",
            role="evidence",
            origin="human",
            granularity="One human-reviewed split, merge, or pin decision overriding or confirming automated entity linkage.",
            description="Curated human adjudication ledger for ambiguous names, homonyms, and cross-registry reorganizations.",
            properties=[
                _col("override_id", "string", "Stable human override identifier.", pk_pos=1),
                _col("action", "string", "Adjudicated action (merge, split, or pin).", required=True),
                _col("entity_kind", "string", "Entity kind ('person' or 'organization').", required=True),
                _col("source_system", "string", "Target L1 registry name.", required=True),
                _col("source_key", "string", "Target L1 primary key.", required=True),
                _col("target_entity_id", "string", "Canonical person_id or org_id assigned by reviewer.", required=True),
                _col("reviewer", "string", "Identity of reviewer or curation team.", required=True),
                _col("reviewed_at", "timestamp", "UTC timestamp of review decision.", required=True),
                _col("rationale", "string", "Documented evidentiary rationale citing raw authority records.", required=True),
            ],
        ),
    ]

    l4_tables = [
        _table(
            "person-crosswalk",
            role="application",
            origin="rule",
            granularity="One canonical person row with aligned cross-domain authority identifiers and link counts.",
            description="Ready-to-join person crosswalk mapping person_id across Bioguide, FJC, FEC candidate, and CMS NPI.",
            properties=[
                _col("person_id", "string", "Canonical person identifier.", pk_pos=1, defn="person-id"),
                _col("canonical_name", "string", "Authoritative display name.", required=True),
                _col("primary_role", "string", "Primary civic role.", required=True),
                _col("birth_year", "integer", "Four-digit birth year."),
                _col("bioguide_id", "string", "Congressional Bioguide ID.", defn="bioguide-id"),
                _col("fjc_nid", "string", "Federal Judicial Center judge NID.", defn="fjc-nid"),
                _col("fec_candidate_id", "string", "Primary FEC candidate ID.", defn="fec-candidate-id"),
                _col("npi", "string", "CMS 10-digit clinician NPI.", defn="npi"),
                _col("identifier_count", "integer", "Count of distinct external identifiers linked to this person.", required=True),
                _col("affiliation_count", "integer", "Count of recorded organization affiliations for this person.", required=True),
            ],
        ),
        _table(
            "organization-crosswalk",
            role="application",
            origin="rule",
            granularity="One canonical organization row with aligned federal, corporate, tax, campaign, and lobbying identifiers.",
            description="Ready-to-join organization crosswalk mapping org_id across UEI, EIN, SEC CIK, FEC Committee, LDA, and Agency Code.",
            properties=[
                _col("org_id", "string", "Canonical organization identifier.", pk_pos=1, defn="org-id"),
                _col("canonical_name", "string", "Authoritative display name.", required=True),
                _col("org_kind", "string", "Organization classification.", required=True),
                _col("parent_org_id", "string", "Parent canonical org_id.", defn="org-id"),
                _col("agency_code", "string", "Regulations.gov / sub-tier agency code.", defn="regulations-gov-agency-code"),
                _col("uei", "string", "SAM.gov Unique Entity Identifier.", defn="uei"),
                _col("ein", "string", "IRS Employer Identification Number.", defn="ein"),
                _col("sec_cik", "string", "SEC 10-digit Central Index Key.", defn="sec-cik"),
                _col("fec_committee_id", "string", "FEC committee identifier.", defn="fec-committee-id"),
                _col("lda_registrant_id", "string", "Senate OPR LDA registrant identifier.", defn="lda-registrant-id"),
                _col("lda_client_id", "string", "Senate OPR LDA client identifier.", defn="lda-client-id"),
                _col("state", "string", "Two-letter state or jurisdiction code."),
                _col("country", "string", "Country code when known."),
                _col("identifier_count", "integer", "Count of distinct external identifiers linked to this organization.", required=True),
                _col("affiliated_person_count", "integer", "Count of distinct people affiliated with this organization.", required=True),
            ],
        ),
    ]

    l0_rels = [
        _rel(
            "acquisitions-originals",
            "acquisitions",
            ["sha256"],
            "originals",
            ["sha256"],
            nulls="reject",
            resolution="required",
            meaning="Every provenance record resolves to its input bytes in originals.",
        ),
    ]

    l1_rels = [
        _rel(
            f"{t['alias']}-originals",
            t["alias"],
            ["source_sha256"],
            "/original/originals",
            ["sha256"],
            nulls="reject",
            meaning=f"Traces {t['alias']} rows to the illustrative input record (retained extract, pinned public response, or complete constructed fixture).",
        )
        for t in l1_tables
    ] + [
        _rel(
            "federal-agencies-parent",
            "federal-agencies",
            ["parent_agency_id"],
            "federal-agencies",
            ["agency_id"],
            meaning="Links sub-tier federal agencies to their parent Cabinet department or independent agency.",
        ),
        _rel(
            "fec-candidates-principal-committee",
            "fec-candidates-ref",
            ["principal_committee_id"],
            "fec-committees-ref",
            ["committee_id"],
            meaning="Links FEC candidates to their designated principal campaign committee.",
        ),
        _rel(
            "lda-clients-registrant",
            "lda-clients-ref",
            ["registrant_id"],
            "lda-registrants-ref",
            ["registrant_id"],
            nulls="reject",
            meaning="Links each LDA lobbying client record to its filing registrant.",
        ),
    ]

    l2_rels = [
        _rel(
            "normalized-entity-names-originals",
            "normalized-entity-names",
            ["source_sha256"],
            "/original/originals",
            ["sha256"],
            nulls="reject",
            meaning="Traces normalized names to the illustrative input record (retained extract, pinned public response, or complete constructed fixture).",
        ),
    ]

    l3_rels = [
        _rel("people-bioguide", "people", ["bioguide_id"], "/source/bioguide-members-ref", ["bioguide_id"], meaning="Links canonical person to Bioguide member authority record."),
        _rel("people-fjc", "people", ["fjc_nid"], "/source/fjc-judges-ref", ["fjc_nid"], meaning="Links canonical person to FJC Article III judge authority record."),
        _rel("people-fec-candidate", "people", ["fec_candidate_id"], "/source/fec-candidates-ref", ["candidate_id"], meaning="Links canonical person to primary FEC candidate registration."),
        _rel("people-npi", "people", ["npi"], "/source/nppes-providers-ref", ["npi"], meaning="Links canonical person to NPPES individual clinician NPI record."),
        _rel("organizations-parent", "organizations", ["parent_org_id"], "organizations", ["org_id"], meaning="Links a subagency or subsidiary to its parent organization."),
        _rel("organizations-connected-sponsor", "organizations", ["connected_sponsor_org_id"], "organizations", ["org_id"], meaning="Links a political committee to its distinct connected sponsor."),
        _rel("organizations-federal-agency", "organizations", ["agency_id"], "/source/federal-agencies", ["agency_id"], meaning="Links canonical federal agency organization to grounded RefSpec agency authority."),
        _rel("organizations-sam-uei", "organizations", ["uei"], "/source/sam-entities-ref", ["uei"], meaning="Links canonical organization to SAM.gov UEI registration."),
        _rel("organizations-irs-ein", "organizations", ["ein"], "/source/irs-exempt-organizations-ref", ["ein"], meaning="Links canonical organization to IRS Exempt Organizations BMF record."),
        _rel("organizations-sec-cik", "organizations", ["sec_cik"], "/source/sec-issuers-ref", ["cik"], meaning="Links canonical organization to SEC EDGAR registrant CIK."),
        _rel("organizations-fec-committee", "organizations", ["fec_committee_id"], "/source/fec-committees-ref", ["committee_id"], meaning="Links canonical organization to FEC committee registration."),
        _rel("organizations-lda-registrant", "organizations", ["lda_registrant_id"], "/source/lda-registrants-ref", ["registrant_id"], meaning="Links canonical organization to Senate OPR LDA registrant."),
        _rel("organizations-lda-client", "organizations", ["lda_client_id"], "/source/lda-clients-ref", ["client_id"], meaning="Links canonical organization to Senate OPR LDA client."),
        _rel("affiliations-person", "person-organization-affiliations", ["person_id"], "people", ["person_id"], nulls="reject", resolution="required", meaning="Every affiliation references a valid canonical person_id."),
        _rel("affiliations-org", "person-organization-affiliations", ["org_id"], "organizations", ["org_id"], nulls="reject", resolution="required", meaning="Every affiliation references a valid canonical org_id."),
        _rel("entity-identifiers-person", "entity-identifiers", ["person_id"], "people", ["person_id"], meaning="Resolves person authority identifiers to canonical people."),
        _rel("entity-identifiers-org", "entity-identifiers", ["org_id"], "organizations", ["org_id"], meaning="Resolves organization authority identifiers to canonical organizations."),
        _rel("entity-matches-normalized-names", "entity-matches", ["source_system", "source_key"], "/extracted/normalized-entity-names", ["source_system", "source_key"], nulls="reject", resolution="required", meaning="Every entity match decision resolves one normalized L2 entity name record."),
        _rel("entity-matches-overrides", "entity-matches", ["override_id"], "entity-overrides", ["override_id"], meaning="Links human-adjudicated match decisions to their evidence override record."),
        _rel("entity-matches-person-target", "entity-matches", ["entity_id"], "people", ["person_id"], source_when={"field": "entity_kind", "equals": "person"}, nulls="reject", resolution="required", meaning="Discriminated person entity_id join to canonical linked/people."),
        _rel("entity-matches-org-target", "entity-matches", ["entity_id"], "organizations", ["org_id"], source_when={"field": "entity_kind", "equals": "organization"}, nulls="reject", resolution="required", meaning="Discriminated organization entity_id join to canonical linked/organizations."),
        _rel("entity-matches-bioguide", "entity-matches", ["source_key"], "/source/bioguide-members-ref", ["bioguide_id"], source_when={"field": "source_system", "equals": "bioguide"}, nulls="reject", meaning="Discriminated entity-matches source_key join to Bioguide members."),
        _rel("entity-matches-fjc", "entity-matches", ["source_key"], "/source/fjc-judges-ref", ["fjc_nid"], source_when={"field": "source_system", "equals": "fjc"}, nulls="reject", meaning="Discriminated entity-matches source_key join to FJC Article III judges."),
        _rel("entity-matches-federal-agencies", "entity-matches", ["source_key"], "/source/federal-agencies", ["agency_id"], source_when={"field": "source_system", "equals": "federal_agencies"}, nulls="reject", meaning="Discriminated entity-matches source_key join to federal agencies."),
        _rel("entity-matches-sam", "entity-matches", ["source_key"], "/source/sam-entities-ref", ["uei"], source_when={"field": "source_system", "equals": "sam"}, nulls="reject", meaning="Discriminated entity-matches source_key join to SAM.gov UEI registrations."),
        _rel("entity-matches-sec", "entity-matches", ["source_key"], "/source/sec-issuers-ref", ["cik"], source_when={"field": "source_system", "equals": "sec"}, nulls="reject", meaning="Discriminated entity-matches source_key join to SEC EDGAR issuers."),
        _rel("entity-matches-irs-eo", "entity-matches", ["source_key"], "/source/irs-exempt-organizations-ref", ["ein"], source_when={"field": "source_system", "equals": "irs_eo"}, nulls="reject", meaning="Discriminated entity-matches source_key join to IRS exempt organizations."),
        _rel("entity-matches-nppes", "entity-matches", ["source_key"], "/source/nppes-providers-ref", ["npi"], source_when={"field": "source_system", "equals": "nppes"}, nulls="reject", meaning="Discriminated entity-matches source_key join to NPPES providers."),
        _rel("entity-matches-fec-candidate", "entity-matches", ["source_key"], "/source/fec-candidates-ref", ["candidate_id"], source_when={"field": "source_system", "equals": "fec_candidate"}, nulls="reject", meaning="Discriminated entity-matches source_key join to FEC candidates."),
        _rel("entity-matches-fec-committee", "entity-matches", ["source_key"], "/source/fec-committees-ref", ["committee_id"], source_when={"field": "source_system", "equals": "fec_committee"}, nulls="reject", meaning="Discriminated entity-matches source_key join to FEC committees."),
        _rel("entity-matches-lda-registrant", "entity-matches", ["source_key"], "/source/lda-registrants-ref", ["registrant_id"], source_when={"field": "source_system", "equals": "lda_registrant"}, nulls="reject", meaning="Discriminated entity-matches source_key join to Senate OPR LDA registrants."),
        _rel("entity-matches-lda-client", "entity-matches", ["source_key"], "/source/lda-clients-ref", ["client_id"], source_when={"field": "source_system", "equals": "lda_client"}, nulls="reject", meaning="Discriminated entity-matches source_key join to Senate OPR LDA clients."),
        _rel("entity-overrides-normalized-names", "entity-overrides", ["source_system", "source_key"], "/extracted/normalized-entity-names", ["source_system", "source_key"], nulls="reject", resolution="required", meaning="Every human override targets an extracted L2 source entity record."),
    ]

    l4_rels = [
        _rel("person-crosswalk-people", "person-crosswalk", ["person_id"], "/linked/people", ["person_id"], cardinality="one_to_one", nulls="reject", resolution="required", meaning="Each person crosswalk row projects one canonical linked/people entity."),
        _rel("organization-crosswalk-organizations", "organization-crosswalk", ["org_id"], "/linked/organizations", ["org_id"], cardinality="one_to_one", nulls="reject", resolution="required", meaning="Each organization crosswalk row projects one canonical linked/organizations entity."),
    ]

    l2_recipes = [
        {
            "id": f"{PROJECT_URN}:recipe:normalized-entity-names",
            "sql": "sql/normalized_entity_names.sql",
            "dialect": "datafusion",
            "inputs": {
                t["alias"].replace("-", "_"): f"/source/{t['alias']}"
                for t in l1_tables
            },
            "relationships": [],
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
            "resultDataset": "normalized-entity-names",
        }
    ]

    l4_recipes = [
        {
            "id": f"{PROJECT_URN}:recipe:person-crosswalk",
            "sql": "sql/person_crosswalk.sql",
            "dialect": "datafusion",
            "inputs": {
                "people": "/linked/people",
                "entity_identifiers": "/linked/entity-identifiers",
                "person_organization_affiliations": "/linked/person-organization-affiliations",
            },
            "relationships": [
                f"{PROJECT_URN}:relationship:entity-identifiers-person",
                f"{PROJECT_URN}:relationship:affiliations-person",
            ],
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
            "resultDataset": "person-crosswalk",
        },
        {
            "id": f"{PROJECT_URN}:recipe:organization-crosswalk",
            "sql": "sql/organization_crosswalk.sql",
            "dialect": "datafusion",
            "inputs": {
                "organizations": "/linked/organizations",
                "entity_identifiers": "/linked/entity-identifiers",
                "person_organization_affiliations": "/linked/person-organization-affiliations",
            },
            "relationships": [
                f"{PROJECT_URN}:relationship:entity-identifiers-org",
                f"{PROJECT_URN}:relationship:affiliations-org",
            ],
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
            "resultDataset": "organization-crosswalk",
        },
    ]

    return {
        "original": {
            "contract_file": "originals.odcs.json",
            "title": "SpicyEntities Raw Custody Originals (L0)",
            "purpose": "Content-addressed seed inputs and their provenance.",
            "product_type": "source-aligned",
            "tables": l0_tables,
            "input_ports": [],
            "relationships": l0_rels,
            "recipes": [],
        },
        "source": {
            "contract_file": "registries.odcs.json",
            "title": "SpicyEntities Publisher Authority Registries (L1)",
            "purpose": "Sample rows for legislative, judicial, agency, procurement, corporate, tax, healthcare, campaign finance, and lobbying registry joins.",
            "product_type": "source-aligned",
            "tables": l1_tables,
            "input_ports": [("originals", f"{PROJECT_URN}:original", "/original/originals")],
            "relationships": l1_rels,
            "recipes": [],
        },
        "extracted": {
            "contract_file": "extracted.odcs.json",
            "title": "SpicyEntities Deterministic Name Extractions (L2)",
            "purpose": "Rule-derived normalized entity names, honorifics, and legal corporate suffixes over L1 registries.",
            "product_type": "aggregate",
            "tables": l2_tables,
            "input_ports": [(t["alias"], f"{PROJECT_URN}:source", f"/source/{t['alias']}") for t in l1_tables],
            "relationships": l2_rels,
            "recipes": l2_recipes,
        },
        "linked": {
            "contract_file": "linked.odcs.json",
            "title": "SpicyEntities Canonical Entity Graph (L3)",
            "purpose": "Reconciled cross-stack people, organizations, affiliations, identifier index, match ledger, and human override evidence.",
            "product_type": "aggregate",
            "tables": l3_tables,
            "input_ports": [
                ("normalized-entity-names", f"{PROJECT_URN}:extracted", "/extracted/normalized-entity-names"),
                *((t["alias"], f"{PROJECT_URN}:source", f"/source/{t['alias']}") for t in l1_tables),
            ],
            "relationships": l3_rels,
            "recipes": [],
        },
        "answers": {
            "contract_file": "answers.odcs.json",
            "title": "SpicyEntities Cross-Domain Entity Crosswalks (L4)",
            "purpose": "Executable DataFusion SQL crosswalks for the identifiers represented in this example.",
            "product_type": "consumer-aligned",
            "tables": l4_tables,
            "input_ports": [
                ("people", f"{PROJECT_URN}:linked", "/linked/people"),
                ("organizations", f"{PROJECT_URN}:linked", "/linked/organizations"),
                ("entity-identifiers", f"{PROJECT_URN}:linked", "/linked/entity-identifiers"),
                ("person-organization-affiliations", f"{PROJECT_URN}:linked", "/linked/person-organization-affiliations"),
            ],
            "relationships": l4_rels,
            "recipes": l4_recipes,
        },
    }


def _seed_source_payloads() -> dict[str, tuple[str, list[dict[str, Any]]]]:
    """Complete fictional records keyed by registry system and dataset alias."""
    return {
        "bioguide": ("source/bioguide-members-ref", [
            {
                "bioguide_id": "X999991",
                "full_name": "Rep. Avery Example",
                "given_name": "Avery",
                "family_name": "Example",
                "honorific_prefix": "Rep.",
                "birth_year": 1940,
                "death_year": None,
                "latest_chamber": "house",
                "latest_state": "CA",
                "latest_party": "Democrat",
            },
            {
                "bioguide_id": "X999992",
                "full_name": "Sen. Morgan E. Example",
                "given_name": "Morgan",
                "family_name": "Example",
                "honorific_prefix": "Sen.",
                "birth_year": 1950,
                "death_year": None,
                "latest_chamber": "senate",
                "latest_state": "NY",
                "latest_party": "Democrat",
            },
        ]),
        "fjc": ("source/fjc-judges-ref", [
            {
                "fjc_nid": "999999991",
                "full_name": "Honorable Rowan Ellis Example Jr.",
                "given_name": "Rowan",
                "middle_name": "Ellis",
                "family_name": "Example",
                "suffix": "Jr.",
                "birth_year": 1955,
                "death_year": None,
                "primary_court_id": "scotus",
                "appointing_president": None,
                "commission_date": date(2005, 9, 29),
            },
            {
                "fjc_nid": "999999992",
                "full_name": "Honorable Quinn Lee Example",
                "given_name": "Quinn",
                "middle_name": "Lee",
                "family_name": "Example",
                "suffix": None,
                "birth_year": 1970,
                "death_year": None,
                "primary_court_id": "scotus",
                "appointing_president": None,
                "commission_date": date(2022, 6, 30),
            },
        ]),
        "sec": ("source/sec-issuers-ref", [
            {
                "cik": "9999999901",
                "company_name": "EXAMPLE MANUFACTURING COMPANY",
                "ticker": "XMPL",
                "sic_code": "3841",
                "ein": "999999901",
                "state_of_incorporation": "DE",
                "business_state": "MN",
                "country_code": "US",
            },
        ]),
        "irs_eo": ("source/irs-exempt-organizations-ref", [
            {
                "ein": "999999902",
                "organization_name": "EXAMPLE MEDICAL ASSOCIATION",
                "subsection_code": "06",
                "ruling_year": 1942,
                "city": "CHICAGO",
                "state": "IL",
                "ntee_code": "E11",
                "exempt_status": "01",
            },
        ]),
        "nppes": ("source/nppes-providers-ref", [
            {
                "npi": "1999999919",
                "entity_type_code": "1",
                "provider_name": "Dr. Sage Taylor Example",
                "given_name": "Sage",
                "family_name": "Example",
                "credential_text": "M.D., M.P.H.",
                "practice_state": "MA",
                "practice_country": "US",
                "enumeration_date": date(2006, 8, 12),
            },
        ]),
        "fec_candidate": ("source/fec-candidates-ref", [
            {
                "candidate_id": "H8CA99991",
                "candidate_name": "EXAMPLE, AVERY",
                "office": "H",
                "state": "CA",
                "district": "11",
                "party_affiliation": "DEM",
                "principal_committee_id": "C99999991",
                "election_year": 2024,
            },
            {
                "candidate_id": "S8NY99992",
                "candidate_name": "EXAMPLE, MORGAN E.",
                "office": "S",
                "state": "NY",
                "district": None,
                "party_affiliation": "DEM",
                "principal_committee_id": "C99999992",
                "election_year": 2028,
            },
        ]),
        "fec_committee": ("source/fec-committees-ref", [
            {
                "committee_id": "C99999991",
                "committee_name": "AVERY EXAMPLE FOR CONGRESS",
                "committee_type": "H",
                "designation": "P",
                "organization_type": None,
                "connected_organization_name": None,
                "treasurer_name": "EXAMPLE, CAMPAIGN TREASURER",
                "state": "CA",
            },
            {
                "committee_id": "C99999992",
                "committee_name": "FRIENDS OF MORGAN EXAMPLE",
                "committee_type": "S",
                "designation": "P",
                "organization_type": None,
                "connected_organization_name": None,
                "treasurer_name": "EXAMPLE, SENATE CAMPAIGN TREASURER",
                "state": "NY",
            },
            {
                "committee_id": "C99999993",
                "committee_name": "EXAMPLE MEDICAL ASSOCIATION POLITICAL ACTION COMMITTEE",
                "committee_type": "Q",
                "designation": "B",
                "organization_type": "M",
                "connected_organization_name": "EXAMPLE MEDICAL ASSOCIATION",
                "treasurer_name": "EXAMPLE, PAC TREASURER",
                "state": "DC",
            },
        ]),
        "lda_registrant": ("source/lda-registrants-ref", [
            {
                "registrant_id": "999999901",
                "registrant_name": "Example Medical Association",
                "description": "National physicians professional association",
                "address_state": "DC",
                "country": "US",
                "contact_name": "Example Association Contact",
            },
            {
                "registrant_id": "999999902",
                "registrant_name": "Example Manufacturing Company",
                "description": "Diversified manufacturing and healthcare technology company",
                "address_state": "MN",
                "country": "US",
                "contact_name": "Federal Government Affairs",
            },
        ]),
        "lda_client": ("source/lda-clients-ref", [
            {
                "client_id": "999999903",
                "client_name": "Example Medical Association",
                "registrant_id": "999999901",
                "general_description": "Healthcare and physician representation",
                "client_state": "IL",
                "client_country": "US",
                "is_government_entity": False,
            },
            {
                "client_id": "999999904",
                "client_name": "Example Manufacturing Company",
                "registrant_id": "999999902",
                "general_description": "Industrial, safety, and healthcare manufacturing",
                "client_state": "MN",
                "client_country": "US",
                "is_government_entity": False,
            },
        ]),
    }


def _agency_rows(
    agencies: Sequence[Mapping[str, Any]], source_sha256: str
) -> list[dict[str, Any]]:
    slugs = {row["id"]: row["slug"] for row in agencies}
    return [
        {
            "agency_id": row["slug"],
            "fr_numeric_id": row["id"],
            "canonical_name": row["name"],
            "short_name": row["short_name"],
            "parent_agency_id": slugs[row["parent_id"]] if row["parent_id"] is not None else None,
            # The agency registry view records no eCFR slug for these agencies.
            "ecfr_slug": None,
            "source_sha256": source_sha256,
        }
        for row in agencies
    ]


def _seed_rows_by_dataset(
    sha_by_system: Mapping[str, str],
    agencies: Sequence[Mapping[str, Any]],
    sam_row: dict[str, Any],
) -> dict[str, list[dict[str, Any]]]:
    agency_rows = _agency_rows(agencies, sha_by_system["federal_agencies"])
    agency_org_ids = {
        row["agency_id"]: (
            # Preserve the existing organization key while correcting the publisher slug.
            "org:administration-for-children-and-families"
            if row["fr_numeric_id"] == 49 else f"org:{row['agency_id']}"
        )
        for row in agency_rows
    }
    return {
        "source/federal-agencies": agency_rows,
        "source/sam-entities-ref": [sam_row],
        "linked/people": [
            {
                "person_id": "person:avery-example",
                "canonical_name": "Avery Example",
                "normalized_name": "avery example",
                "bioguide_id": "X999991",
                "fjc_nid": None,
                "fec_candidate_id": "H8CA99991",
                "npi": None,
                "birth_year": 1940,
                "primary_role": "legislator",
            },
            {
                "person_id": "person:morgan-e-example",
                "canonical_name": "Morgan E. Example",
                "normalized_name": "morgan e example",
                "bioguide_id": "X999992",
                "fjc_nid": None,
                "fec_candidate_id": "S8NY99992",
                "npi": None,
                "birth_year": 1950,
                "primary_role": "legislator",
            },
            {
                "person_id": "person:rowan-ellis-example-jr",
                "canonical_name": "Rowan E. Example Jr.",
                "normalized_name": "rowan ellis example jr",
                "bioguide_id": None,
                "fjc_nid": "999999991",
                "fec_candidate_id": None,
                "npi": None,
                "birth_year": 1955,
                "primary_role": "judge",
            },
            {
                "person_id": "person:quinn-lee-example",
                "canonical_name": "Quinn Lee Example",
                "normalized_name": "quinn lee example",
                "bioguide_id": None,
                "fjc_nid": "999999992",
                "fec_candidate_id": None,
                "npi": None,
                "birth_year": 1970,
                "primary_role": "judge",
            },
            {
                "person_id": "person:sage-taylor-example",
                "canonical_name": "Sage T. Example",
                "normalized_name": "sage taylor example",
                "bioguide_id": None,
                "fjc_nid": None,
                "fec_candidate_id": None,
                "npi": "1999999919",
                "birth_year": 1969,
                "primary_role": "clinician",
            },
        ],
        "linked/organizations": [
            *(
                {
                    "org_id": agency_org_ids[row["agency_id"]],
                    "canonical_name": row["canonical_name"],
                    "org_kind": "federal_agency",
                    "parent_org_id": agency_org_ids.get(row["parent_agency_id"]),
                    "agency_id": row["agency_id"],
                    "country": "US",
                }
                for row in agency_rows
            ),
            {
                "org_id": "org:3m-company",
                "canonical_name": sam_row["legal_business_name"],
                "org_kind": "sam_registrant",
                "uei": sam_row["uei"],
            },
            {
                "org_id": "org:example-manufacturing",
                "canonical_name": "Example Manufacturing Company",
                "org_kind": "public_company",
                "sec_cik": "9999999901",
                "ein": "999999901",
                "lda_registrant_id": "999999902",
                "lda_client_id": "999999904",
                "state": "MN",
                "country": "US",
            },
            {
                "org_id": "org:example-medical-association",
                "canonical_name": "Example Medical Association",
                "org_kind": "nonprofit",
                "parent_org_id": None,
                "agency_id": None,
                "agency_code": None,
                "ein": "999999902",
                "sec_cik": None,
                "fec_committee_id": None,
                "lda_registrant_id": "999999901",
                "lda_client_id": "999999903",
                "state": "IL",
                "country": "US",
            },
            {
                "org_id": "org:example-medical-association-pac",
                "canonical_name": "EXAMPLE MEDICAL ASSOCIATION POLITICAL ACTION COMMITTEE",
                "org_kind": "pac",
                "connected_sponsor_org_id": "org:example-medical-association",
                "fec_committee_id": "C99999993",
                "country": "US",
            },
            {
                "org_id": "org:avery-example-for-congress",
                "canonical_name": "Avery Example for Congress",
                "org_kind": "pac",
                "parent_org_id": None,
                "agency_id": None,
                "agency_code": None,
                "uei": None,
                "ein": None,
                "sec_cik": None,
                "fec_committee_id": "C99999991",
                "lda_registrant_id": None,
                "lda_client_id": None,
                "state": "CA",
                "country": "US",
            },
            {
                "org_id": "org:friends-of-morgan-example",
                "canonical_name": "Friends of Morgan Example",
                "org_kind": "pac",
                "parent_org_id": None,
                "agency_id": None,
                "agency_code": None,
                "uei": None,
                "ein": None,
                "sec_cik": None,
                "fec_committee_id": "C99999992",
                "lda_registrant_id": None,
                "lda_client_id": None,
                "state": "NY",
                "country": "US",
            },
        ],
        "linked/person-organization-affiliations": [
            {
                "person_id": "person:avery-example",
                "org_id": "org:avery-example-for-congress",
                "role_kind": "principal_campaign_committee",
                "start_date": date(1987, 6, 2),
                "end_date": None,
                "title": "Candidate",
                "source_system": "fec_candidate",
            },
            {
                "person_id": "person:morgan-e-example",
                "org_id": "org:friends-of-morgan-example",
                "role_kind": "principal_campaign_committee",
                "start_date": date(1998, 1, 1),
                "end_date": None,
                "title": "Candidate",
                "source_system": "fec_candidate",
            },
            {
                "person_id": "person:sage-taylor-example",
                "org_id": "org:example-medical-association",
                "role_kind": "clinical_advisory",
                "start_date": date(2021, 1, 20),
                "end_date": date(2023, 6, 30),
                "title": "Clinical Adviser",
                "source_system": "nppes",
            },
        ],
        "linked/entity-identifiers": [
            *(
                {
                    "entity_kind": "organization",
                    "source_system": "federal_agencies",
                    "source_identifier": slug,
                    "org_id": org_id,
                    "is_primary": True,
                }
                for slug, org_id in agency_org_ids.items()
            ),
            {"entity_kind": "person", "source_system": "bioguide", "source_identifier": "X999991", "person_id": "person:avery-example", "org_id": None, "is_primary": True},
            {"entity_kind": "person", "source_system": "fec_candidate", "source_identifier": "H8CA99991", "person_id": "person:avery-example", "org_id": None, "is_primary": True},
            {"entity_kind": "person", "source_system": "bioguide", "source_identifier": "X999992", "person_id": "person:morgan-e-example", "org_id": None, "is_primary": True},
            {"entity_kind": "person", "source_system": "fec_candidate", "source_identifier": "S8NY99992", "person_id": "person:morgan-e-example", "org_id": None, "is_primary": True},
            {"entity_kind": "person", "source_system": "fjc", "source_identifier": "999999991", "person_id": "person:rowan-ellis-example-jr", "org_id": None, "is_primary": True},
            {"entity_kind": "person", "source_system": "fjc", "source_identifier": "999999992", "person_id": "person:quinn-lee-example", "org_id": None, "is_primary": True},
            {"entity_kind": "person", "source_system": "nppes", "source_identifier": "1999999919", "person_id": "person:sage-taylor-example", "org_id": None, "is_primary": True},
            {"entity_kind": "organization", "source_system": "sam", "source_identifier": sam_row["uei"], "person_id": None, "org_id": "org:3m-company", "is_primary": True},
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": "9999999901", "person_id": None, "org_id": "org:example-manufacturing", "is_primary": True},
            {"entity_kind": "organization", "source_system": "irs_ein", "source_identifier": "999999901", "person_id": None, "org_id": "org:example-manufacturing", "is_primary": True},
            {"entity_kind": "organization", "source_system": "lda_registrant", "source_identifier": "999999902", "person_id": None, "org_id": "org:example-manufacturing", "is_primary": True},
            {"entity_kind": "organization", "source_system": "lda_client", "source_identifier": "999999904", "person_id": None, "org_id": "org:example-manufacturing", "is_primary": True},
            {"entity_kind": "organization", "source_system": "irs_eo", "source_identifier": "999999902", "person_id": None, "org_id": "org:example-medical-association", "is_primary": True},
            {"entity_kind": "organization", "source_system": "fec_committee", "source_identifier": "C99999993", "person_id": None, "org_id": "org:example-medical-association-pac", "is_primary": True},
            {"entity_kind": "organization", "source_system": "lda_registrant", "source_identifier": "999999901", "person_id": None, "org_id": "org:example-medical-association", "is_primary": True},
            {"entity_kind": "organization", "source_system": "lda_client", "source_identifier": "999999903", "person_id": None, "org_id": "org:example-medical-association", "is_primary": True},
            {"entity_kind": "organization", "source_system": "fec_committee", "source_identifier": "C99999991", "person_id": None, "org_id": "org:avery-example-for-congress", "is_primary": True},
            {"entity_kind": "organization", "source_system": "fec_committee", "source_identifier": "C99999992", "person_id": None, "org_id": "org:friends-of-morgan-example", "is_primary": True},
        ],
        "linked/entity-overrides": [],
        "linked/entity-matches": [
            {"match_id": "m-irs-999999902", "entity_id": "org:example-medical-association", "entity_kind": "organization", "source_system": "irs_eo", "source_key": "999999902", "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
            {"match_id": "m-bio-X999991", "entity_id": "person:avery-example", "entity_kind": "person", "source_system": "bioguide", "source_key": "X999991", "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
            {"match_id": "m-fec-H8CA99991", "entity_id": "person:avery-example", "entity_kind": "person", "source_system": "fec_candidate", "source_key": "H8CA99991", "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
            {"match_id": "m-bio-X999992", "entity_id": "person:morgan-e-example", "entity_kind": "person", "source_system": "bioguide", "source_key": "X999992", "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
            {"match_id": "m-fec-S8NY99992", "entity_id": "person:morgan-e-example", "entity_kind": "person", "source_system": "fec_candidate", "source_key": "S8NY99992", "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
            {"match_id": "m-fjc-999999991", "entity_id": "person:rowan-ellis-example-jr", "entity_kind": "person", "source_system": "fjc", "source_key": "999999991", "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
            {"match_id": "m-fjc-999999992", "entity_id": "person:quinn-lee-example", "entity_kind": "person", "source_system": "fjc", "source_key": "999999992", "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
            {"match_id": "m-npi-1999999919", "entity_id": "person:sage-taylor-example", "entity_kind": "person", "source_system": "nppes", "source_key": "1999999919", "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
            {"match_id": f'm-sam-{sam_row["uei"]}', "entity_id": "org:3m-company", "entity_kind": "organization", "source_system": "sam", "source_key": sam_row["uei"], "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
            {"match_id": "m-sec-9999999901", "entity_id": "org:example-manufacturing", "entity_kind": "organization", "source_system": "sec", "source_key": "9999999901", "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
            {"match_id": "m-fec-C99999993", "entity_id": "org:example-medical-association-pac", "entity_kind": "organization", "source_system": "fec_committee", "source_key": "C99999993", "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None},
        ],
    }
