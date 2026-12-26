"""Layer declarations and illustrative seed rows for local catalog qualification."""

from __future__ import annotations

import json

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from spicyentities import agency_sam, hearing_representation
from spicyentities.guards import (
    ASSERTION_BASES,
    AUDIENCES,
    DIRECT_ANCHOR_EVIDENCE_GRADE,
    DIRECT_ANCHOR_METHOD_VERSION,
    DISCRIMINATED_SOURCES,
    EPISODE_DATE_PRECISIONS,
    EPISODE_END_KINDS,
    EVIDENCE_GRADES,
    EVIDENCE_GRADE_RANK,
    evidence_locator_description,
    JUDGEMENTS,
    LABEL_KINDS,
    LIFECYCLE_EVENT_KINDS,
    MATCH_IDENTIFIER_SYSTEMS,
    MENTION_IDENTIFIER_PATTERN,
    MENTION_SYSTEMS,
    METHOD_VERSION_PATTERN,
    PERSON_PRIMARY_ROLES,
    REDIRECT_REASONS,
    RELATIONSHIP_ASSERTERS,
    RELATIONSHIP_ID_PATTERN,
    RELATIONSHIP_TYPES,
    STATUSES,
    SYSTEM_DEFINITIONS,
    SYSTEM_KINDS,
    RESOLUTION_STATUSES,
    SYSTEM_SOURCES,
    TIME_SCOPED_SYSTEMS,
    VALIDITY_BASES,
    WITNESS_REVISION_HOLDS,
    anchor_recovery_systems,
    confidence_for_grade,
    crosswalk_agreement_rules,
    entity_resolution_guards,
    judgement_id,
    relationship_episodes_guards,
    relationship_guards,
    relationship_id,
    relationship_key,
    witness_guards,
)
from spicyentities import comment_organizations
from spicyentities.agencies import AgencyView, agency_records, load_agency_view
from spicyentities.bundles import Pins, load_pins
from spicyentities.discovery import profile_recipes
from spicyentities.landing import _pattern, landed
from spicyentities.landing_people import (
    PeopleLanding,
    _PRE_ENTITIES_SCHEMA,
    _PRE_IDENTIFIERS_SCHEMA,
    _PRE_LABELS_SCHEMA,
    _PRE_NAMES_SCHEMA,
    _enforce_schema,
    empty_people_landing,
    materialize_people_bulk,
)
from spicyentities.landing_registrants import BULK_SYSTEMS, RegistrantLanding, landed_registrants
from spicyentities.ledger import EntityClaim, Ledger, load_ledger
from spicyentities.names import NAME_RULE
from spicyentities.rulings import SETTLED_RECORDS, rule_queue
from spicyentities.relationships import (
    apply_relationship_audience_policy,
    committee_era_corroboration,
    committee_mention_judgements,
    landed_insiders,
    landed_relationships,
    landed_ultimate_parents,
    mention_proposals,
    rule_name_matches,
)
from spicyentities.witnesses import EXPECTED as WITNESS_EXPECTED
from spicyentities.witnesses import landed_witnesses


class BulkRows(list):
    """Python rows (which failure cases mutate) plus a column-wise bulk the writer appends (ss-9vzn).

    `sources` names the pinned bundle digests the bulk derives from, for provenance.
    """

    def __init__(self, rows: Sequence[dict[str, Any]] = (), bulk: pa.Table | None = None,
                 sources: frozenset[str] = frozenset()) -> None:
        super().__init__(rows)
        self.bulk = bulk
        self.sources = sources

PROJECT_URN = "urn:spicyentities"


# The answers recipes take the release's effective date as $as_of (ISO date).
AS_OF_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {"as_of": {"type": "string", "format": "date"}},
    "required": ["as_of"],
    "additionalProperties": False,
}
# Episode materialization also takes $event_cutoff_date (ISO date) for hearing placeholder cutoff checks.
EPISODE_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {
        "as_of": {"type": "string", "format": "date"},
        "event_cutoff_date": {"type": "string", "format": "date"},
    },
    "required": ["as_of", "event_cutoff_date"],
    "additionalProperties": False,
}

# Crosswalk columns projected from linked/entity-identifiers, by identifier system.
PERSON_PROJECTIONS: dict[str, str] = {
    "bioguide_id": "bioguide",
    "fjc_nid": "fjc",
    "courtlistener_person_id": "courtlistener_person",
    "scdb_justice_id": "scdb_justice",
    "fec_candidate_id": "fec_candidate",
    "npi": "nppes",
    "icpsr_id": "icpsr",
    "ct_witness_appearance_key": "ct_witness_appearance",
    "lda_lobbyist_id": "lda_lobbyist",
    "sec_person_cik": "sec_person",
    "ocd_person_id": "ocd_person",
    "wikidata_id": "wikidata",
    "senate_nomination_id": "senate_nomination",
    "opm_plum_appointee_id": "opm_plum_appointee",
}
ORGANIZATION_PROJECTIONS: dict[str, str] = {
    "agency_id": "federal_agencies",
    "agency_code": "regulations_gov_agency",
    "uei": "sam",
    "ein": "ein",
    "sec_cik": "sec",
    "fec_committee_id": "fec_committee",
    "lda_registrant_id": "lda_registrant",
    "lda_client_id": "lda_client",
    "state_charter_id": "state_charter",
    "fcc_frn": "fcc_frn",
    "lei": "lei",
    "cms_pac_id": "cms_pac_id",
    "gleif_ra_entity": "gleif_ra_entity",
    "cms_ccn": "cms_ccn",
    "sec_crd": "sec_crd",
    "sec_adv_file": "sec_adv_file",
    "org_npi": "npi",
    "bic": "bic",
    "dotgov_domain": "dotgov_domain",
    "ofac_uid": "ofac_uid",
    "ipeds_unitid": "ipeds_unitid",
    "opeid": "opeid",
    "fara_reg": "fara_reg",
    "ror_id": "ror",
    "fdic_cert": "fdic_cert",
    "ocd_organization_id": "ocd_organization",
    "epa_tri_facility_id": "epa_tri_facility",
    "epa_frs_id": "epa_frs",
    "mic": "mic",
}


def _col(
    name: str,
    logical_type: str,
    description: str,
    *,
    required: bool = False,
    pk_pos: int | None = None,
    defn: str | None = None,
    pattern: str | None = None,
    items_type: str | None = None,
    items_required: bool = False,
) -> dict[str, Any]:
    phys_map = {
        "string": "VARCHAR",
        "integer": "BIGINT",
        "number": "DOUBLE",
        "boolean": "BOOLEAN",
        "date": "DATE",
        "timestamp": "TIMESTAMP WITH TIME ZONE",
    }
    if logical_type == "array":
        if items_type is None or items_type not in phys_map:
            raise ValueError(f"Array column {name!r} requires a valid items_type, got {items_type!r}")
        physical_type = f"{phys_map[items_type]}[]"
    else:
        physical_type = phys_map[logical_type]
    prop: dict[str, Any] = {
        "name": name,
        "logicalType": logical_type,
        "physicalType": physical_type,
        "description": description,
    }
    if logical_type == "array":
        assert items_type is not None
        prop["items"] = {
            "logicalType": items_type,
            "physicalType": phys_map[items_type],
            **({"required": True} if items_required else {}),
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


_WITNESS_KEY = "ct-witness-appearance-key"
_INTERNAL_COL = ("audience", "string", "Publication tier: always internal_evidence_only (imported source rows; the ratified links publish through linked/ and answers/ under owner-witness-publication@2026-12-06; guard:witness-publication-ratified-only).")


def _witness_tables(sha_col: dict[str, Any]) -> list[dict[str, Any]]:
    """Witness bridge S1 (plans/witness-s1.md T4; witnesses.py): the imported decisions and the pinned CT rows they
    join. spicy-regs' 28 published columns stay verbatim and as published (VARCHAR); every row is internal."""
    s = "string"
    published = [
        _col("event_ordinal", "integer", "Position of the event in spicy-regs' hash-chained log (0 first).", required=True),
        _col("event_id", s, "spicy-regs event id: sha256: over the canonical event JSON without it.", pk_pos=1, pattern=r"^sha256:[0-9a-f]{64}$"),
        _col("previous_event_id", s, "event_id of the prior event; null for the first (the hash chain)."),
        _col("policy_version", s, "spicy-regs policy version, as published (person-identity-review/1).", required=True),
        _col("rule", s, "spicy-regs matching rule, as published (person-identity-review/1; method_version columns elsewhere carry spicy-regs-person-identity-review@1).", required=True),
        _col("decision", s, "accepted, rejected or revoked, as published.", required=True),
        _col("candidate_id", s, "spicy-regs candidate id, lda_witness:<witness_key>:<external id>.", required=True),
        _col("candidate_digest", s, "sha256: over the candidate's seven content fields (spicy-regs PERSON_DIGEST_FIELDS).", required=True),
        _col("witness_key", s, "CT witness_key the decision names, as published (an appearance, never a person).", required=True, defn=_WITNESS_KEY),
        _col("external_native_id", s, "LDA lobbyist the decision names, lda_lobbyist:<id>.", required=True),
        _col("relation", s, "Relation asserted (same_person).", required=True),
        _col("role", s, "spicy-regs pair role (witness_appearance_lobbyist).", required=True),
        _col("stated_name", s, "Witness name as the hearing record prints it.", required=True),
        _col("stated_org", s, "Witness organization as the hearing record prints it.", required=True),
        _col("body_sha256", s, "sha256: of the CT record body the witness row comes from.", required=True),
        _col("page_or_offset", s, "Locator of the witness inside that record.", required=True),
        _col("quoted_span", s, "The span spicy-regs quotes as evidence.", required=True),
        _col("release_id", s, "CT release the rule ran on."),
        _col("source_generation_digest", s, "spicy-regs lobbying generation the rule ran on."),
        _col("reviewer", s, "Reviewer spicy-regs records (a model audit: blind-neon-review-v2).", required=True),
        _col("decided_at", s, "Decision time as published (ISO 8601 text).", required=True),
        _col("reason", s, "Reason text as published.", required=True),
        _col("valid_from", s, "Validity start as published; null in every row (an upstream defect carried verbatim, never synthesized)."),
        _col("valid_to", s, "Validity end as published; null in every row."),
        _col("validity_basis", s, "Validity basis text as published ('LDA None-None filing period ...').", required=True),
        _col("evidence_json", s, "The event's evidence list, canonical JSON.", required=True),
        _col("scope_json", s, "The event's scope, canonical JSON.", required=True),
        _col("event_json", s, "The whole event, canonical JSON: the hash chain's input.", required=True),
    ]
    return [
        _table(
            "identity-review-events",
            role="source_record",
            origin="third_party",
            granularity="One spicy-regs person-identity-review/1 decision event (hash-chained log), verbatim.",
            description="spicy-regs' identity_review decisions pairing a CT hearing appearance (witness_key) with an LDA lobbyist ID, imported as source rows with their rule versions and provenance intact (owner 2026-12-04; plans/witness-s1.md). The landing replays the chain and digests and refuses any mismatch. The owner ratified the rule (2026-12-05); its accepted pairs landed as positives on the people minted for them (identity-review-import rows closed; owner rulings 3 and 4). Internal only: the ratified links publish through linked/ and answers/.",
            properties=[
                *published,
                _col("source_artifact_digest", s, "spicy-regs publication artifact digest of the family generation (publication.v2).", required=True),
                _col("ct_release_pinned", s, "CT release the witness_key status is read against.", required=True),
                _col("witness_key_status", s, "witness_key in the pinned CT release: live, redirected (one hop: superseded_by or witness_key_map), ambiguous, unresolved or absent.", required=True),
                _col("witness_key_current", s, "Current witness_key (the key itself when live, its one-hop target when redirected); null otherwise. The witness join surface.", defn=_WITNESS_KEY),
                _col(*_INTERNAL_COL, required=True),
                sha_col,
            ],
        ),
        _table(
            "ct-witness-appearances",
            role="source_record",
            origin="third_party",
            granularity="One current CT hearing appearance an imported decision or quarantined pair names, in the pinned CT release.",
            description="The pinned CT release's witnesses rows for the appearances the witness import names, projected to keys and occasion only (no names, positions or biography text). person_key is CT's person grouping, a display column: never a join key for a cross-source decision.",
            properties=[
                _col("witness_key", s, "CT witness_key (live in the pinned release).", pk_pos=1, defn=_WITNESS_KEY),
                _col("person_key", s, "CT person_key of the appearance (display only)."),
                _col("occasion", s, "CT occasion (meeting:<event_id>, package:<id>, page:<url key>)."),
                _col("source", s, "CT source the row comes from (mods, congress_gov, house_xml, senate_page)."),
                _col("event_id", "integer", "CT meeting event_id when the occasion is a meeting."),
                _col(*_INTERNAL_COL, required=True),
                sha_col,
            ],
        ),
        _table(
            "ct-meetings",
            role="source_record",
            origin="third_party",
            granularity="One CT meeting an imported appearance names, in the pinned CT release.",
            description="Chamber of each CT meeting the witness import reaches. A meeting is (chamber, event_id); congress.gov eventId equals docs.house.gov EventID for the House only (REF-085, WIT-PRE), and joint-hearing co-hosts come from docs.house.gov.",
            properties=[
                _col("event_id", "integer", "CT meeting event_id.", pk_pos=1),
                _col("chamber", s, "house or senate.", required=True),
                sha_col,
            ],
        ),
        _table(
            "witness-public-mint-admissions",
            role="source_record",
            origin="third_party",
            granularity="One corroborated public-official (Tier 2C), repeat/bio-corroborated (Tier 2D), or bio-expansion / verified 3B-A disclosure (Tier 3B) congressional hearing witness anchor admitted under owner-witness-publication@2026-12-08-v3.",
            description="Internal admission evidence table backing Wave 2B (witness-public-mint@v1) and Wave 3 (witness-bio-expansion@v1) corroborated hearing witness minting under owner-witness-publication@2026-12-08-v3. Feeds guard:witness-publication-ratified-only and guard:no-person-key-as-witness-key so single-appearance public-official and verified 3B-A disclosure witnesses publish fail-closed without synthetic self-judgements while uncorroborated private witnesses and quarantined appearances stay strictly internal_evidence_only.",
            properties=[
                _col("anchor_witness_key", s, "Primary CT witness_key anchor of the admitted hearing_witness entity (never a CT person_key).", pk_pos=1, defn=_WITNESS_KEY),
                _col("admission_tier", s, "Corroborated admission tier (tier_2c_public_official, tier_2d_repeat_witness, tier_2d_bio_corroborated, tier_3b_bio_hmac_repeat, or tier_3b_bio_3ba_disclosure).", required=True),
                _col("admission_basis", s, "Deterministic non-PII admission evidence basis (e.g. ct_org_kind:..., witness_type:..., military_rank, repeat_hearings:N, bio_corroborated, bio_hmac_repeat:..., verified_3ba_disclosure:...).", required=True),
                _col("appearance_count", "integer", "Count of active CT hearing appearances in the admitted cluster.", required=True),
                _col("distinct_hearing_count", "integer", "Count of distinct active CT hearings in the admitted cluster.", required=True),
                _col("ct_org_kind", s, "CT witness organization kind when present (nullable)."),
                _col("primary_role", s, "Primary civic role of the admitted person (always hearing_witness).", required=True),
                _col("method_version", s, "Admission method version (witness-public-mint@v1 or witness-bio-expansion@v1).", required=True, pattern=METHOD_VERSION_PATTERN),
                _col("actor", s, "Admission actor (witness-public-mint@v1 or witness-bio-expansion@v1).", required=True),
                _col("ruling", s, "Owner publication ruling authorizing admission (always owner-witness-publication@2026-12-08-v3).", required=True),
                _col("audience", s, "Publication tier: always internal_evidence_only (internal admission evidence; never published in public exports or DDK sidecars).", required=True),
                _col("locator", s, "Record locator in the pinned CT release witnesses table.", required=True),
                sha_col,
            ],
        ),
    ]


def _witness_answer_table() -> dict[str, Any]:
    s = "string"
    table = _table(
        "witness-appearance-decisions",
        role="application",
        origin="rule",
        granularity="One imported identity_review decision on its current CT appearance and meeting.",
        description="The witness_key join surface (plans/witness-s1.md T4): each spicy-regs decision, its witness_key's status and current key in the pinned CT release, the appearance's occasion and meeting chamber, the House EventID docs.house.gov shares, and the review-queue row it waits in. Source identifiers only; ct_person_key_display is never a join key. Carries the witness guards. A row is publishable when its pair's current owner-ratified positive is (owner-witness-publication@2026-12-06); every other row is internal.",
        properties=[
            _col("decision_event_id", s, "spicy-regs event_id (source/identity-review-events).", pk_pos=1),
            _col("as_of", "date", "Release effective date. The decisions' validity is unbounded upstream (null), so it filters nothing.", required=True),
            _col("decision", s, "accepted, rejected or revoked.", required=True),
            _col("rule", s, "spicy-regs rule, as published.", required=True),
            _col("witness_key", s, "CT witness_key as the decision names it.", required=True, defn=_WITNESS_KEY),
            _col("witness_key_status", s, "Status in the pinned CT release.", required=True),
            _col("witness_key_current", s, "Current witness_key (one hop); null unless live or redirected.", defn=_WITNESS_KEY),
            _col("lda_lobbyist_id", s, "LDA lobbyist ID (the lda_lobbyist system's value).", required=True),
            _col("occasion", s, "CT occasion of the current appearance."),
            _col("appearance_source", s, "CT source of the current appearance."),
            _col("meeting_event_id", "integer", "CT meeting event_id of the appearance."),
            _col("chamber", s, "Meeting chamber (house or senate)."),
            _col("house_event_id", "integer", "docs.house.gov EventID: the meeting event_id when the chamber is the House (Senate ids are a separate range)."),
            _col("ct_person_key_display", s, "CT person_key, for display only; never a join key."),
            _col("queue_id", s, "The linked/review-queue row the accepted decision waits in."),
            _col("disposition", s, "That row's disposition."),
            _col("ruling", s, "That row's ruling."),
            _col("audience", s, "Publication tier: the audience of the pair's current positive (publishable for a ratified link no quarantined pair touches, owner-witness-publication@2026-12-06); internal_evidence_only otherwise.", required=True),
        ],
    )
    table["odcs"]["quality"] = witness_guards(WITNESS_EXPECTED["events"], WITNESS_EXPECTED["quarantined"])
    return table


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
                _col("fetched_at", "timestamp", "UTC timestamp recorded by a fetch receipt, when available; null for an input never fetched (a constructed fixture, an owner adjudication file, whose adjudication time is the source's observed date and original/originals.first_seen_at)."),
            ],
        ),
    ]

    l1_tables = [
        _table(
            "bioguide-members-ref",
            role="source_record",
            origin="third_party",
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
            origin="third_party",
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
            granularity="One federal department, independent agency, or sub-tier unit on the Federal Register agency roster.",
            description="All Federal Register agencies of RefSpec's Agency Registry View with identifiers, bridged roster identifiers and parent links.",
            properties=[
                _col("agency_id", "string", "Canonical Federal Register agency slug.", pk_pos=1, pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$"),
                _col("fr_numeric_id", "integer", "Federal Register API numeric agency identifier.", required=True),
                _col("canonical_name", "string", "Official published agency name.", required=True),
                _col("short_name", "string", "Federal Register roster short name."),
                _col("parent_agency_id", "string", "Parent agency_id slug in the federal hierarchy.", pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$"),
                _col("treasury_cgac", "string", "Three-digit Treasury Common Governmentwide Accounting Classification code. Null since seed-v14: CGAC is a department-level attribute, never stored bare or as a merge key; source/agency-fiscal-codes carries it as a namespaced URN.", pattern=r"^\d{3}$"),
                _col("sam_fhorg_id", "string", "SAM.gov Federal Hierarchy fhorgid, when the registry view bridges exactly one Federal Hierarchy record to the agency.", pattern=r"^[1-9]\d{5,9}$"),
                _col("fpds_agency_code", "string", "FPDS / SAM 4-character awarding agency/office code, when the agency's bridged Federal Hierarchy record carries exactly one. A typed single-family column: the native code its definition's grammar requires; source/agency-fiscal-codes keeps the namespaced URN.", pattern=r"^[0-9A-Z]{2,6}$"),
                _col("agency_code", "string", "Regulations.gov agency code the registry view records as reviewed for this agency, when it records one.", defn="regulations-gov-agency-code"),
                _col("successor_agency_id", "string", "agency_id of the agency's rename successor (a one-to-one REF-072 event with no partial functions that the owner did not rule an absorption), dated by that event; merges, splits and transfers are lifecycle events.", pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$"),
                _col("ecfr_slug", "string", "eCFR agency slug, when the registry view bridges exactly one eCFR agency to the agency."),
                _col("status", "string", "Operational status (ACTIVE or INACTIVE), when known. INACTIVE marks an agency that ended in a dated REF-072 rename, merge, split or transfer the seed applies, or in a RefSpec agency-history termination fact; an open succession (agencies.OPEN_SUCCESSIONS) leaves it null."),
                _col("start_date", "date", "Statutory establishment or reorganization start date. Filled only from a REF-072 rename (successor_id) succession that results in this agency; receiving another agency's functions in a merge, split or transfer does not start an agency."),
                _col("end_date", "date", "Termination or succession end date when inactive: the date of the REF-072 succession event or of the RefSpec agency-history termination fact that ended the agency."),
                sha_col,
            ],
        ),
        _table(
            "sam-entities-ref",
            role="source_record",
            origin="third_party",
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
            origin="third_party",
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
            origin="third_party",
            granularity="One tax-exempt organization in the IRS Exempt Organizations Business Master File.",
            description="IRS EO BMF roster keyed by 9-digit EIN: one complete dated snapshot of the regional extract "
                        "(bundles/irs-eo-bmf.pin.json), beside the constructed example the seed entities cite. A row is a "
                        "source record as of its snapshot_date; it issues no entity ID, and historical names come from "
                        "dated returns, not from this roster.",
            properties=[
                _col("ein", "string", "Nine-digit IRS Employer Identification Number.", pk_pos=1, defn="ein"),
                _col("organization_name", "string", "Official exempt organization name on file with IRS.", required=True),
                _col("subsection_code", "string", "Internal Revenue Code 501(c) subsection code.", required=True),
                _col("ruling_year", "integer", "Four-digit IRS exemption ruling year; null where the IRS prints none."),
                _col("city", "string", "Mailing address city; the country name where the record has no state."),
                _col("state", "string", "Two-letter state, territory or military post code; null for an international record."),
                _col("zip_code", "string", "Mailing ZIP code as printed (ZIP+4); 00000-0000 for an international record."),
                _col("ntee_code", "string", "National Taxonomy of Exempt Entities classification code."),
                _col("exempt_status", "string", "IRS exempt status code.", required=True),
                _col("group_exemption_number", "string", "IRS group exemption number; null for an organization outside any group ruling. Subordinates of one group ruling often carry the central organization's name, so a name shared across EINs is not one organization."),
                _col("affiliation_code", "string", "IRS affiliation code: 3 independent, 1 and 6 and 8 central, 2 and 7 intermediate, 9 subordinate in a group ruling, 0 not applicable."),
                _col("snapshot_date", "date", "IRS posting date of the roster snapshot the row was read from; null for the constructed example."),
                _col("source_locator", "string", "The regional file URL and line of the original record (url#L<line>); null for the constructed example."),
                sha_col,
            ],
        ),
        _table(
            "nppes-providers-ref",
            role="source_record",
            origin="third_party",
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
            origin="third_party",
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
            origin="third_party",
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
            origin="third_party",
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
            origin="third_party",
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
        _table(
            "bundle-identifier-claims",
            role="source_record",
            origin="third_party",
            granularity="One identifier value one acquisition bundle asserts, on the record that carries it.",
            description="Identifier claims from the digest-pinned Phase 2 acquisition bundles (bundles/phase2.pin.json), in the canonical system spelling with the verbatim value kept. Every claim is here, landed or not; linked/entity-identifiers holds what landed and linked/review-queue what was held.",
            properties=[
                _col("claim_id", "string", "clm- and the first 16 hex of SHA-256 over the claim's bundle file, locator, system and value.", pk_pos=1, pattern=r"^clm-[0-9a-f]{16}$"),
                _col("source_system", "string", f"Canonical identifier system, one of {', '.join(SYSTEM_DEFINITIONS)}.", required=True),
                _col("source_identifier", "string", "Value normalized per the system's RefSpec definition (ballotpedia titles take spaces; percent-escapes decode).", required=True),
                _col("raw_value", "string", "The value exactly as the bundle carries it.", required=True),
                _col("entity_kind", "string", "Entity kind the claim is about ('person' or 'organization').", required=True),
                _col("holder_system", "string", "System of the record the claim sits on, when it is not the record's own key."),
                _col("holder_identifier", "string", "Key of the record the claim sits on, when it is not the record's own key."),
                _col("claim_source", "string", "Upstream release that asserts the claim, as method@version.", required=True),
                _col("upstream_status", "string", "Upstream status of the claim or its record when not plainly current (deprecated rank, withdrawn, inactive, grammar misfit)."),
                _col("valid_from", "date", "First date the source shows the value on the record, when it dates it."),
                _col("valid_through", "date", "Last date the source shows the value on the record, when it has ended."),
                _col("locator", "string", "Record locator in the upstream capture (file:line, record ordinal, statement GUID).", required=True),
                sha_col,
            ],
        ),
        _table(
            "irs527-ein-attributes",
            role="source_record",
            origin="third_party",
            granularity="One EIN filed on IRS Form 8871 by a political organization (section 527).",
            description="IRS 527 EINs from the digest-pinned P4 bundle (ADJUDICATION D7): a source attribute table, not identifiers. No 527 anchor system exists yet and EIN is never a merge key; EINs filed under several organization names (a sponsor and its committees, or renames) are flagged for the sponsor-pattern evidence.",
            properties=[
                _col("ein", "string", "Nine-digit EIN as filed.", pk_pos=1, defn="ein"),
                _col("org_name", "string", "The organization name P4 kept for the EIN (latest filing)."),
                _col("form8871_filings", "integer", "Form 8871 filings carrying the EIN."),
                _col("distinct_names", "integer", "Distinct organization names filed under the EIN."),
                _col("names", "string", "Every organization name filed under the EIN, joined by ' | '."),
                _col("shared_ein_multiple_names", "boolean", "Whether several organization names share the EIN (the sponsor pattern).", required=True),
                _col("locator", "string", "Record locator in the spicy-regs irs527_form8871 generation.", required=True),
                sha_col,
            ],
        ),
        _table(
            "agency-fiscal-codes",
            role="source_record",
            origin="third_party",
            granularity="One USAspending fiscal code RefSpec's Agency Registry View attaches to a Federal Hierarchy record.",
            description="The view's agencyRegistryFiscalCodes member (REF-083): FPDS agency codes (identifiers) and CGAC/FREC codes (attributes, never merge keys), every value a namespaced URN from REF-083's closed list. agency_id names the Federal Register agency when the view bridges the holder to one; only those FPDS codes are entity identifiers (fpds_agency).",
            properties=[
                _col("holder", "string", "Federal Hierarchy record IRI the code is attached to (urn:ref:federal-hierarchy-org:<id>).", pk_pos=1),
                _col("holder_publisher_name", "string", "The Federal Hierarchy record's published name."),
                _col("namespace", "string", "Code namespace: cgac, frec or fpds-agency-code.", required=True),
                _col("kind", "string", "identifier (FPDS) or attribute (CGAC, FREC; never a merge key).", required=True),
                _col("value", "string", "Namespaced URN, never a bare code (urn:ref:<namespace>:<code>).", pk_pos=2, pattern=r"^urn:ref:(cgac|frec|fpds-agency-code):[0-9A-Z]{3,4}$"),
                _col("agency_id", "string", "Federal Register agency slug the view bridges the holder to, when it bridges one.", pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$"),
                _col("source_release", "string", "USAspending code release the row comes from.", required=True),
                _col("row_locator", "string", "Row of the source release.", required=True),
                _col("attach_rule", "string", "How the code attached: exactSingle or levelDisambiguated (TOPTIER_FLAG).", required=True),
                sha_col,
            ],
        ),
        _table(
            "relationship-mentions",
            role="source_record",
            origin="third_party",
            granularity="One name a publisher wrote as a relationship endpoint, keyed by its mention key.",
            description="Name-only relationship endpoints (an FEC connected organization, an LDA affiliated or foreign entity, a committee code before committee entities land): observations, never anchors or merge keys. A mention resolves to an entity only through a current positive judgement whose other side the identifier index holds.",
            properties=[
                _col("mention_system", "string", f"Mention system, one of {', '.join(MENTION_SYSTEMS)}.", pk_pos=1),
                _col("mention_identifier", "string", "Mention key: the family and the first 16 hex of SHA-256 over the normalized text.", pk_pos=2, pattern=MENTION_IDENTIFIER_PATTERN),
                _col("mention_family", "string", "Publisher field the name comes from (fec-connected-org, lda-affiliated-org, lda-foreign-entity, house-committee-code).", required=True),
                _col("mention_text", "string", "The name as the publisher wrote it (one spelling of the normalized form).", required=True),
                _col("normalized_text", "string", "Normalized text the key hashes: lower case, punctuation to spaces, whitespace collapsed.", required=True),
                _col("rule_version", "string", "Normalization rule, as method@version.", required=True, pattern=METHOD_VERSION_PATTERN),
                _col("edge_count", "integer", "Relationship episodes naming this mention.", required=True),
                _col("locator", "string", "Evidence locator of one edge naming it.", required=True),
                sha_col,
            ],
        ),
        *_witness_tables(sha_col),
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

    status_col = _col("status", "string", f"Lifecycle status, one of {', '.join(STATUSES)}. Merged and duplicate entities answer through linked/entity-redirects; split successors are lifecycle events.", required=True)
    audience_col = _col("audience", "string", f"Publication tier, one of {', '.join(AUDIENCES)}. Public federal organization registries and public officials default to publishable; private individuals (unratified or quarantined witnesses, SEC reporting owners, commenters, clinicians), provisional sub-units, and constructed fixtures stay internal_evidence_only.", required=True)
    from spicyentities.history.catalog import COLUMNS as HISTORY_COLUMNS

    l3_tables = [
        _table(
            "organization-history", role="evidence", origin="rule",
            granularity="One source-specific group of observations on a local organization profile.",
            description="Private historical reports. Identifier-only links do not establish past ownership. "
                        "First and last reports do not imply continuity. The history manifest preserves exact episodes.",
            properties=[_col(name, typ, note, pk_pos=1 if name == "history_id" else None,
                             required=name not in {"display_value", "first_observed", "last_observed"},
                             defn="org-id" if name == "org_id" else None)
                        for name, typ, note in HISTORY_COLUMNS],
        ),
        _table(
            "people",
            role="derived",
            origin="rule",
            granularity="One person entity, keyed by an opaque ID issued once from the repository ledger.",
            description="Person spine. Identity joins go through linked/entity-identifiers; external identifier columns are answers-layer projections.",
            properties=[
                _col("person_id", "string", "Opaque person identifier (person:<16 hex>) issued once from ledger/entity-ids.jsonl; never name-derived, never reused.", pk_pos=1, defn="person-id"),
                _col("canonical_name", "string", "Display name; equals the entity's current canonical label.", required=True),
                _col("normalized_name", "string", "Normalized person name key. Not an identity key: same-name people stay distinct.", required=True),
                _col("birth_year", "integer", "Four-digit birth year when published in public authority records."),
                _col("primary_role", "string", f"Primary civic role, one of {', '.join(PERSON_PRIMARY_ROLES)}.", required=True),
                status_col,
                audience_col,
            ],
        ),
        _table(
            "organizations",
            role="derived",
            origin="rule",
            granularity="One organization entity, keyed by an opaque ID issued once from the repository ledger.",
            description="Organization spine. Identity joins go through linked/entity-identifiers; external identifier columns are answers-layer projections.",
            properties=[
                _col("org_id", "string", "Opaque organization identifier (org:<16 hex>) issued once from ledger/entity-ids.jsonl; never name-derived, never reused.", pk_pos=1, defn="org-id"),
                _col("canonical_name", "string", "Display name; equals the entity's current canonical label.", required=True),
                _col("org_kind", "string", "Organization classification (federal_agency, federal_agency_unit, federal_agency_registration, federal_government_registration, congressional_committee, court, sam_registrant, sec_registrant, public_company, nonprofit, pac, lobbying_firm, healthcare_organization, and the Phase 2 school and bank kinds).", required=True),
                _col("parent_org_id", "string", "Parent org_id in the federal or corporate hierarchy; acyclic.", defn="org-id"),
                _col("state", "string", "Two-letter state or jurisdiction code."),
                _col("country", "string", "Country code when known."),
                status_col,
                audience_col,
            ],
        ),
        _table(
            "entity-relationships",
            role="derived",
            origin="rule",
            granularity="One assertion episode of a standing relationship (role, membership, representation, sponsorship) between two source-identified endpoints.",
            description="Standing relationships keyed on source identifiers, never entity IDs: identity is (subject, relationship_type, object); asserted_by and evidence_locator are required but outside the identity, so merges and redirects never rewrite an edge. Endpoints need no entity yet; answers/projected-relationships projects those that resolve at as_of. Money flows stay in spicy-regs; contribution and disclosure records never assert an edge (guard:no-contributor-edges).",
            properties=[
                _col("relationship_id", "string", "rel- and the first 16 hex of SHA-256 over relationship_key, asserted_by and valid_from (the episode grain).", pk_pos=1, pattern=RELATIONSHIP_ID_PATTERN),
                _col("relationship_key", "string", "Canonical key subject_system:subject_identifier|relationship_type|object_system:object_identifier, with % and | percent-encoded inside identifiers.", required=True),
                _col("relationship_type", "string", f"One of {', '.join(RELATIONSHIP_TYPES)}; each type fixes its subject and object systems.", required=True),
                _col("subject_kind", "string", "Entity kind of the subject's system.", required=True),
                _col("subject_system", "string", "Identifier or mention system of the subject.", required=True),
                _col("subject_identifier", "string", "Subject identifier in that system.", required=True),
                _col("object_kind", "string", "Entity kind of the object's system.", required=True),
                _col("object_system", "string", "Identifier or mention system of the object.", required=True),
                _col("object_identifier", "string", "Object identifier in that system.", required=True),
                _col("valid_from", "date", "First day of the episode (inclusive).", required=True),
                _col("valid_through", "date", "Last day of the episode (inclusive); null while open. For appointed_to from Senate nominations it is the day by which the appointee had left, read from a later nomination or the judge's service record named in evidence_locator."),
                _col("validity_basis", "string", f"How the interval is known, one of {', '.join(VALIDITY_BASES)}.", required=True),
                _col("first_observed_on", "date", "Earliest publisher observation of the episode, when the source dates one (SEC Forms 3/4/5: first filing date)."),
                _col("last_observed_on", "date", "Latest publisher observation of the episode, when the source dates one (SEC Forms 3/4/5: last filing date; no two consecutive filings of a role lie more than ten years apart, so first and last decide answers/projected-relationships.assumed_open)."),
                _col("observation_count", "integer", "Source records behind the episode.", required=True),
                _col("role_detail", "string", "Published title, rank or designation code as the source writes it."),
                _col("asserted_by", "string", f"Publisher record family asserting the edge, one of {', '.join(RELATIONSHIP_ASSERTERS)}.", required=True),
                _col("method_version", "string", "Extraction method, as method@version.", required=True, pattern=METHOD_VERSION_PATTERN),
                _col("evidence_locator", "string", evidence_locator_description(), required=True),
                _col("assertion_basis", "string", f"One of {', '.join(ASSERTION_BASES)}.", required=True),
                _col("audience", "string", f"Publication tier, one of {', '.join(AUDIENCES)}; never wider than either endpoint (guard:relationship-audience).", required=True),
                sha_col,
            ],
        ),
        _table(
            "entity-identifiers",
            role="derived",
            origin="rule",
            granularity="One external identifier and the entity that holds it.",
            description="The one identity join surface: each (entity_kind, source_system, source_identifier) has one owner. EIN is the single system label ein and a crosswalk attribute, never a merge key.",
            properties=[
                _col("entity_kind", "string", "Entity kind ('person' or 'organization').", pk_pos=1),
                _col("source_system", "string", f"Identifier system, one of {', '.join(SYSTEM_DEFINITIONS)}.", pk_pos=2),
                _col("source_identifier", "string", "Identifier value in that system, normalized per its RefSpec definition.", pk_pos=3),
                _col("person_id", "string", "Holding person when entity_kind = 'person'; null otherwise.", defn="person-id"),
                _col("org_id", "string", "Holding organization when entity_kind = 'organization'; null otherwise.", defn="org-id"),
                _col("is_primary", "boolean", "Whether this identifier is the entity's primary external anchor (a public canonical ID where one exists); one current anchor per current entity.", required=True),
                _col("valid_from", "date", "First date the identifier denotes the entity, when known."),
                _col("valid_through", "date", "Last date the identifier denotes the entity, when it no longer does (for example a predecessor agency's slug)."),
                _col("audience", "string", f"Publication tier, one of {', '.join(AUDIENCES)}; never wider than the owning entity.", required=True),
            ],
        ),
        _table(
            "entity-matches",
            role="derived",
            origin="rule",
            granularity="One deterministic or judgement-backed resolution decision linking a source record to an entity.",
            description="Auditable entity resolution ledger recording match_method, optional deprecated legacy confidence proxy, optional human override provenance, and REF-035 judgement references (judgement_id, evidence_grade, method_version).",
            properties=[
                _col("match_id", "string", "Deterministic match decision identifier.", pk_pos=1),
                _col("entity_id", "string", "Resolved person_id or org_id.", required=True),
                _col("entity_kind", "string", "Entity kind ('person' or 'organization').", required=True),
                _col("source_system", "string", "Originating L1 registry name.", required=True),
                _col("source_key", "string", "Originating L1 primary key.", required=True),
                _col("match_method", "string", "Deterministic match method, judgement_reference, or human_override.", required=True),
                _col("confidence", "number", "Deprecated legacy scalar proxy in [0.0, 1.0] derived from evidence_grade when populated; prefer REF-035 evidence_grade (standing and recoverability axes)."),
                _col("override_id", "string", "Reference to entity-overrides.override_id when adjudicated by human review."),
                _col("judgement_id", "string", "Reference to linked/entity-judgements.judgement_id when backed by a cross-system judgement; null for direct primary-anchor matches.", pattern=r"^jdg-[0-9a-f]{16}$"),
                _col("evidence_grade", "string", f"RefSpec REF-035 evidence tier, one of {', '.join(EVIDENCE_GRADES)}; derived from the referenced judgement or E1 for direct primary registry anchors.", required=True),
                _col("method_version", "string", "Structured method@version provenance, derived from the referenced judgement or anchor:direct@v1 for primary anchors.", required=True, pattern=METHOD_VERSION_PATTERN),
            ],
        ),
        _table(
            "entity-overrides",
            role="evidence",
            origin="human",
            granularity="One human-reviewed split, merge, or pin decision overriding or confirming automated entity linkage.",
            description="Curated human adjudication ledger for ambiguous names and homonyms; the only home of overrides.",
            properties=[
                _col("override_id", "string", "Stable human override identifier.", pk_pos=1),
                _col("action", "string", "Adjudicated action (merge, split, or pin).", required=True),
                _col("entity_kind", "string", "Entity kind ('person' or 'organization').", required=True),
                _col("source_system", "string", "Target L1 registry name.", required=True),
                _col("source_key", "string", "Target L1 primary key.", required=True),
                _col("target_entity_id", "string", "person_id or org_id assigned by reviewer.", required=True),
                _col("reviewer", "string", "Identity of reviewer or curation team.", required=True),
                _col("reviewed_at", "timestamp", "UTC timestamp of review decision.", required=True),
                _col("rationale", "string", "Documented evidentiary rationale citing raw authority records.", required=True),
            ],
        ),
        _table(
            "entity-judgements",
            role="evidence",
            origin="rule",
            granularity="One judgement on whether two source identifiers denote the same entity; semantic verdicts are immutable once recorded.",
            description="Append-only judgement ledger keyed on source-identifier pairs with semantic verdict immutability (pair identity, verdict polarity, evidence grade floor, and retraction permanence cannot be weakened or erased). A row is retracted by setting retracted_at, never deleted; at most one unretracted row per pair. Merges come only from current positives; unsure never connects; a current negative refuses any merge that would join its sides.",
            properties=[
                _col("judgement_id", "string", "Row identifier: jdg- and the first 16 hex of SHA-256 over the pair and created_at.", pk_pos=1, pattern=r"^jdg-[0-9a-f]{16}$"),
                _col("entity_kind", "string", "Entity kind of both sides ('person' or 'organization').", required=True),
                _col("left_source_system", "string", "Identifier system of the left side; the pair is stored with left ordered before right.", required=True),
                _col("left_source_identifier", "string", "Identifier value of the left side.", required=True),
                _col("right_source_system", "string", "Identifier system of the right side.", required=True),
                _col("right_source_identifier", "string", "Identifier value of the right side.", required=True),
                _col("judgement", "string", f"One of {', '.join(JUDGEMENTS)}.", required=True),
                _col("evidence_grade", "string", f"RefSpec REF-035 evidence tier, one of {', '.join(EVIDENCE_GRADES)}; not a score.", required=True),
                _col("method_version", "string", "Method that produced the judgement, as method@version.", required=True, pattern=METHOD_VERSION_PATTERN),
                _col("actor", "string", "Who recorded the judgement (a reviewer, or an agent proposing for review).", required=True),
                _col("created_at", "timestamp", "UTC time the judgement was recorded.", required=True),
                _col("retracted_at", "timestamp", "UTC time the judgement was retracted or superseded; null while current."),
                _col("rationale", "string", "Evidence the judgement rests on, citing source records."),
                audience_col,
            ],
        ),
        _table(
            "entity-redirects",
            role="derived",
            origin="rule",
            granularity="One superseded entity ID and the current entity that answers for it.",
            description="Shipped redirects, never expired: a merged or duplicate entity points to its successor in one hop.",
            properties=[
                _col("superseded_id", "string", "Entity ID that no longer stands for an entity of its own (person:… or org:…).", pk_pos=1),
                _col("entity_kind", "string", "Entity kind of both IDs.", required=True),
                _col("current_id", "string", "Active or inactive entity that answers for the superseded ID; never itself redirected.", required=True),
                _col("reason", "string", f"Why the ID was superseded, one of {', '.join(REDIRECT_REASONS)}; equals the superseded entity's status.", required=True),
                _col("since", "date", "Date the redirect took effect.", required=True),
            ],
        ),
        _table(
            "entity-labels",
            role="derived",
            origin="rule",
            granularity="One name an entity is known by, with its kind and validity.",
            description="Canonical, doing-business-as, former and short names; renames add labels rather than entities.",
            properties=[
                _col("entity_id", "string", "Entity the label names (person:… or org:…).", pk_pos=1),
                _col("label_kind", "string", f"One of {', '.join(LABEL_KINDS)}.", pk_pos=2),
                _col("label", "string", "The name as published.", pk_pos=3),
                _col("tenure", "integer", "Ordinal of this interval among the entity's labels of one kind and name, by start (0 for the first or only): a name used in two separate tenures is two rows.", pk_pos=4),
                _col("entity_kind", "string", "Entity kind of entity_id.", required=True),
                _col("valid_from", "date", "First date the label applied, when known; with the kind and name it identifies one tenure of a name."),
                _col("valid_through", "date", "Last date the label applied; null while current."),
            ],
        ),
        _table(
            "entity-lifecycle-events",
            role="derived",
            origin="rule",
            granularity="One dated change in an entity's life: rename, merge, split, duplicate, withdrawal, deactivation.",
            description="Dated lifecycle events with their evidence; status is the current projection, redirects the successor links for merges and duplicates.",
            properties=[
                _col("event_id", "string", "Event identifier: entity_id/event_kind/effective_on, plus /related_entity_id when one is named.", pk_pos=1),
                _col("entity_id", "string", "Entity the event happened to.", required=True),
                _col("entity_kind", "string", "Entity kind of entity_id.", required=True),
                _col("event_kind", "string", f"One of {', '.join(LIFECYCLE_EVENT_KINDS)}.", required=True),
                _col("effective_on", "date", "Date the event took effect.", required=True),
                _col("related_entity_id", "string", "Successor or counterpart entity, when the event names one."),
                _col("evidence", "string", "Citation of the record the event rests on.", required=True),
            ],
        ),
        _table(
            "review-queue",
            role="evidence",
            origin="rule",
            granularity="One bundle assertion the landing held back for owner adjudication, with its reason.",
            description="The owner's review queue: identifiers and judgements a bundle asserted but the landing did not admit on its own (upstream holds, cross-source conflicts, re-issued keys, would-be merges of two once_per_entity values), each under the owner's class ruling (E3, rulings.py). A held row is open work and nothing in it is indexed; a closed row records how its ruling settled it (landed as an identifier, judgement or edge, a negative, rejected, no information, or a standing guard).",
            properties=[
                _col("queue_id", "string", "rq- and the first 16 hex of SHA-256 over the category and the held assertion.", pk_pos=1, pattern=r"^rq-[0-9a-f]{16}$"),
                _col("category", "string", "Queue category, the adjudication bucket the row waits in.", required=True),
                _col("reason", "string", "Why the landing held the assertion.", required=True),
                _col("entity_kind", "string", "Entity kind ('person' or 'organization').", required=True),
                _col("left_source_system", "string", "System of the held identifier, or of a judgement's left side.", required=True),
                _col("left_source_identifier", "string", "Value of the held identifier, or of a judgement's left side.", required=True),
                _col("right_source_system", "string", "System of a held judgement's right side; null for an identifier hold."),
                _col("right_source_identifier", "string", "Value of a held judgement's right side; null for an identifier hold."),
                _col("proposed", "string", "What the bundle proposed: positive, negative or unsure for a judgement, identifier for an identifier.", required=True),
                _col("evidence_grade", "string", f"Proposed REF-035 tier, one of {', '.join(EVIDENCE_GRADES)}, when the assertion is a judgement."),
                _col("method_version", "string", "Upstream release that asserts it, as method@version.", required=True),
                _col("locator", "string", "Record locator in the upstream capture."),
                _col("detail", "string", "Evidence for the reviewer: the competing holder, the upstream flag, the name history."),
                sha_col,
                _col("disposition", "string", "closed (the ruling settled the row) or held (open work under a named hold).", required=True),
                _col("ruling", "string", "The owner's E3 class ruling that decided the row (rulings.RULINGS, queue-pass/SHEETS.md section in its id).", required=True),
            ],
        ),
        _table(
            "identifier-attributes",
            role="evidence",
            origin="rule",
            granularity="One attribute an owner ruling sets on an indexed identifier.",
            description="Attributes of indexed identifiers that are not identity (E3 rulings): a lapsed LEI's registration status, and the OPEID a UnitID participates under when IPEDS gives one OPEID to several UnitIDs (opeid multiple, never a merge key: a shared OPEID is never an identifier and never a judgement side). Keyed on source identifiers, never entity IDs.",
            properties=[
                _col("entity_kind", "string", "Entity kind of the identifier the attribute sits on.", pk_pos=1),
                _col("source_system", "string", "System of the identifier the attribute sits on.", pk_pos=2),
                _col("source_identifier", "string", "Value of the identifier the attribute sits on.", pk_pos=3),
                _col("attribute", "string", "lei_registration_status or opeid_participation.", pk_pos=4),
                _col("value", "string", "The attribute value (LAPSED; an 8-digit OPEID).", pk_pos=5),
                _col("valid_from", "date", "First date the source shows the value, when it dates it."),
                _col("valid_through", "date", "Last date the source shows the value, when it has ended."),
                _col("method_version", "string", "Upstream release that states it, as method@version.", required=True),
                _col("locator", "string", "Record locator in the upstream capture."),
                _col("ruling", "string", "The E3 ruling that set the attribute.", required=True),
                sha_col,
            ],
        ),
    ]

    from spicyentities import government

    l3_tables.extend(government.declarations(_col, _table))
    l4_tables = [
        _table(
            "person-crosswalk",
            role="application",
            origin="rule",
            granularity="One person entity with its current identifiers projected from linked/entity-identifiers.",
            description="Ready-to-join person crosswalk; every identifier column agrees with the identifier index (an ODCS gate checks it).",
            properties=[
                _col("person_id", "string", "Person entity identifier.", pk_pos=1, defn="person-id"),
                _col("as_of", "date", "Release effective date the projection describes: identifiers count when as_of falls within valid_from..valid_through.", required=True),
                _col("canonical_name", "string", "Display name.", required=True),
                _col("primary_role", "string", f"Primary civic role, one of {', '.join(PERSON_PRIMARY_ROLES)}.", required=True),
                _col("birth_year", "integer", "Four-digit birth year."),
                _col("status", "string", "Lifecycle status.", required=True),
                _col("audience", "string", "Publication tier.", required=True),
                _col("bioguide_id", "string", "Congressional Bioguide ID.", defn="bioguide-id"),
                _col("fjc_nid", "string", "Federal Judicial Center judge NID.", defn="fjc-nid"),
                _col("courtlistener_person_id", "string", "CourtListener numeric person identifier for Article III and non-Article-III federal judges.", defn="courtlistener-person-id"),
                _col("scdb_justice_id", "string", "Supreme Court Database (SCDB) current numeric justice identifier.", defn="scdb-justice-id"),
                _col("fec_candidate_id", "string", "FEC candidate ID; the smallest when several are current.", defn="fec-candidate-id"),
                _col("npi", "string", "CMS 10-digit clinician NPI.", defn="npi"),
                _col("identifier_count", "integer", "Count of current external identifiers held by this person.", required=True),
                _col("affiliation_count", "integer", "Distinct published relationship keys connecting this person to an organization, including reviewed mentions resolved at the release date. Counts include historical and disputed links. Queries for other dates have no count."),
                _col("icpsr_id", "string", "First current Voteview ICPSR code in lexical order. For party changes and re-entry, join all codes through entity-identifiers where source_system is icpsr.", defn="icpsr-id"),
                _col("fec_candidate_ids", "array", "Sorted distinct current FEC candidate IDs held by this person.", items_type="string"),
                _col("has_multiple_fec_candidates", "boolean", "Whether this person holds more than one current FEC candidate ID.", required=True),
                _col("icpsr_ids", "array", "Sorted distinct current Voteview ICPSR codes held by this person.", items_type="string"),
                _col("ct_witness_appearance_key", "string", "First current Congressional Tech hearing witness appearance key in lexical order.", defn="ct-witness-appearance-key"),
                _col("lda_lobbyist_id", "string", "Senate OPR Lobbying Disclosure Act lobbyist identifier.", defn="lda-lobbyist-id"),
                _col("sec_person_cik", "string", "SEC 10-digit EDGAR CIK for a natural-person reporting officer or director.", defn="sec-cik"),
                _col("ocd_person_id", "string", "Open Civic Data (OpenStates) person UUID identifier.", defn="ocd-person-id"),
                _col("wikidata_id", "string", "Wikidata item identifier (Q-ID).", defn="wikidata-qid"),
                _col("senate_nomination_id", "string", "U.S. Senate presidential nomination identifier.", defn="senate-nomination-id"),
                _col("opm_plum_appointee_id", "string", "OPM Plum Book senior executive appointee identifier.", pattern=r"^plum:[0-9]{4}:[0-9a-f]{16}$"),
            ],
        ),
        _table(
            "organization-crosswalk",
            role="application",
            origin="rule",
            granularity="One organization entity with its current identifiers projected from linked/entity-identifiers.",
            description="Ready-to-join organization crosswalk; every identifier column agrees with the identifier index (an ODCS gate checks it).",
            properties=[
                _col("org_id", "string", "Organization entity identifier.", pk_pos=1, defn="org-id"),
                _col("as_of", "date", "Release effective date the projection describes: identifiers count when as_of falls within valid_from..valid_through.", required=True),
                _col("canonical_name", "string", "Display name.", required=True),
                _col("org_kind", "string", "Organization classification.", required=True),
                _col("parent_org_id", "string", "Parent org_id.", defn="org-id"),
                _col("status", "string", "Lifecycle status.", required=True),
                _col("audience", "string", "Publication tier.", required=True),
                _col("agency_id", "string", "Current Federal Register agency slug.", pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$"),
                _col("agency_code", "string", "Regulations.gov agency code.", defn="regulations-gov-agency-code"),
                _col("uei", "string", "SAM.gov Unique Entity Identifier.", defn="uei"),
                _col("ein", "string", "IRS Employer Identification Number (a crosswalk attribute, never a merge key).", defn="ein"),
                _col("sec_cik", "string", "SEC 10-digit Central Index Key.", defn="sec-cik"),
                _col("fec_committee_id", "string", "FEC committee identifier.", defn="fec-committee-id"),
                _col("lda_registrant_id", "string", "Senate OPR LDA registrant identifier.", defn="lda-registrant-id"),
                _col("lda_client_id", "string", "Senate OPR LDA client identifier; the smallest when several are current.", defn="lda-client-id"),
                _col("state", "string", "Two-letter state or jurisdiction code."),
                _col("country", "string", "Country code when known."),
                _col("identifier_count", "integer", "Count of current external identifiers held by this organization.", required=True),
                _col("affiliated_person_count", "integer", "Distinct people connected to this organization by a published relationship, including reviewed mentions resolved at the release date. Counts include historical and disputed links. Queries for other dates have no count."),
                _col("regulations_gov_agency_codes", "array", "Sorted distinct current Regulations.gov agency codes held by this organization.", items_type="string"),
                _col("state_charter_id", "string", "Composite U.S. state Secretary of State business charter identifier (<jurisdiction>|<charter_number>).", defn="state-charter-id"),
                _col("fcc_frn", "string", "FCC Registration Number (10-digit CORES/E-Rate FRN).", defn="fcc-frn"),
                _col("lei", "string", "ISO 17442 20-character Legal Entity Identifier (GLEIF).", defn="lei"),
                _col("cms_pac_id", "string", "CMS PECOS 10-digit Associate Control ID (PAC ID).", defn="cms-pac-id"),
                _col("gleif_ra_entity", "string", "Composite GLEIF Registration Authority entity identifier (<ra_code>|<jurisdiction>|<native_id>).", defn="gleif-ra-entity-id"),
                _col("cms_ccn", "string", "CMS 6-character Certification Number (crosswalk attribute, never a merge key).", defn="cms-ccn"),
                _col("sec_crd", "string", "FINRA/SEC Central Registration Depository (CRD) organization number.", defn="sec-crd-number"),
                _col("sec_adv_file", "string", "SEC Form ADV file number (801-/802-).", defn="sec-adv-file-number"),
                _col("org_npi", "string", "CMS Type-2 organizational 10-digit National Provider Identifier (NPI).", defn="npi"),
                _col("bic", "string", "ISO 9362 Business Identifier Code (SWIFT/BIC).", defn="iso-bic"),
                _col("dotgov_domain", "string", "CISA authoritative .gov domain (crosswalk attribute, never a merge key).", defn="dotgov-domain"),
                _col("ofac_uid", "string", "Treasury OFAC SDN numeric entity UID.", defn="ofac-uid"),
                _col("ipeds_unitid", "string", "NCES IPEDS 6-digit postsecondary institution UnitID.", defn="ipeds-unitid"),
                _col("opeid", "string", "U.S. Department of Education 8-digit Office of Postsecondary Education ID.", defn="opeid"),
                _col("fara_reg", "string", "DOJ Foreign Agents Registration Act (FARA) registrant number.", defn="fara-reg-id"),
                _col("ror_id", "string", "Research Organization Registry (ROR) canonical URL identifier.", defn="ror-id"),
                _col("fdic_cert", "string", "FDIC institution certificate number.", defn="fdic-cert"),
                _col("ocd_organization_id", "string", "Open Civic Data (OpenStates) legislative body or committee UUID identifier.", defn="ocd-organization-id"),
                _col("epa_tri_facility_id", "string", "EPA Toxics Release Inventory (TRI) 15-character facility identifier.", defn="epa-tri-facility-id"),
                _col("epa_frs_id", "string", "EPA Facility Registry Service (FRS) 12-digit registry identifier.", defn="epa-frs-id"),
                _col("mic", "string", "ISO 10383 4-character Market Identifier Code (MIC).", defn="iso-mic"),
            ],
        ),
        _table(
            "entity-resolution",
            role="application",
            origin="rule",
            granularity="One issued entity ID and how it answers.",
            description="Read-only ID-to-current-entity mapping: current entities answer as themselves, merged and duplicate IDs follow their one-hop redirect, split and withdrawn IDs answer with no current entity. Carries the identity guards as ODCS quality rules.",
            properties=[
                _col("entity_id", "string", "Any issued entity ID (person:…, org:… or gov_unit:…).", pk_pos=1),
                _col("entity_kind", "string", "Entity kind.", required=True),
                _col("status", "string", "Lifecycle status of entity_id.", required=True),
                _col("resolution_status", "string", f"How entity_id answers: {', '.join(sorted(set(RESOLUTION_STATUSES.values())))}.", required=True),
                _col("current_entity_id", "string", "Entity that answers for entity_id; null for split and withdrawn IDs."),
                _col("successor_entity_ids", "string", "Space-separated successors named by split lifecycle events, in order; null otherwise."),
                _col("current_successor_entity_ids", "string", "Who entity_id is today: the space-separated current entities, in order, reached by walking its succession lifecycle events dated on or before as_of (merged, split, and deactivated with a related entity) until entities with no such event; null when entity_id has none. current_entity_id keeps its meaning (an open succession's original still answers as itself while its publisher issues it)."),
                _col("audience", "string", "Least-public publication tier of entity_id and its answering entity: publishable only when entity_id itself (and any redirect target) is publishable.", required=True),
                _col("as_of", "date", "Release effective date.", required=True),
            ],
        ),
    ]
    # DDK catalog IDs drop the layer, so the projection cannot share linked/entity-relationships' name.
    l4_tables.append(_table(
        "projected-relationships",
        role="application",
        origin="rule",
        granularity="One standing relationship key whose two endpoints resolve to current entities at as_of.",
        description="Standing relationships projected to current entity IDs: each endpoint resolves through an identifier current at as_of (one redirect hop) or, for a mention, through a current positive judgement. Carries the union interval of all episodes, every asserter, and a conflict flag when competing resolved targets overlap on a functional predicate; carries the relationship guards as ODCS quality rules.",
        properties=[
            _col("relationship_key", "string", "Canonical edge key (linked/entity-relationships).", pk_pos=1),
            _col("as_of", "date", "Release effective date of the projection.", required=True),
            _col("relationship_type", "string", "Relationship type.", required=True),
            _col("subject_kind", "string", "Entity kind of the subject.", required=True),
            _col("subject_system", "string", "Subject identifier system.", required=True),
            _col("subject_identifier", "string", "Subject identifier.", required=True),
            _col("subject_entity_id", "string", "Current entity the subject resolves to.", required=True),
            _col("object_kind", "string", "Entity kind of the object.", required=True),
            _col("object_system", "string", "Object identifier system.", required=True),
            _col("object_identifier", "string", "Object identifier.", required=True),
            _col("object_entity_id", "string", "Current entity the object resolves to.", required=True),
            _col("role_detail", "string", "Published title, rank or designation (the greatest across episodes)."),
            _col("valid_from", "date", "Earliest episode start.", required=True),
            _col("valid_through", "date", "Latest episode end; null when any episode is open."),
            _col("is_current", "boolean", "Whether as_of falls inside some episode, or (owner rule E5) a role whose source states no end has its most recent filing on or before as_of within ten years of as_of. Hearing listings require an exact day to establish current status.", required=True),
            _col("assumed_open", "boolean", "Whether is_current rests only on the E5 inference: a standing role with no stated end, current for ten years past its most recent filing on or before as_of (guards.OPEN_ENDED_ROLES). Read from the episode's first_observed_on and last_observed_on: first <= as_of <= last + 10 years, exact because the landing refuses a role with two consecutive filings more than ten years apart.", required=True),
            _col("asserted_by", "string", "Every asserter, sorted and joined by '; '.", required=True),
            _col("episode_count", "integer", "Separate periods or events the sources report for this relationship. Each source is counted on its own, so one period reported by two sources counts twice.", required=True),
            _col("date_precision", "string", "Resolution of recorded dates. Unknown hearing dates retain the raw placeholder bounds, which cannot establish a day or year. Use answers/relationship-episodes for individual intervals, including gaps.", required=True),
            _col("conflict", "boolean", "Whether a functional predicate (ultimate_parent, principal_campaign_committee, appointed_by) carries competing resolved targets with overlapping validity spans. Same-origin observation-window deltas on the same target are not conflicts.", required=True),
            _col("audience", "string", "Publication tier: publishable only when every episode and both endpoints are.", required=True),
            _col("observation_span_mismatch", "boolean", "Whether multiple asserters report different overall spans for this key.", required=True),
        ],
    ))
    l4_tables[0]["odcs"]["quality"] = crosswalk_agreement_rules("person_id", PERSON_PROJECTIONS, "affiliation_count")
    l4_tables[1]["odcs"]["quality"] = crosswalk_agreement_rules("org_id", ORGANIZATION_PROJECTIONS, "affiliated_person_count")
    l4_tables[2]["odcs"]["quality"] = entity_resolution_guards()
    l4_tables[3]["odcs"]["quality"] = relationship_guards()
    l4_tables.append(_witness_answer_table())
    episodes_table = _table(
        "relationship-episodes",
        role="application",
        origin="rule",
        granularity="One coalesced assertion episode per (relationship_key, asserted_by, episode_ordinal) for resolved endpoints at as_of.",
        description="Coalesced standing relationship episodes projected to current entities at as_of: merges only contiguous or overlapping assertions within one (relationship_key, asserted_by) without bridging gaps or merging distinct point events, and deduplicates committee_member org_mention and house_committee keys in the projection.",
        properties=[
            _col("relationship_key", "string", "Canonical edge key (linked/entity-relationships).", pk_pos=1),
            _col("asserted_by", "string", "Publisher record family asserting the episode.", pk_pos=2),
            _col("episode_ordinal", "integer", "One-based ordinal of the coalesced episode within (relationship_key, asserted_by).", pk_pos=3),
            _col("as_of", "date", "Release effective date of the projection.", required=True),
            _col("relationship_type", "string", "Relationship type.", required=True),
            _col("subject_kind", "string", "Entity kind of the subject.", required=True),
            _col("subject_system", "string", "Subject identifier system.", required=True),
            _col("subject_identifier", "string", "Subject identifier.", required=True),
            _col("subject_entity_id", "string", "Current entity the subject resolves to.", required=True),
            _col("object_kind", "string", "Entity kind of the object.", required=True),
            _col("object_system", "string", "Object identifier system.", required=True),
            _col("object_identifier", "string", "Object identifier.", required=True),
            _col("object_entity_id", "string", "Current entity the object resolves to.", required=True),
            _col("role_detail", "string", "Published title, rank or designation (the greatest across coalesced rows)."),
            _col("valid_from", "date", "Earliest start date in the coalesced episode (inclusive).", required=True),
            _col("valid_through", "date", "Latest end date in the coalesced episode (inclusive); null while open."),
            _col("end_kind", "string", f"How the episode end is classified, one of {', '.join(EPISODE_END_KINDS)}.", required=True),
            _col("date_precision", "string", f"Resolution of recorded dates, one of {', '.join(EPISODE_DATE_PRECISIONS)}.", required=True),
            _col("date_basis", "string", f"How the interval is known (linked/entity-relationships.validity_basis), one of {', '.join(VALIDITY_BASES)}.", required=True),
            _col("observed_at", "date", "Latest publisher observation date across coalesced rows, when dated."),
            _col("evidence_locator", "string", "Representative source locator for the coalesced episode.", required=True),
            _col("audience", "string", f"Publication tier, one of {', '.join(AUDIENCES)}: publishable only when every coalesced row and both endpoints are.", required=True),
        ],
    )
    episodes_table["odcs"]["quality"] = relationship_episodes_guards()
    l4_tables.append(episodes_table)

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
        _rel("identity-review-events-appearance", "identity-review-events", ["witness_key_current"],
             "ct-witness-appearances", ["witness_key"],
             meaning="An imported decision's current witness_key names its appearance in the pinned CT release."),
        _rel("ct-witness-appearances-meeting", "ct-witness-appearances", ["event_id"], "ct-meetings", ["event_id"],
             meaning="A CT appearance at a meeting names that meeting (chamber, event_id)."),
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

    def _by_kind(slug: str, source_ds: str, field: str, meaning: str, *, kind_field: str = "entity_kind",
                 nulls: str = "reject", cardinality: str = "many_to_one") -> list[dict[str, Any]]:
        return [
            _rel(f"{slug}-{kind}", source_ds, [field], target, [key],
                 source_when={"field": kind_field, "equals": kind_value}, cardinality=cardinality,
                 nulls=nulls, resolution="required",
                 meaning=f"{meaning} ({kind_value})")
            for kind, kind_value, target, key in (("person", "person", "people", "person_id"),
                                                  ("org", "organization", "organizations", "org_id"))
        ]

    l3_rels = [
        _rel("unit-parent", "government-units", ["parent_gov_unit_id"], "government-units", ["gov_unit_id"],
             resolution="required", meaning="A court or county area belongs to its state, district or territory."),
        _rel("unit-code", "government-unit-codes", ["gov_unit_id"], "government-units", ["gov_unit_id"],
             resolution="required", meaning="Each dated code identifies one issued government unit."),
        _rel("unit-predecessor", "government-unit-events", ["gov_unit_id"], "government-units", ["gov_unit_id"],
             resolution="required", meaning="Each boundary event names an issued predecessor."),
        _rel("unit-successor", "government-unit-events", ["successor_id"], "government-units", ["gov_unit_id"],
             resolution="required", meaning="Each event identifies its immediate successor."),
        _rel("organizations-parent", "organizations", ["parent_org_id"], "organizations", ["org_id"], meaning="Links a subagency or subsidiary to its parent organization."),
        # Edge endpoints join the index by key, unresolved allowed: an edge lands before its endpoint's entity.
        *(
            _rel(f"entity-relationships-{role}", "entity-relationships", [f"{role}_kind", f"{role}_system", f"{role}_identifier"],
                 "entity-identifiers", ["entity_kind", "source_system", "source_identifier"],
                 meaning=f"The {role} endpoint names an identifier the index may hold (resolved at as_of in answers/projected-relationships).")
            for role in ("subject", "object")
        ),
        _rel("entity-relationships-object-mention", "entity-relationships", ["object_system", "object_identifier"],
             "/source/relationship-mentions", ["mention_system", "mention_identifier"],
             source_when={"field": "object_system", "equals": "org_mention"}, nulls="reject", resolution="required",
             meaning="A mention object is recorded with its publisher text."),
        _rel("entity-relationships-originals", "entity-relationships", ["source_sha256"], "/original/originals", ["sha256"],
             nulls="reject", meaning="Traces each edge to the pinned bundle file that carries it."),
        _rel("entity-identifiers-person", "entity-identifiers", ["person_id"], "people", ["person_id"], source_when={"field": "entity_kind", "equals": "person"}, nulls="reject", resolution="required", meaning="Each person identifier resolves to its holding person."),
        _rel("entity-identifiers-org", "entity-identifiers", ["org_id"], "organizations", ["org_id"], source_when={"field": "entity_kind", "equals": "organization"}, nulls="reject", resolution="required", meaning="Each organization identifier resolves to its holding organization."),
        *(
            _rel(f"entity-identifiers-{system.replace('_', '-')}" + (f"-{target}" if len(sources) > 1 else ""),
                 "entity-identifiers", ["source_identifier"],
                 f"/source/{target}", [field], source_when={"field": "source_system", "equals": system},
                 target_when=({"field": DISCRIMINATED_SOURCES[target], "equals": system}
                              if target in DISCRIMINATED_SOURCES else None),
                 nulls="reject", meaning=f"Discriminated {system} identifier join to an L1 record in source/{target} that carries it.",
                 # DDK declares many-to-one only onto a target's key.
                 cardinality="many_to_one" if keyed else "many_to_many")
            for system, sources in SYSTEM_SOURCES.items() for target, field, keyed in sources
        ),
        *(
            _rel(f"entity-judgements-{side}", "entity-judgements",
                 ["entity_kind", f"{side}_source_system", f"{side}_source_identifier"], "entity-identifiers",
                 ["entity_kind", "source_system", "source_identifier"], nulls="reject", resolution="required",
                 meaning=f"The {side} side of each judgement names an indexed identifier.")
            for side in ("left", "right")
        ),
        *_by_kind("entity-redirects-superseded", "entity-redirects", "superseded_id", "Each superseded ID remains an issued entity", cardinality="one_to_one"),
        *_by_kind("entity-redirects-current", "entity-redirects", "current_id", "Each redirect lands on an entity"),
        *_by_kind("entity-labels", "entity-labels", "entity_id", "Each label names an entity"),
        *_by_kind("entity-lifecycle-events", "entity-lifecycle-events", "entity_id", "Each lifecycle event happens to an entity"),
        *_by_kind("entity-lifecycle-events-related", "entity-lifecycle-events", "related_entity_id", "A lifecycle event's related entity exists", nulls="skip"),
        _rel("entity-matches-normalized-names", "entity-matches", ["source_system", "source_key"], "/extracted/normalized-entity-names", ["source_system", "source_key"], nulls="reject", resolution="required", meaning="Every entity match decision resolves one normalized L2 entity name record."),
        _rel("entity-matches-overrides", "entity-matches", ["override_id"], "entity-overrides", ["override_id"], meaning="Links human-adjudicated match decisions to their evidence override record."),
        _rel("entity-matches-judgements", "entity-matches", ["judgement_id"], "entity-judgements", ["judgement_id"], resolution="required", meaning="Links judgement-backed match decisions to their backing positive judgement record in linked/entity-judgements."),
        _rel("entity-matches-person-target", "entity-matches", ["entity_id"], "people", ["person_id"], source_when={"field": "entity_kind", "equals": "person"}, nulls="reject", resolution="required", meaning="Discriminated person entity_id join to linked/people."),
        _rel("entity-matches-org-target", "entity-matches", ["entity_id"], "organizations", ["org_id"], source_when={"field": "entity_kind", "equals": "organization"}, nulls="reject", resolution="required", meaning="Discriminated organization entity_id join to linked/organizations."),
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
        _rel("review-queue-originals", "review-queue", ["source_sha256"], "/original/originals", ["sha256"],
             nulls="reject", meaning="Traces each held assertion to the pinned bundle file that carries it."),
        _rel("organization-history-org", "organization-history", ["org_id"], "organizations", ["org_id"],
             nulls="reject", resolution="required", meaning="Browse evidence associated with an existing organization."),
        _rel("organization-history-manifest", "organization-history", ["source_sha256"], "/original/originals", ["sha256"],
             nulls="reject", resolution="required", meaning="The private manifest pins the historical source partitions."),
        _rel("identifier-attributes-originals", "identifier-attributes", ["source_sha256"], "/original/originals", ["sha256"],
             nulls="reject", meaning="Traces each identifier attribute to the pinned bundle file that states it."),
        _rel("identifier-attributes-identifiers", "identifier-attributes", ["entity_kind", "source_system", "source_identifier"], "/linked/entity-identifiers", ["entity_kind", "source_system", "source_identifier"],
             nulls="reject", resolution="required", meaning="Every attribute sits on an indexed identifier."),
        _rel("entity-overrides-normalized-names", "entity-overrides", ["source_system", "source_key"], "/extracted/normalized-entity-names", ["source_system", "source_key"], nulls="reject", resolution="required", meaning="Every human override targets an extracted L2 source entity record."),
    ]

    l4_rels = [
        _rel("entity-resolution-unit", "entity-resolution", ["entity_id"], "/linked/government-units", ["gov_unit_id"],
             source_when={"field": "entity_kind", "equals": "gov_unit"}, cardinality="one_to_one",
             nulls="reject", resolution="required", meaning="A government resolution row maps to its permanent ID."),
        _rel("person-crosswalk-people", "person-crosswalk", ["person_id"], "/linked/people", ["person_id"], cardinality="one_to_one", nulls="reject", resolution="required", meaning="Each person crosswalk row projects one canonical linked/people entity."),
        _rel("organization-crosswalk-organizations", "organization-crosswalk", ["org_id"], "/linked/organizations", ["org_id"], cardinality="one_to_one", nulls="reject", resolution="required", meaning="Each organization crosswalk row projects one canonical linked/organizations entity."),
        _rel("entity-resolution-person", "entity-resolution", ["entity_id"], "/linked/people", ["person_id"], source_when={"field": "entity_kind", "equals": "person"}, cardinality="one_to_one", nulls="reject", resolution="required", meaning="Each person resolution row maps one issued person ID."),
        _rel("entity-resolution-org", "entity-resolution", ["entity_id"], "/linked/organizations", ["org_id"], source_when={"field": "entity_kind", "equals": "organization"}, cardinality="one_to_one", nulls="reject", resolution="required", meaning="Each organization resolution row maps one issued organization ID."),
        _rel("entity-resolution-current-person", "entity-resolution", ["current_entity_id"], "/linked/people", ["person_id"], source_when={"field": "entity_kind", "equals": "person"}, resolution="required", meaning="Each answering person resolution lands on a current person."),
        _rel("entity-resolution-current-org", "entity-resolution", ["current_entity_id"], "/linked/organizations", ["org_id"], source_when={"field": "entity_kind", "equals": "organization"}, resolution="required", meaning="Each answering organization resolution lands on a current organization."),
        _rel("projected-relationships-edges", "projected-relationships", ["relationship_key"], "/linked/entity-relationships", ["relationship_key"],
             cardinality="many_to_many", nulls="reject", resolution="required", meaning="Each projected relationship summarizes the episodes of one key."),
        *(
            _rel(f"projected-relationships-{role}-{tag}", "projected-relationships", [f"{role}_entity_id"], f"/linked/{target}", [key],
                 source_when={"field": f"{role}_kind", "equals": kind}, nulls="reject", resolution="required",
                 meaning=f"Each projected {role} lands on a current {kind}.")
            for role in ("subject", "object")
            for tag, kind, target, key in (("person", "person", "people", "person_id"), ("org", "organization", "organizations", "org_id"))
        ),
    ]

    l4_rels.append(_rel(
        "witness-appearance-decisions-events", "witness-appearance-decisions", ["decision_event_id"],
        "/source/identity-review-events", ["event_id"], cardinality="one_to_one", nulls="reject", resolution="required",
        meaning="Each answer row is one imported identity_review event."))
    l4_rels.extend([
        _rel("relationship-episodes-edges", "relationship-episodes", ["relationship_key"], "/linked/entity-relationships", ["relationship_key"],
             cardinality="many_to_many", nulls="reject", resolution="required", meaning="Each relationship episode summarizes contiguous assertions of one key."),
        *(
            _rel(f"relationship-episodes-{role}-{tag}", "relationship-episodes", [f"{role}_entity_id"], f"/linked/{target}", [key],
                 source_when={"field": f"{role}_kind", "equals": kind}, nulls="reject", resolution="required",
                 meaning=f"Each relationship episode {role} lands on a current {kind}.")
            for role in ("subject", "object")
            for tag, kind, target, key in (("person", "person", "people", "person_id"), ("org", "organization", "organizations", "org_id"))
        ),
    ])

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
                "projected_relationships": "/answers/projected-relationships",
            },
            "relationships": [
                f"{PROJECT_URN}:relationship:entity-identifiers-person",
            ],
            "parameters": AS_OF_PARAMETERS,
            "resultDataset": "person-crosswalk",
        },
        {
            "id": f"{PROJECT_URN}:recipe:organization-crosswalk",
            "sql": "sql/organization_crosswalk.sql",
            "dialect": "datafusion",
            "inputs": {
                "organizations": "/linked/organizations",
                "entity_identifiers": "/linked/entity-identifiers",
                "projected_relationships": "/answers/projected-relationships",
            },
            "relationships": [
                f"{PROJECT_URN}:relationship:entity-identifiers-org",
            ],
            "parameters": AS_OF_PARAMETERS,
            "resultDataset": "organization-crosswalk",
        },
        {
            "id": f"{PROJECT_URN}:recipe:entity-resolution",
            "sql": "sql/entity_resolution.sql",
            "dialect": "datafusion",
            # The resolution itself reads the spine and redirects; the other inputs
            # feed the identity guards carried as this dataset's ODCS quality rules.
            "inputs": {
                "government_units": "/linked/government-units",
                "government_unit_codes": "/linked/government-unit-codes",
                "government_unit_events": "/linked/government-unit-events",
                "people": "/linked/people",
                "organizations": "/linked/organizations",
                "entity_redirects": "/linked/entity-redirects",
                "entity_identifiers": "/linked/entity-identifiers",
                "entity_judgements": "/linked/entity-judgements",
                "entity_labels": "/linked/entity-labels",
                "entity_lifecycle_events": "/linked/entity-lifecycle-events",
                "entity_matches": "/linked/entity-matches",
                "federal_agencies": "/source/federal-agencies",
                "bundle_identifier_claims": "/source/bundle-identifier-claims",
            },
            "relationships": [
                f"{PROJECT_URN}:relationship:entity-redirects-current-person",
                f"{PROJECT_URN}:relationship:entity-redirects-current-org",
            ],
            "parameters": AS_OF_PARAMETERS,
            "resultDataset": "entity-resolution",
        },
        {
            "id": f"{PROJECT_URN}:recipe:relationship-episodes",
            "sql": "sql/relationship_episodes.sql",
            "dialect": "datafusion",
            "inputs": {
                "entity_relationships": "/linked/entity-relationships",
                "entity_identifiers": "/linked/entity-identifiers",
                "entity_redirects": "/linked/entity-redirects",
                "entity_judgements": "/linked/entity-judgements",
                "people": "/linked/people",
                "organizations": "/linked/organizations",
            },
            "relationships": [
                f"{PROJECT_URN}:relationship:entity-relationships-subject",
                f"{PROJECT_URN}:relationship:entity-relationships-object",
            ],
            "parameters": EPISODE_PARAMETERS,
            "resultDataset": "relationship-episodes",
        },
        {
            "id": f"{PROJECT_URN}:recipe:projected-relationships",
            "sql": "sql/projected_relationships.sql",
            "dialect": "datafusion",
            # The projection summarizes answers/relationship-episodes; entity_relationships, mentions,
            # identifiers, redirects, judgements and the spine feed preferred-asserter currency and the
            # relationship guards carried as ODCS quality rules.
            "inputs": {
                "relationship_episodes": "/answers/relationship-episodes",
                "entity_relationships": "/linked/entity-relationships",
                "relationship_mentions": "/source/relationship-mentions",
                "entity_identifiers": "/linked/entity-identifiers",
                "entity_redirects": "/linked/entity-redirects",
                "entity_judgements": "/linked/entity-judgements",
                "people": "/linked/people",
                "organizations": "/linked/organizations",
            },
            "relationships": [
                f"{PROJECT_URN}:relationship:entity-relationships-subject",
                f"{PROJECT_URN}:relationship:entity-relationships-object",
                f"{PROJECT_URN}:relationship:entity-relationships-object-mention",
            ],
            "parameters": AS_OF_PARAMETERS,
            "resultDataset": "projected-relationships",
        },
        {
            "id": f"{PROJECT_URN}:recipe:witness-appearance-decisions",
            "sql": "sql/witness_appearance_decisions.sql",
            "dialect": "datafusion",
            # The answer joins the decisions to the pinned CT appearances, meetings, the queue and (for its audience)
            # the pair's current judgement; judgements, the index and people feed the witness guards (ODCS rules).
            "inputs": {
                "identity_review_events": "/source/identity-review-events",
                "ct_witness_appearances": "/source/ct-witness-appearances",
                "ct_meetings": "/source/ct-meetings",
                "witness_public_mint_admissions": "/source/witness-public-mint-admissions",
                "review_queue": "/linked/review-queue",
                "entity_judgements": "/linked/entity-judgements",
                "entity_identifiers": "/linked/entity-identifiers",
                "people": "/linked/people",
            },
            "relationships": [
                f"{PROJECT_URN}:relationship:identity-review-events-appearance",
                f"{PROJECT_URN}:relationship:ct-witness-appearances-meeting",
            ],
            "parameters": AS_OF_PARAMETERS,
            "resultDataset": "witness-appearance-decisions",
        },
        *profile_recipes(),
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
            "purpose": "Sample rows for legislative, judicial, agency, procurement, corporate, tax, healthcare, campaign finance, and lobbying registry joins, and the complete pinned IRS exempt organization roster.",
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
            "purpose": "Person and organization spines with opaque issued IDs, the identifier index, judgement ledger, redirects, labels, lifecycle events, standing relationships, matches and human override evidence.",
            "product_type": "aggregate",
            "tables": l3_tables,
            "input_ports": [
                ("originals", f"{PROJECT_URN}:original", "/original/originals"),
                ("normalized-entity-names", f"{PROJECT_URN}:extracted", "/extracted/normalized-entity-names"),
                *((t["alias"], f"{PROJECT_URN}:source", f"/source/{t['alias']}") for t in l1_tables),
            ],
            "relationships": l3_rels,
            "recipes": [],
        },
        "answers": {
            "contract_file": "answers.odcs.json",
            "title": "SpicyEntities Cross-Domain Entity Crosswalks (L4)",
            "purpose": "Executable DataFusion SQL crosswalks projected from the identifier index, the ID resolution map, standing relationships projected to current entities, and the identity and relationship guards they carry.",
            "product_type": "consumer-aligned",
            "tables": l4_tables,
            "input_ports": [
                ("people", f"{PROJECT_URN}:linked", "/linked/people"),
                ("organizations", f"{PROJECT_URN}:linked", "/linked/organizations"),
                ("entity-identifiers", f"{PROJECT_URN}:linked", "/linked/entity-identifiers"),
                ("entity-relationships", f"{PROJECT_URN}:linked", "/linked/entity-relationships"),
                ("relationship-mentions", f"{PROJECT_URN}:source", "/source/relationship-mentions"),
                ("entity-redirects", f"{PROJECT_URN}:linked", "/linked/entity-redirects"),
                ("entity-judgements", f"{PROJECT_URN}:linked", "/linked/entity-judgements"),
                ("entity-labels", f"{PROJECT_URN}:linked", "/linked/entity-labels"),
                ("organization-history", f"{PROJECT_URN}:linked", "/linked/organization-history"),
                ("entity-lifecycle-events", f"{PROJECT_URN}:linked", "/linked/entity-lifecycle-events"),
                ("entity-matches", f"{PROJECT_URN}:linked", "/linked/entity-matches"),
                ("federal-agencies", f"{PROJECT_URN}:source", "/source/federal-agencies"),
                ("identity-review-events", f"{PROJECT_URN}:source", "/source/identity-review-events"),
                ("ct-witness-appearances", f"{PROJECT_URN}:source", "/source/ct-witness-appearances"),
                ("ct-meetings", f"{PROJECT_URN}:source", "/source/ct-meetings"),
                ("witness-public-mint-admissions", f"{PROJECT_URN}:source", "/source/witness-public-mint-admissions"),
                ("review-queue", f"{PROJECT_URN}:linked", "/linked/review-queue"),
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
                "zip_code": None,
                "ntee_code": "E11",
                "exempt_status": "01",
                "group_exemption_number": None,
                "affiliation_code": None,
                "snapshot_date": None,
                "source_locator": None,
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
            {
                "npi": "1999999927",
                "entity_type_code": "1",
                "provider_name": "Avery Example",
                "given_name": "Avery",
                "family_name": "Example",
                "credential_text": "D.O.",
                "practice_state": "OR",
                "practice_country": "US",
                "enumeration_date": date(2012, 3, 5),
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
    # A start date only where a rename creates the record (its successor_id succession). Receiving a merged,
    # split or transferred agency's functions dates the transfer, not the recipient's start (R7): that stays a
    # lifecycle event on the predecessor.
    started = {row["successor_id"]: row["succession_date"] for row in agencies if row["successor_id"] is not None}

    def one(row: Mapping[str, Any], system: str) -> str | None:
        values = row["extras"].get(system, ())
        return values[0][0] if len(values) == 1 else None

    return [
        {
            "agency_id": row["slug"],
            "fr_numeric_id": row["id"],
            "canonical_name": row["name"],
            "short_name": row["short_name"],
            "parent_agency_id": slugs[row["parent_id"]] if row["parent_id"] is not None else None,
            # The column holds a value only where the view bridges exactly one; CGAC is never stored bare
            # (source/agency-fiscal-codes carries it as a namespaced attribute).
            "treasury_cgac": None,
            "sam_fhorg_id": one(row, "federal_hierarchy_org"),
            "fpds_agency_code": one(row, "fpds_agency"),
            "agency_code": row["regulations_gov_code"],
            "successor_agency_id": slugs[row["successor_id"]] if row["successor_id"] is not None else None,
            "ecfr_slug": one(row, "ecfr_agency"),
            "status": "INACTIVE" if row["successor_id"] is not None or row["fate"] is not None else None,
            "start_date": date.fromisoformat(started[row["id"]]) if row["id"] in started else None,
            "end_date": (date.fromisoformat(row["succession_date"]) if row["succession_date"] else
                         date.fromisoformat(row["fate"]["date"]) if row["fate"] else None),
            "source_sha256": source_sha256,
        }
        for row in agencies
    ]


Anchor = tuple[str, str]  # (source_system, source_identifier) an entity's ID was issued for
SEED_ACTOR = "seed:constructed"
SEED_METHOD = "seed-fixture@4"


def apply_lda_retired_specs(
    out_specs: list[dict[str, Any]],
    person_idx_by_anchor: dict[Anchor, int],
    prior_redirect_targets: set[Anchor],
    retired_specs: Sequence[Mapping[str, Any]],
    cloned_anchors: set[Anchor],
) -> None:
    """Land Wave 3B retired person specs against the spine.

    An anchor already in the spine is replaced, and must be active: overwriting a retired spec would
    silently drop an earlier redirect. An absorbed lobbyist anchor that holds an issued ledger ID but
    is no longer a cluster anchor in this bundle joins the spine as a new retired row.
    """
    for ret_spec in retired_specs:
        sup_anchor = ret_spec["anchor"]
        if sup_anchor in prior_redirect_targets:
            raise ValueError(
                f"Wave 3B redirect for {sup_anchor} would create a 2-hop redirect chain; flatten first"
            )
        if sup_anchor in person_idx_by_anchor:
            idx = person_idx_by_anchor[sup_anchor]
            if out_specs[idx]["row"].get("status") != "active":
                raise ValueError(
                    f"Wave 3B retired spec anchor {sup_anchor} would overwrite a non-active spine spec"
                )
            out_specs[idx] = ret_spec  # type: ignore[assignment]
        elif ret_spec.get("absorbed_ledger_anchor"):
            person_idx_by_anchor[sup_anchor] = len(out_specs)
            out_specs.append(ret_spec)  # type: ignore[arg-type]
        else:
            raise ValueError(f"Wave 3B retired spec anchor {sup_anchor} not found in landed spine")
        cloned_anchors.add(sup_anchor)


def _person(anchor: Anchor, name: str, normalized: str, role: str, *, birth_year: int | None,
            identifiers: Sequence[Anchor], audience: str = "internal_evidence_only",
            status: str = "active") -> dict[str, Any]:
    """A person spec. People default to internal_evidence_only: publishing a person needs an explicit audience."""
    return {
        "kind": "person", "anchor": anchor,
        "row": {"canonical_name": name, "normalized_name": normalized, "birth_year": birth_year,
                "primary_role": role, "status": status, "audience": audience},
        "identifiers": [(system, value, (system, value) == anchor, None, None) for system, value in identifiers],
        "labels": [("canonical", name, None, None)],
    }


def _org(anchor: Anchor, name: str, kind: str, *, identifiers: Sequence[Anchor], state: str | None = None,
         country: str | None = "US", parent: Anchor | None = None,
         audience: str = "internal_evidence_only") -> dict[str, Any]:
    """An organization spec; publishing one needs an explicit audience, as for people."""
    return {
        "kind": "organization", "anchor": anchor,
        "row": {"canonical_name": name, "org_kind": kind, "state": state, "country": country,
                "status": "active", "audience": audience},
        "identifiers": [(system, value, (system, value) == anchor, None, None) for system, value in identifiers],
        "labels": [("canonical", name, None, None)],
        "parent": parent,
    }


# Identifier systems the view bridges onto an agency record besides its slug and regulations.gov code.
AGENCY_EXTRA_SYSTEMS = ("federal_hierarchy_org", "ecfr_agency", "opm_subelement", "fpds_agency", "lcnaf")

# Constitutional legislative chambers carried inside RefSpec's Federal Register agency view
# (fr_id 502 = U.S. House of Representatives). Classified as `legislative_body` symmetrically
# with United States Senate and United States Congress (connectors/congress_anchors.py);
# legislative-branch support agencies (Library of Congress, GAO, GPO, AOC, CBO, MedPAC)
# remain `federal_agency` (and GAO / Library of Congress are required by
# guard:sam-federal-registrations to stay `federal_agency` as parents of their SAM registrations).
LEGISLATIVE_BODY_AGENCY_SLUGS: frozenset[str] = frozenset({"u-s-house-of-representatives"})


def _agency_root(fr_id: int, by_fr: Mapping[int, Mapping[str, Any]]) -> Mapping[str, Any]:
    """The agency whose entity carries `fr_id`: the end of its rename chain."""
    row = by_fr[fr_id]
    while row["successor_id"] is not None:
        row = by_fr[row["successor_id"]]
    return row


def _agency_spec(row: Mapping[str, Any], by_fr: Mapping[int, Mapping[str, Any]],
                 predecessors: Mapping[int, Sequence[Mapping[str, Any]]]) -> dict[str, Any]:
    """One entity for an agency and every predecessor it was renamed from (REF-072 renames); a merge,
    split, transfer or termination the agency ended in sets its status, events and redirect, and an open succession
    adds its dated merged events alone (agencies.seed_agencies)."""
    chain, todo = [], [row]
    while todo:
        member = todo.pop()
        chain.append(member)
        todo.extend(predecessors.get(member["id"], ()))
    anchor = ("federal_agencies", row["slug"])
    parent = _agency_root(row["parent_id"], by_fr) if row["parent_id"] is not None else None
    # Federal agencies come from RefSpec's sealed registry view: real public bodies, published.
    org_kind = "legislative_body" if row["slug"] in LEGISLATIVE_BODY_AGENCY_SLUGS else "federal_agency"
    spec = _org(anchor, row["name"], org_kind, identifiers=[],
                parent=("federal_agencies", parent["slug"]) if parent else None, audience="publishable")
    spec["events"] = []
    for member in chain:
        ended = date.fromisoformat(member["succession_date"]) if member["succession_date"] else None
        began = date.fromisoformat(member["_renamed_on"]) if member.get("_renamed_on") else None
        spec["identifiers"].append(("federal_agencies", member["slug"], member is row, began, ended))
        spec["identifiers"].append(("federal_register_agency", str(member["id"]), False, began, ended))
        for code in member["regulations_gov_codes"]:  # E3 s14: multiple; a dual-code agency holds both
            spec["identifiers"].append(("regulations_gov_agency", code, False, began, ended))
        for system in AGENCY_EXTRA_SYSTEMS:
            for value, _, _ in member["extras"].get(system, ()):
                spec["identifiers"].append((system, value, False, began, ended))
        if member is not row:
            spec["labels"].append(("former", member["name"], began, ended))
            if member["short_name"] and member["short_name"] != member["name"]:  # ACTION's short name is its name
                spec["labels"].append(("former", member["short_name"], began, ended))
            spec["events"].append(("renamed", ended, None, member["succession_event_id"]))
    if row["short_name"]:
        spec["labels"].append(("short", row["short_name"], None, None))
    if (opened := row["open_succession"]) is not None:
        # Owner D: the merger is dated and walked (answers/entity-resolution.current_successor_entity_ids) while the
        # Federal Register still issues the original, so status, identifiers and redirects stay as they are.
        spec["events"] += [("merged", date.fromisoformat(opened["date"]),
                            ("federal_agencies", _agency_root(result, by_fr)["slug"]), opened["evidence"])
                           for result in opened["results"]]
    fate = row["fate"]
    if fate is not None:
        when = date.fromisoformat(fate["date"])
        targets = [("federal_agencies", _agency_root(result, by_fr)["slug"]) for result in fate["results"]]
        if fate["kind"] in ("transfer", "terminated"):
            # Named functions passed to another agency (or none, for a termination) and this one ended: inactive,
            # its records still answer.
            spec["row"]["status"] = "inactive"
            spec["events"].append(("deactivated", when, targets[0] if targets else None, fate["evidence"]))
        else:
            spec["row"]["status"] = fate["kind"]  # merged or split
            spec["events"] += [(fate["kind"], when, target, fate["evidence"]) for target in targets]
            if fate["kind"] == "merged":
                spec["redirect"] = (targets[0], "merged", when)
            # A retired entity's identifiers end with it (guard:index-names-current-entities).
            spec["identifiers"] = [(s, v, p, vf, vt if vt is not None and vt <= when else when)
                                   for s, v, p, vf, vt in spec["identifiers"]]
    return spec


def _agency_specs(agencies: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Resolve FR succession first. An FH component has an independent identity under its FR parent."""
    by_fr = {row["id"]: dict(row) for row in agencies}
    predecessors: dict[int, list[Mapping[str, Any]]] = {}
    for row in by_fr.values():
        if row["successor_id"] is not None:
            predecessors.setdefault(row["successor_id"], []).append(row)
            if by_fr[row["successor_id"]].setdefault("_renamed_on", row["succession_date"]) != row["succession_date"]:
                raise ValueError(f"Agency {row['successor_id']} takes renames on two dates")
    # A renamed agency's records belong to its successor's entity.
    specs = [_agency_spec(row, by_fr, predecessors) for row in by_fr.values() if row["successor_id"] is None]
    for row in by_fr.values():
        for component in row["components"]:
            anchor = ("federal_hierarchy_org", component["fh_id"])
            code = component["regulations_gov_code"]
            parent = _agency_root(row["id"], by_fr)
            spec = _org(anchor, component["name"], "federal_agency", audience="publishable",
                        parent=("federal_agencies", parent["slug"]),
                        identifiers=[anchor, ("regulations_gov_agency", code)])
            when = date.fromisoformat(component["renamed_on"])
            spec["labels"] = [
                ("canonical", component["name"], when, None),
                ("short", code, when, None),
                ("former", component["former_name"], None, when - timedelta(days=1)),
            ]
            evidence = f"{component['source_url']}#{component['source_sha256']}"
            spec["events"] = [("renamed", when, None, evidence)]
            specs.append(spec)
    return specs


def _entity_specs(agencies: Sequence[Mapping[str, Any]], uei: str, legal_business_name: str,
                  ledger: Ledger | None, pins: Pins, *, landing: Any = None,
                  witnesses: Any = None) -> list[dict[str, Any]]:
    """Seed entities keyed by issuance anchor; IDs come from the ledger, never from names.

    `ledger` is the one the caller resolves against (default: the repository ledger): the landing's issuance
    decisions read the same one (F2)."""
    specs = _agency_specs(agencies)
    morgan = ("bioguide", "X999992")
    # The constructed fixtures below (fictional people and organizations, X99999*/9999999*) exist to
    # exercise the guards, not to be published: they stay internal_evidence_only (ss-kssi R3). The
    # real people and schools of the Phase 2 landing carry their own audience.
    specs += [
        _person(("bioguide", "X999991"), "Avery Example", "avery example", "legislator", birth_year=1940,
                identifiers=[("bioguide", "X999991"), ("fec_candidate", "H8CA99991")]),
        _person(morgan, "Morgan E. Example", "morgan e example", "legislator", birth_year=1950,
                identifiers=[morgan, ("fec_candidate", "S8NY99992")]),
        # Issued for the FEC record before the Bioguide match; a duplicate redirected to Morgan.
        {**_person(("fec_candidate", "S8NY99992"), "Morgan E. Example", "morgan e example", "candidate",
                   birth_year=None, identifiers=[], status="duplicate"),
         "redirect": (morgan, "duplicate", date(2026, 11, 15)),
         "events": [("duplicate", date(2026, 11, 15), morgan, "seed judgement bioguide:X999992 = fec_candidate:S8NY99992")]},
        _person(("fjc", "999999991"), "Rowan E. Example Jr.", "rowan ellis example jr", "judge", birth_year=1955,
                identifiers=[("fjc", "999999991")]),
        _person(("fjc", "999999992"), "Quinn Lee Example", "quinn lee example", "judge", birth_year=1970,
                identifiers=[("fjc", "999999992")]),
        # Clinicians are private individuals; no affirmative publication rule exists, so the default holds.
        _person(("nppes", "1999999919"), "Sage T. Example", "sage taylor example", "clinician", birth_year=1969,
                identifiers=[("nppes", "1999999919")]),
        # Same name as the legislator; a different person who must stay distinct.
        _person(("nppes", "1999999927"), "Avery Example", "avery example", "clinician", birth_year=1982,
                identifiers=[("nppes", "1999999927")]),
        # 3M is real: RefSpec's pinned SAM public response, published as the registry publishes it.
        _org(("sam", uei), legal_business_name, "sam_registrant", identifiers=[("sam", uei)], country=None,
             audience="publishable"),
        _org(("sec", "9999999901"), "Example Manufacturing Company", "public_company", state="MN",
             identifiers=[("sec", "9999999901"), ("ein", "999999901"), ("lda_registrant", "999999902"),
                          ("lda_client", "999999904")]),
        _org(("ein", "999999902"), "Example Medical Association", "nonprofit", state="IL",
             identifiers=[("ein", "999999902"), ("lda_registrant", "999999901"), ("lda_client", "999999903")]),
        # The PAC shares its sponsor's EIN in practice; EIN stays with the sponsor and never merges them.
        # The sponsor is a connected-organization edge (seed_relationships), not a column.
        _org(("fec_committee", "C99999993"), "EXAMPLE MEDICAL ASSOCIATION POLITICAL ACTION COMMITTEE", "pac",
             identifiers=[("fec_committee", "C99999993")]),
        _org(("fec_committee", "C99999991"), "Avery Example for Congress", "pac", state="CA",
             identifiers=[("fec_committee", "C99999991")]),
        _org(("fec_committee", "C99999992"), "Friends of Morgan Example", "pac", state="NY",
             identifiers=[("fec_committee", "C99999992")]),
    ]
    # The Phase 2 bundles' entities (ss-kssi), beside the constructed fixtures above, and the witnesses minted on
    # demand (owner ruling 3 + person-identity-review/2). A witness identifier is admitted only when no other entity
    # holds it (the landing's one-owner rule; landing.Index for the bundles).
    cur_landing = landed(ledger, pins) if landing is None else landing
    specs += cur_landing.specs
    if agency_sam.CANDIDATES in pins:
        agency_sam.add_registrations(specs, pins)
    cur_witnesses = landed_witnesses(pins, ledger=ledger) if witnesses is None else witnesses
    witness_specs = cur_witnesses.specs
    held = {(spec["kind"], i[0], i[1]) for spec in specs for i in spec["identifiers"]}
    if clash := sorted(k for spec in witness_specs for i in spec["identifiers"] if (k := (spec["kind"], i[0], i[1])) in held):
        raise ValueError(f"{len(clash)} minted witness identifiers already belong to another entity, e.g. {clash[:3]}")
    return specs + witness_specs


def _registrants(specs: Sequence[Mapping[str, Any]], pins: Pins) -> RegistrantLanding:
    """The column-wise SAM/FEC/LDA landing, skipping every value an entity in `specs` already owns."""
    reserved = frozenset((system, value) for spec in specs for system, value, *_ in spec["identifiers"]
                         if system in BULK_SYSTEMS)
    return landed_registrants(tuple((system, _pattern(system).pattern) for system in BULK_SYSTEMS), reserved, pins)


def _combine_people_landings(
    parts: Sequence[PeopleLanding],
    extra_identifiers: Sequence[tuple[pa.Table, frozenset[str]]] = (),
) -> PeopleLanding:
    """Concatenate column-wise `PeopleLanding` tables across Wave 2/3 civic registries deterministically."""
    non_empty = [p for p in parts if p.entities.num_rows > 0]
    if not non_empty:
        return empty_people_landing()
    entities = _enforce_schema(pa.concat_tables([p.entities for p in non_empty]), _PRE_ENTITIES_SCHEMA)
    id_tables = [p.identifiers for p in non_empty]
    sources: set[str] = set().union(*(p.sources for p in non_empty))
    for tbl, tbl_sources in extra_identifiers:
        if tbl.num_rows > 0:
            id_tables.append(_enforce_schema(tbl, _PRE_IDENTIFIERS_SCHEMA))
            sources |= tbl_sources
    identifiers = _enforce_schema(pa.concat_tables(id_tables), _PRE_IDENTIFIERS_SCHEMA)
    entity_names = _enforce_schema(pa.concat_tables([p.entity_names for p in non_empty]), _PRE_NAMES_SCHEMA)
    labels = _enforce_schema(pa.concat_tables([p.labels for p in non_empty]), _PRE_LABELS_SCHEMA)
    queue = [row for p in non_empty for row in p.queue]
    stats: Counter[str] = Counter()
    for p in non_empty:
        stats.update(p.stats)
    return PeopleLanding(
        entities=entities,
        identifiers=identifiers,
        entity_names=entity_names,
        labels=labels,
        sources=frozenset(sources),
        queue=queue,
        stats=stats,
    )


def _rows_to_claims_table(rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return pa.table([pa.array([], type=f.type) for f in schema], schema=schema)
    return _enforce_schema(
        pa.table({f.name: pa.array([row.get(f.name) for row in rows], type=f.type) for f in schema}, schema=schema),
        schema,
    )


def _replace_source_sha256(table: pa.Table, digest: str) -> pa.Table:
    idx = table.schema.get_field_index("source_sha256")
    col = pa.array([digest] * table.num_rows, type=pa.string())
    return table.set_column(idx, pa.field("source_sha256", pa.string(), nullable=False), col)


@dataclass(slots=True)
class _Wave3Overlay:
    """Pure Wave 3+ (3A nominations + 3B LDA lobbyists + 3C CT official witnesses + 4A-1 FEC candidates
    + 2A WITNESS-LINKS-V2 + 2B WITNESS-PUBLIC-MINT) overlay on spine specs."""

    specs: list[dict[str, Any]]
    bulk_people: PeopleLanding
    extra_claims_py: list[dict[str, Any]] = field(default_factory=list)
    extra_claims_bulk: list[pa.Table] = field(default_factory=list)
    extra_claims_sources: frozenset[str] = frozenset()
    extra_judgements: list[dict[str, Any]] = field(default_factory=list)
    extra_edges_bulk: list[pa.Table] = field(default_factory=list)
    extra_edges_sources: frozenset[str] = frozenset()
    extra_mentions_bulk: list[pa.Table] = field(default_factory=list)
    extra_mentions_sources: frozenset[str] = frozenset()
    extra_queue: list[dict[str, Any]] = field(default_factory=list)
    extra_decided: dict[str, str] = field(default_factory=dict)
    wpm_admissions_bulk: pa.Table | None = None
    wpm_admissions_sources: frozenset[str] = frozenset()


def _apply_wave3_overlay(
    specs: Sequence[Mapping[str, Any]],
    landing: Any,
    witnesses: Any,
    ledger: Ledger | None,
    pins: Pins,
    *,
    as_of: str = "2026-11-22",
) -> _Wave3Overlay:
    """Apply Streams 3A (bulk exec officials + non-A3 links + edges), 3B (LDA lobbyists + 1-hop redirects),
    3C (link-only CT official witnesses), 4A-1 (FEC candidates), 2A (link-only WITNESS-LINKS-V2), and
    2B (corroborated WITNESS-PUBLIC-MINT) without mutating cached `landing.specs` or `witnesses.specs`."""
    from spicyentities.acquisitions.ct_official_witnesses import (
        build_ct_official_witnesses_landing,
        load_ct_official_witnesses_bundle,
    )
    from spicyentities.acquisitions.fec_candidates import (
        build_fec_candidates_landing,
        load_fec_candidates_bundle,
    )
    from spicyentities.acquisitions.lda_lobbyists import (
        BUNDLE_CLAIMS_SCHEMA,
        LDA_PIN_KEYS,
        build_lda_lobbyists_landing,
        load_lda_lobbyists_bundle,
    )
    from spicyentities.acquisitions.witness_links_v2 import (
        STRATUM_ORDER as WL2_STRATUM_ORDER,
        build_witness_links_v2_landing,
        load_witness_links_v2_bundle,
    )
    from spicyentities.acquisitions.witness_public_mint import (
        build_witness_public_mint_landing,
        load_witness_public_mint_bundle,
    )
    from spicyentities.acquisitions.witness_all_public_mint import (
        build_witness_all_public_mint_landing,
        load_witness_all_public_mint_bundle,
    )
    from spicyentities.acquisitions.witness_bio_expansion import (
        build_witness_bio_expansion_landing,
        load_witness_bio_expansion_bundle,
    )
    from spicyentities.acquisitions.witness_cleanup_recovery import (
        build_witness_cleanup_recovery_landing,
        load_witness_cleanup_recovery_bundle,
    )
    from spicyentities.acquisitions.witness_full_consolidation import (
        build_witness_full_consolidation_landing,
        load_witness_full_consolidation_bundle,
    )
    from spicyentities.acquisitions.witness_org_and_final_consolidation import (
        build_witness_org_consolidation_landing,
        load_witness_org_consolidation_bundle,
    )

    out_specs: list[dict[str, Any]] = list(specs)  # type: ignore[arg-type]
    person_idx_by_anchor: dict[tuple[str, str], int] = {
        spec["anchor"]: i for i, spec in enumerate(out_specs) if spec["kind"] == "person"
    }
    cloned_anchors: set[tuple[str, str]] = set()

    def _clone_spec(anchor: tuple[str, str]) -> dict[str, Any]:
        i = person_idx_by_anchor[anchor]
        if anchor not in cloned_anchors:
            orig = out_specs[i]
            out_specs[i] = {
                **orig,
                "row": dict(orig["row"]),
                "identifiers": list(orig["identifiers"]),
                "labels": list(orig["labels"]),
                **({"events": list(orig["events"])} if "events" in orig else {}),
            }
            cloned_anchors.add(anchor)
        return out_specs[i]

    extra_claims_py: list[dict[str, Any]] = []
    extra_claims_bulk: list[pa.Table] = []
    extra_claims_sources: set[str] = set()
    extra_judgements: list[dict[str, Any]] = []
    extra_edges_bulk: list[pa.Table] = []
    extra_edges_sources: set[str] = set()
    extra_mentions_bulk: list[pa.Table] = []
    extra_mentions_sources: set[str] = set()
    extra_queue: list[dict[str, Any]] = []
    extra_decided: dict[str, str] = {}

    cl_scdb = getattr(landing, "cl_scdb", None)
    nom = getattr(landing, "nominations", None)

    non_a3_extra_rows: list[dict[str, Any]] = []
    exec_extra_rows: list[dict[str, Any]] = []
    lda_extra_rows: list[dict[str, Any]] = []
    fec_extra_rows: list[dict[str, Any]] = []
    non_a3_extra_sources: set[str] = set()
    exec_extra_sources: set[str] = set()
    lda_extra_sources: set[str] = set()
    fec_extra_sources: set[str] = set()
    ct_official_wks: set[str] = set()
    extra_id_tables: list[tuple[pa.Table, frozenset[str]]] = []

    # --- Stream 3A bulk contributions (non-A3 extra IDs + claims, exec claims, appointed_to edges/mentions) ---
    if nom is not None:
        if nom.non_a3_identifiers:
            for id_row in nom.non_a3_identifiers:
                non_a3_extra_rows.append({
                    "anchor_system": id_row["target_system"],
                    "anchor_identifier": id_row["target_identifier"],
                    "source_system": id_row["source_system"],
                    "source_identifier": id_row["source_identifier"],
                    "is_primary": False,
                    "valid_from": id_row["valid_from"],
                    "valid_through": id_row["valid_through"],
                })
            non_a3_extra_sources |= nom.sources
            non_a3_claims = [c for c in nom.bridge_claims if c["holder_system"] == "courtlistener_person"]
            if non_a3_claims:
                extra_claims_bulk.append(_rows_to_claims_table(non_a3_claims, BUNDLE_CLAIMS_SCHEMA))
                extra_claims_sources |= nom.sources
        if nom.exec_claims.num_rows > 0:
            extra_claims_bulk.append(nom.exec_claims)
            extra_claims_sources |= nom.sources
        if nom.appointed_to_edges.num_rows > 0:
            extra_edges_bulk.append(nom.appointed_to_edges)
            extra_edges_sources |= nom.sources
        if nom.appointed_to_mentions.num_rows > 0:
            extra_mentions_bulk.append(nom.appointed_to_mentions)
            extra_mentions_sources |= nom.sources

    # Collect open witness quarantine identifiers once (used by both 3B taint and 3C witness_key reservation).
    open_quarantine_lda_ids: set[str] = set()
    open_quarantine_wks: set[str] = set()
    for qrow in getattr(witnesses, "queue", ()):
        if getattr(witnesses, "decided", {}).get(qrow["queue_id"]) != "owner-witness-quarantine-held":
            continue
        for sys_col, id_col in (
            ("left_source_system", "left_source_identifier"),
            ("right_source_system", "right_source_identifier"),
        ):
            if qrow.get(sys_col) == "lda_lobbyist" and qrow.get(id_col):
                open_quarantine_lda_ids.add(qrow[id_col])
            elif qrow.get(sys_col) == "ct_witness_appearance" and qrow.get(id_col):
                open_quarantine_wks.add(qrow[id_col])

    # --- Stream 3B: Full Registered Senate LDA Lobbyists & 1-Hop Redirects ---
    lda_people_landing = empty_people_landing()
    lda_required_pins = tuple(LDA_PIN_KEYS.values())
    lda_present_pins = [k for k in lda_required_pins if k in pins]
    if not lda_present_pins:
        lda_bundle = None
    elif len(lda_present_pins) != len(lda_required_pins):
        missing_lda = sorted(set(lda_required_pins) - set(lda_present_pins))
        raise ValueError(f"LDA-LOBBYISTS bundle pins incomplete; missing {missing_lda}")
    else:
        from spicyentities.acquisitions.lda_review import read_review, verify_landing

        lda_bundle = load_lda_lobbyists_bundle(pins, verify_receipts=True)
        verify_landing(lda_bundle, json.loads(pins.bytes(LDA_PIN_KEYS["receipts"])),
                       read_review(pins.bytes("lda-audit-alias")))
    if lda_bundle is not None:
        existing_spine_entities = [
            {
                "anchor": spec["anchor"],
                "canonical_name": spec["row"]["canonical_name"],
                "primary_role": spec["row"]["primary_role"],
                "audience": spec["row"]["audience"],
                "identifiers": [(s, v) for s, v, *_ in spec["identifiers"]],
            }
            for spec in out_specs
            if spec["kind"] == "person" and spec["row"]["status"] == "active"
        ]
        lda = build_lda_lobbyists_landing(
            lda_bundle,
            existing_spine_entities=existing_spine_entities,
            ledger=ledger,
            open_quarantine_lda_ids=open_quarantine_lda_ids,
        )
        lda_people_landing = lda.people_landing

        # Guard 1-hop invariant: no newly retired anchor may already be the target of a prior redirect.
        prior_redirect_targets = {
            spec["redirect"][0] for spec in out_specs if spec["kind"] == "person" and spec.get("redirect") is not None
        }
        apply_lda_retired_specs(
            out_specs, person_idx_by_anchor, prior_redirect_targets, lda.retired_specs, cloned_anchors
        )

        for target_anchor, new_aud in lda.entity_audience_overrides.items():
            if target_anchor not in person_idx_by_anchor:
                raise ValueError(f"Wave 3B audience override target {target_anchor} not found in landed spine")
            _clone_spec(target_anchor)["row"]["audience"] = new_aud

        for att in lda.existing_attachments:
            target_anchor = att["target_anchor"]
            if target_anchor not in person_idx_by_anchor:
                raise ValueError(f"Wave 3B attachment target {target_anchor} not found in landed spine")
            target_spec = _clone_spec(target_anchor)
            existing_pairs = {(s, v) for s, v, *_ in target_spec["identifiers"]}
            if (att["source_system"], att["source_identifier"]) not in existing_pairs:
                target_spec["identifiers"].append((att["source_system"], att["source_identifier"], False, None, None))

        # Partition 3B L1 claims cleanly between Python (spine lda_lobbyist holders) and Arrow (bulk net-new lobbyists)
        # so both build.py's Python L1 provenance check and _seed_data's bulk L1 check pass with zero duplicate claim_ids.
        spine_lda_ids = sorted({
            val
            for spec in out_specs
            if spec["kind"] == "person"
            for sys_name, val, *_ in spec["identifiers"]
            if sys_name == "lda_lobbyist"
        })
        if lda.claims_bulk.num_rows > 0:
            if spine_lda_ids:
                spine_arr = pa.array(spine_lda_ids, type=pa.string())
                in_spine_mask = pc.is_in(lda.claims_bulk["source_identifier"], value_set=spine_arr)
                extra_claims_py.extend(lda.claims_bulk.filter(in_spine_mask).to_pylist())
                bulk_part = lda.claims_bulk.filter(pc.invert(in_spine_mask))
            else:
                bulk_part = lda.claims_bulk
            if bulk_part.num_rows > 0:
                extra_claims_bulk.append(bulk_part)
                extra_claims_sources |= lda.sources

        extra_judgements.extend(lda.judgements)
        if lda.relationships_bulk.num_rows > 0:
            edges_sha = lda_bundle.source_sha_by_table["former_official_edges"]
            extra_edges_bulk.append(_replace_source_sha256(lda.relationships_bulk, edges_sha))
            extra_edges_sources |= {edges_sha}
        if lda.mentions_bulk.num_rows > 0:
            mentions_sha = lda_bundle.source_sha_by_table["former_official_mentions"]
            extra_mentions_bulk.append(_replace_source_sha256(lda.mentions_bulk, mentions_sha))
            extra_mentions_sources |= {mentions_sha}
        extra_queue.extend(lda.held_queue)
        extra_decided.update(lda.held_decided)

    # --- Stream 3C: Link-only CT Federal Civilian Official Witnesses (+0 new ledger IDs) ---
    ct_bundle = load_ct_official_witnesses_bundle(pins, verify_receipts=True)
    if ct_bundle is not None:
        spine_owner_by_ident: dict[tuple[str, str], tuple[str, str]] = {}
        non_a3_owner_by_ident: dict[tuple[str, str], tuple[str, str]] = {}
        exec_owner_by_ident: dict[tuple[str, str], tuple[str, str]] = {}
        existing_targets: set[tuple[str, str]] = set()
        target_audience_by_key: dict[tuple[str, str], str] = {}
        reserved_wks: set[str] = set(open_quarantine_wks)
        nomination_anchor_by_id: dict[str, str] = {}

        for spec in out_specs:
            if spec["kind"] != "person" or spec["row"]["status"] != "active":
                continue
            anchor = spec["anchor"]
            aud = spec["row"]["audience"]
            for sys_name, val, *_ in spec["identifiers"]:
                key = (sys_name, val)
                spine_owner_by_ident[key] = anchor
                existing_targets.add(key)
                target_audience_by_key[key] = aud
                if sys_name == "ct_witness_appearance":
                    reserved_wks.add(val)

        if cl_scdb is not None and cl_scdb.non_a3_people_landing.entities.num_rows > 0:
            non_a3_ent = cl_scdb.non_a3_people_landing.entities
            non_a3_aud = dict(zip(
                zip(non_a3_ent["anchor_system"].to_pylist(), non_a3_ent["anchor_identifier"].to_pylist(), strict=True),
                non_a3_ent["audience"].to_pylist(),
                strict=True,
            ))
            non_a3_ids = cl_scdb.non_a3_people_landing.identifiers
            for anc_sys, anc_id, src_sys, src_id in zip(
                non_a3_ids["anchor_system"].to_pylist(),
                non_a3_ids["anchor_identifier"].to_pylist(),
                non_a3_ids["source_system"].to_pylist(),
                non_a3_ids["source_identifier"].to_pylist(),
                strict=True,
            ):
                anc = (anc_sys, anc_id)
                key = (src_sys, src_id)
                non_a3_owner_by_ident[key] = anc
                existing_targets.add(key)
                target_audience_by_key[key] = non_a3_aud[anc]
            for row in non_a3_extra_rows:
                anc = (row["anchor_system"], row["anchor_identifier"])
                key = (row["source_system"], row["source_identifier"])
                non_a3_owner_by_ident[key] = anc
                existing_targets.add(key)
                target_audience_by_key[key] = non_a3_aud[anc]

        if nom is not None and nom.exec_people_landing.entities.num_rows > 0:
            exec_ent = nom.exec_people_landing.entities
            exec_aud = dict(zip(
                zip(exec_ent["anchor_system"].to_pylist(), exec_ent["anchor_identifier"].to_pylist(), strict=True),
                exec_ent["audience"].to_pylist(),
                strict=True,
            ))
            exec_ids = nom.exec_people_landing.identifiers
            for anc_sys, anc_id, src_sys, src_id in zip(
                exec_ids["anchor_system"].to_pylist(),
                exec_ids["anchor_identifier"].to_pylist(),
                exec_ids["source_system"].to_pylist(),
                exec_ids["source_identifier"].to_pylist(),
                strict=True,
            ):
                anc = (anc_sys, anc_id)
                key = (src_sys, src_id)
                exec_owner_by_ident[key] = anc
                existing_targets.add(key)
                target_audience_by_key[key] = exec_aud[anc]
                if src_sys == "senate_nomination" and anc_sys == "senate_nomination":
                    nomination_anchor_by_id[src_id] = anc_id

        ct = build_ct_official_witnesses_landing(
            ct_bundle,
            existing_targets=existing_targets,
            target_audience_by_key=target_audience_by_key,
            reserved_witness_keys=reserved_wks,
            nomination_anchor_by_id=nomination_anchor_by_id,
        )
        if ct.new_person_specs:
            raise ValueError(f"Wave 3C CT-OFFICIALS must be strictly link-only; got {len(ct.new_person_specs)} specs")

        ct_bulk_wks: set[str] = set()
        for id_row in ct.ct_identifiers:
            tkey = (id_row["target_system"], id_row["target_identifier"])
            wk = id_row["source_identifier"]
            ct_official_wks.add(wk)
            if tkey in spine_owner_by_ident:
                target_spec = _clone_spec(spine_owner_by_ident[tkey])
                existing_pairs = {(s, v) for s, v, *_ in target_spec["identifiers"]}
                if ("ct_witness_appearance", wk) not in existing_pairs:
                    target_spec["identifiers"].append(("ct_witness_appearance", wk, False, None, None))
            elif tkey in exec_owner_by_ident:
                anc = exec_owner_by_ident[tkey]
                exec_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                })
                exec_extra_sources |= ct.sources
                ct_bulk_wks.add(wk)
            elif tkey in non_a3_owner_by_ident:
                anc = non_a3_owner_by_ident[tkey]
                non_a3_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                })
                non_a3_extra_sources |= ct.sources
                ct_bulk_wks.add(wk)
            else:
                raise ValueError(f"Wave 3C CT-OFFICIALS target {tkey} not found in landed spine or bulk people")

        ct_bulk_claims: list[dict[str, Any]] = []
        for claim in ct.claims:
            if claim["source_identifier"] in ct_bulk_wks:
                ct_bulk_claims.append(claim)
            else:
                extra_claims_py.append(claim)
        if ct_bulk_claims:
            extra_claims_bulk.append(_rows_to_claims_table(ct_bulk_claims, BUNDLE_CLAIMS_SCHEMA))
            extra_claims_sources |= ct.sources
        extra_judgements.extend(ct.ct_judgements)

    # --- Stream 4A-1: Public FEC Federal Candidates (11-col PII allowlist, Splink dedupe, spine links) ---
    fec_people_landing = empty_people_landing()
    fec_bundle = load_fec_candidates_bundle(pins, verify_receipts=True)
    if fec_bundle is not None:
        fec_spine_entities: list[dict[str, Any]] = []
        fec_reserved_ids: set[str] = set()
        for spec in out_specs:
            if spec["kind"] != "person":
                continue
            if spec["anchor"][0] == "fec_candidate":
                fec_reserved_ids.add(spec["anchor"][1])
            for sys_name, val, *_ in spec["identifiers"]:
                if sys_name == "fec_candidate":
                    fec_reserved_ids.add(val)
            if spec["row"]["status"] == "active":
                fec_spine_entities.append({
                    "anchor": spec["anchor"],
                    "canonical_name": spec["row"]["canonical_name"],
                    "primary_role": spec["row"]["primary_role"],
                    "audience": spec["row"]["audience"],
                    "identifiers": [(s, v) for s, v, *_ in spec["identifiers"]],
                })
        fec = build_fec_candidates_landing(
            fec_bundle,
            existing_spine_entities=fec_spine_entities,
            reserved_fec_ids=fec_reserved_ids,
        )
        fec_people_landing = fec.people_landing
        for att in fec.spine_attachments:
            target_anchor = att["target_anchor"]
            if target_anchor not in person_idx_by_anchor:
                raise ValueError(f"Wave 4A-1 FEC spine-link target {target_anchor} not found in landed spine")
            target_spec = _clone_spec(target_anchor)
            existing_pairs = {(s, v) for s, v, *_ in target_spec["identifiers"]}
            if (att["source_system"], att["source_identifier"]) not in existing_pairs:
                target_spec["identifiers"].append(
                    (att["source_system"], att["source_identifier"], False, att["valid_from"], att["valid_through"])
                )
        extra_claims_py.extend(fec.spine_claims)
        if fec.claims_bulk.num_rows > 0:
            extra_claims_bulk.append(fec.claims_bulk)
            extra_claims_sources |= fec.sources
        extra_judgements.extend(fec.judgements)
        extra_queue.extend(fec.held_queue)
        extra_decided.update(fec.held_decided)

    # --- Stream 2A: Link-only WITNESS-LINKS-V2 (6 strata across all 5 spine pools, +0 new ledger IDs) ---
    wl2_bundle = load_witness_links_v2_bundle(pins, verify_receipts=True)
    wl2_wks: set[str] = set()
    if wl2_bundle is not None:
        needed_targets: set[tuple[str, str]] = set()
        for wl2_key in WL2_STRATUM_ORDER:
            wl2_tbl = wl2_bundle.table_by_key(wl2_key)
            if wl2_tbl.num_rows > 0:
                for ts, tid in zip(
                    wl2_tbl["target_system"].to_pylist(),
                    wl2_tbl["target_identifier"].to_pylist(),
                    strict=True,
                ):
                    needed_targets.add((str(ts), str(tid)))

        wl2_spine_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wl2_non_a3_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wl2_exec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wl2_lda_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wl2_fec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wl2_existing_entities: list[dict[str, Any]] = []
        wl2_reserved_wks: set[str] = set(open_quarantine_wks) | ct_official_wks
        wl2_quarantined_ids: set[tuple[str, str]] = {
            ("ct_witness_appearance", w) for w in open_quarantine_wks
        } | {
            ("lda_lobbyist", lid) for lid in open_quarantine_lda_ids
        }

        for spec in out_specs:
            if spec["kind"] != "person":
                continue
            anchor = spec["anchor"]
            if anchor[0] == "ct_witness_appearance":
                wl2_reserved_wks.add(anchor[1])
            spec_pairs: list[tuple[str, str]] = []
            matched_keys: list[tuple[str, str]] = []
            for sys_name, val, *_ in spec["identifiers"]:
                pair = (sys_name, val)
                spec_pairs.append(pair)
                if sys_name == "ct_witness_appearance":
                    wl2_reserved_wks.add(val)
                if pair in needed_targets:
                    matched_keys.append(pair)
            if matched_keys:
                for mk in matched_keys:
                    wl2_spine_owner[mk] = anchor
                wl2_existing_entities.append({
                    "anchor": anchor,
                    "status": spec["row"]["status"],
                    "primary_role": spec["row"]["primary_role"],
                    "audience": spec["row"]["audience"],
                    "identifiers": spec_pairs,
                })

        def _index_bulk_pool_for_wl2(
            pool: PeopleLanding | None,
            extra_rows: Sequence[Mapping[str, Any]],
            owner_map: dict[tuple[str, str], tuple[str, str]],
        ) -> None:
            if pool is None or pool.entities.num_rows == 0:
                return
            matched_anchors: set[tuple[str, str]] = set()
            ids_tbl = pool.identifiers
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    strict=True,
                ):
                    if src_sys == "ct_witness_appearance":
                        wl2_reserved_wks.add(src_id)
                    key = (src_sys, src_id)
                    if key in needed_targets:
                        anc = (anc_sys, anc_id)
                        owner_map[key] = anc
                        matched_anchors.add(anc)
            for erow in extra_rows:
                if erow["source_system"] == "ct_witness_appearance":
                    wl2_reserved_wks.add(erow["source_identifier"])
                key = (erow["source_system"], erow["source_identifier"])
                if key in needed_targets:
                    anc = (erow["anchor_system"], erow["anchor_identifier"])
                    owner_map[key] = anc
                    matched_anchors.add(anc)
            if not matched_anchors:
                return
            ids_by_anc: dict[tuple[str, str], list[tuple[str, str]]] = {a: [] for a in matched_anchors}
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    strict=True,
                ):
                    anc = (anc_sys, anc_id)
                    if anc in ids_by_anc:
                        ids_by_anc[anc].append((src_sys, src_id))
            for erow in extra_rows:
                anc = (erow["anchor_system"], erow["anchor_identifier"])
                if anc in ids_by_anc:
                    ids_by_anc[anc].append((erow["source_system"], erow["source_identifier"]))
            ent = pool.entities
            for anc_sys, anc_id, status, role, aud in zip(
                ent["anchor_system"].to_pylist(),
                ent["anchor_identifier"].to_pylist(),
                ent["status"].to_pylist(),
                ent["primary_role"].to_pylist(),
                ent["audience"].to_pylist(),
                strict=True,
            ):
                anc = (anc_sys, anc_id)
                if anc in matched_anchors:
                    wl2_existing_entities.append({
                        "anchor": anc,
                        "status": status,
                        "primary_role": role,
                        "audience": aud,
                        "identifiers": ids_by_anc[anc],
                    })

        _index_bulk_pool_for_wl2(
            cl_scdb.non_a3_people_landing if cl_scdb is not None else None,
            non_a3_extra_rows,
            wl2_non_a3_owner,
        )
        _index_bulk_pool_for_wl2(
            nom.exec_people_landing if nom is not None else None,
            exec_extra_rows,
            wl2_exec_owner,
        )
        _index_bulk_pool_for_wl2(lda_people_landing, lda_extra_rows, wl2_lda_owner)
        _index_bulk_pool_for_wl2(fec_people_landing, fec_extra_rows, wl2_fec_owner)

        wl2 = build_witness_links_v2_landing(
            wl2_bundle,
            existing_spine_entities=wl2_existing_entities,
            reserved_witness_keys=wl2_reserved_wks,
            quarantined_identifiers=wl2_quarantined_ids,
        )
        if wl2.new_person_specs:
            raise ValueError(
                f"Wave 2A WITNESS-LINKS-V2 must be strictly link-only; got {len(wl2.new_person_specs)} specs"
            )

        wl2_py_wks: set[str] = set()
        for id_row in wl2.ct_identifiers:
            tkey = (id_row["target_system"], id_row["target_identifier"])
            wk = id_row["source_identifier"]
            wl2_wks.add(wk)
            if tkey in wl2_spine_owner:
                target_spec = _clone_spec(wl2_spine_owner[tkey])
                existing_pairs = {(s, v) for s, v, *_ in target_spec["identifiers"]}
                if ("ct_witness_appearance", wk) not in existing_pairs:
                    target_spec["identifiers"].append(("ct_witness_appearance", wk, False, None, None))
                wl2_py_wks.add(wk)
            elif tkey in wl2_non_a3_owner:
                anc = wl2_non_a3_owner[tkey]
                non_a3_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                })
                non_a3_extra_sources |= wl2.sources
            elif tkey in wl2_exec_owner:
                anc = wl2_exec_owner[tkey]
                exec_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                })
                exec_extra_sources |= wl2.sources
            elif tkey in wl2_lda_owner:
                anc = wl2_lda_owner[tkey]
                lda_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                })
                lda_extra_sources |= wl2.sources
            elif tkey in wl2_fec_owner:
                anc = wl2_fec_owner[tkey]
                fec_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                })
                fec_extra_sources |= wl2.sources
            else:
                raise ValueError(f"Wave 2A WITNESS-LINKS-V2 target {tkey} not found in landed spine or bulk people")

        if wl2.claims.num_rows > 0:
            if wl2_py_wks:
                py_wk_arr = pa.array(sorted(wl2_py_wks), type=pa.string())
                in_py_mask = pc.is_in(wl2.claims["source_identifier"], value_set=py_wk_arr)
                py_slice = wl2.claims.filter(in_py_mask)
                bulk_slice = wl2.claims.filter(pc.invert(in_py_mask))
                if py_slice.num_rows + bulk_slice.num_rows != wl2.claims.num_rows:
                    raise ValueError("Wave 2A WITNESS-LINKS-V2 claims partition mismatch")
                if py_slice.num_rows > 0:
                    extra_claims_py.extend(py_slice.to_pylist())
                if bulk_slice.num_rows > 0:
                    extra_claims_bulk.append(bulk_slice)
                    extra_claims_sources |= wl2.sources
            else:
                extra_claims_bulk.append(wl2.claims)
                extra_claims_sources |= wl2.sources
        extra_judgements.extend(wl2.ct_judgements)

    # --- Stream 2B: Corroborated Public Witness Mint (Tier 2C public officials & Tier 2D repeat/bio witnesses) ---
    wpm_people_landing = empty_people_landing()
    wpm_admissions_bulk: pa.Table | None = None
    wpm_admissions_sources: frozenset[str] = frozenset()
    wpm_bundle = load_witness_public_mint_bundle(pins, verify_receipts=True)
    if wpm_bundle is not None:
        wpm_reserved_wks: set[str] = set(open_quarantine_wks) | ct_official_wks | wl2_wks
        for spec in out_specs:
            if spec["kind"] != "person":
                continue
            if spec["anchor"][0] == "ct_witness_appearance":
                wpm_reserved_wks.add(spec["anchor"][1])
            for sys_name, val, *_ in spec["identifiers"]:
                if sys_name == "ct_witness_appearance":
                    wpm_reserved_wks.add(val)
        wpm = build_witness_public_mint_landing(
            wpm_bundle,
            reserved_witness_keys=wpm_reserved_wks,
            as_of=date.fromisoformat(as_of),
        )
        wpm_people_landing = wpm.people_landing
        if wpm.claims_bulk.num_rows > 0:
            extra_claims_bulk.append(wpm.claims_bulk)
            extra_claims_sources |= wpm.sources
        extra_judgements.extend(wpm.judgements)
        extra_queue.extend(wpm.held_queue)
        extra_decided.update(wpm.held_decided)
        if wpm.admissions.num_rows > 0:
            wpm_admissions_bulk = wpm.admissions
            wpm_admissions_sources = (
                frozenset(wpm.sources)
                | frozenset(wpm.admissions["source_sha256"].unique().to_pylist())
            )

    # --- Stream 3 (seed-v36): Bio-Signal & Verified 3B-A Witness Expansion (Slice 3A links + Slice 3B mints) ---
    wbe_people_landing = empty_people_landing()
    wpm_extra_rows: list[dict[str, Any]] = []
    wpm_extra_sources: set[str] = set()
    wbe_bundle = load_witness_bio_expansion_bundle(pins, verify_receipts=True)
    if wbe_bundle is not None:
        wbe_needed_targets: set[tuple[str, str]] = set()
        for tbl in (
            wbe_bundle.contact_hmac_links,
            wbe_bundle.domain_bar_orcid_links,
            wbe_bundle.career_org_links,
        ):
            if tbl.num_rows == 0:
                continue
            for ts, ti in zip(
                tbl["target_system"].to_pylist(),
                tbl["target_identifier"].to_pylist(),
                strict=True,
            ):
                wbe_needed_targets.add((ts, ti))

        wbe_reserved_wks: set[str] = set(open_quarantine_wks) | ct_official_wks | wl2_wks
        wbe_quarantined_ids: set[tuple[str, str]] = {
            ("ct_witness_appearance", w) for w in open_quarantine_wks
        } | {
            ("lda_lobbyist", lid) for lid in open_quarantine_lda_ids
        }
        wbe_target_index: dict[tuple[str, str], dict[str, Any]] = {}
        wbe_spine_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wbe_non_a3_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wbe_exec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wbe_lda_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wbe_fec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wbe_wpm_owner: dict[tuple[str, str], tuple[str, str]] = {}

        for spec in out_specs:
            if spec["kind"] != "person":
                continue
            anchor = spec["anchor"]
            if anchor[0] == "ct_witness_appearance":
                wbe_reserved_wks.add(anchor[1])
            spec_pairs: list[tuple[str, str]] = []
            matched_keys: list[tuple[str, str]] = []
            for sys_name, val, *_ in spec["identifiers"]:
                pair = (sys_name, val)
                spec_pairs.append(pair)
                if sys_name == "ct_witness_appearance":
                    wbe_reserved_wks.add(val)
                if pair in wbe_needed_targets:
                    matched_keys.append(pair)
            if matched_keys:
                ent_info = {
                    "anchor": anchor,
                    "status": spec["row"]["status"],
                    "primary_role": spec["row"]["primary_role"],
                    "audience": spec["row"]["audience"],
                    "identifiers": spec_pairs,
                }
                for mk in matched_keys:
                    wbe_spine_owner[mk] = anchor
                    wbe_target_index[mk] = ent_info

        def _index_bulk_pool_for_wbe(
            pool: PeopleLanding | None,
            extra_rows: Sequence[Mapping[str, Any]],
            owner_map: dict[tuple[str, str], tuple[str, str]],
        ) -> None:
            if pool is None or pool.entities.num_rows == 0:
                return
            matched_anchors: set[tuple[str, str]] = set()
            key_to_anc: dict[tuple[str, str], tuple[str, str]] = {}
            ids_tbl = pool.identifiers
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    strict=True,
                ):
                    if src_sys == "ct_witness_appearance":
                        wbe_reserved_wks.add(src_id)
                    key = (src_sys, src_id)
                    if key in wbe_needed_targets:
                        anc = (anc_sys, anc_id)
                        owner_map[key] = anc
                        key_to_anc[key] = anc
                        matched_anchors.add(anc)
            for erow in extra_rows:
                if erow["source_system"] == "ct_witness_appearance":
                    wbe_reserved_wks.add(erow["source_identifier"])
                key = (erow["source_system"], erow["source_identifier"])
                if key in wbe_needed_targets:
                    anc = (erow["anchor_system"], erow["anchor_identifier"])
                    owner_map[key] = anc
                    key_to_anc[key] = anc
                    matched_anchors.add(anc)
            if not matched_anchors:
                return
            ids_by_anc: dict[tuple[str, str], list[tuple[str, str]]] = {a: [] for a in matched_anchors}
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    strict=True,
                ):
                    anc = (anc_sys, anc_id)
                    if anc in ids_by_anc:
                        ids_by_anc[anc].append((src_sys, src_id))
            for erow in extra_rows:
                anc = (erow["anchor_system"], erow["anchor_identifier"])
                if anc in ids_by_anc:
                    ids_by_anc[anc].append((erow["source_system"], erow["source_identifier"]))
            ent = pool.entities
            ent_by_anc: dict[tuple[str, str], dict[str, Any]] = {}
            for anc_sys, anc_id, status, role, aud in zip(
                ent["anchor_system"].to_pylist(),
                ent["anchor_identifier"].to_pylist(),
                ent["status"].to_pylist(),
                ent["primary_role"].to_pylist(),
                ent["audience"].to_pylist(),
                strict=True,
            ):
                anc = (anc_sys, anc_id)
                if anc in matched_anchors:
                    ent_by_anc[anc] = {
                        "anchor": anc,
                        "status": status,
                        "primary_role": role,
                        "audience": aud,
                        "identifiers": ids_by_anc[anc],
                    }
            for key, anc in key_to_anc.items():
                if anc in ent_by_anc:
                    wbe_target_index[key] = ent_by_anc[anc]

        _index_bulk_pool_for_wbe(
            cl_scdb.non_a3_people_landing if cl_scdb is not None else None,
            non_a3_extra_rows,
            wbe_non_a3_owner,
        )
        _index_bulk_pool_for_wbe(
            nom.exec_people_landing if nom is not None else None,
            exec_extra_rows,
            wbe_exec_owner,
        )
        _index_bulk_pool_for_wbe(lda_people_landing, lda_extra_rows, wbe_lda_owner)
        _index_bulk_pool_for_wbe(fec_people_landing, fec_extra_rows, wbe_fec_owner)
        _index_bulk_pool_for_wbe(wpm_people_landing, (), wbe_wpm_owner)

        wbe = build_witness_bio_expansion_landing(
            wbe_bundle,
            existing_target_index=wbe_target_index,
            reserved_witness_keys=wbe_reserved_wks,
            quarantined_identifiers=wbe_quarantined_ids,
            as_of=date.fromisoformat(as_of),
        )

        # Slice 3A link-only attachments (+0 ledger IDs)
        wbe_py_wks: set[str] = set()
        for id_row in wbe.link_identifiers:
            tkey = (id_row["target_system"], id_row["target_identifier"])
            wk = id_row["source_identifier"]
            vf = id_row["valid_from"]
            if tkey in wbe_spine_owner:
                target_spec = _clone_spec(wbe_spine_owner[tkey])
                existing_pairs = {(s, v) for s, v, *_ in target_spec["identifiers"]}
                if ("ct_witness_appearance", wk) not in existing_pairs:
                    target_spec["identifiers"].append(("ct_witness_appearance", wk, False, vf, None))
                wbe_py_wks.add(wk)
            elif tkey in wbe_non_a3_owner:
                anc = wbe_non_a3_owner[tkey]
                non_a3_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                non_a3_extra_sources |= wbe.sources
            elif tkey in wbe_exec_owner:
                anc = wbe_exec_owner[tkey]
                exec_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                exec_extra_sources |= wbe.sources
            elif tkey in wbe_lda_owner:
                anc = wbe_lda_owner[tkey]
                lda_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                lda_extra_sources |= wbe.sources
            elif tkey in wbe_fec_owner:
                anc = wbe_fec_owner[tkey]
                fec_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                fec_extra_sources |= wbe.sources
            elif tkey in wbe_wpm_owner:
                anc = wbe_wpm_owner[tkey]
                wpm_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                wpm_extra_sources |= wbe.sources
            else:
                raise ValueError(f"Wave 3 WITNESS-BIO-EXPANSION target {tkey} not found in landed spine or bulk people")

        if wbe.link_claims.num_rows > 0:
            if wbe_py_wks:
                py_wk_arr = pa.array(sorted(wbe_py_wks), type=pa.string())
                in_py_mask = pc.is_in(wbe.link_claims["source_identifier"], value_set=py_wk_arr)
                py_slice = wbe.link_claims.filter(in_py_mask)
                bulk_slice = wbe.link_claims.filter(pc.invert(in_py_mask))
                if py_slice.num_rows > 0:
                    extra_claims_py.extend(py_slice.to_pylist())
                if bulk_slice.num_rows > 0:
                    extra_claims_bulk.append(bulk_slice)
                    extra_claims_sources |= wbe.sources
            else:
                extra_claims_bulk.append(wbe.link_claims)
                extra_claims_sources |= wbe.sources
        extra_judgements.extend(wbe.link_judgements)

        # Slice 3B corroborated public witness mints & L1 internal admissions
        wbe_people_landing = wbe.people_landing
        if wbe.mint_claims_bulk.num_rows > 0:
            extra_claims_bulk.append(wbe.mint_claims_bulk)
            extra_claims_sources |= wbe.sources
        extra_judgements.extend(wbe.mint_judgements)
        extra_queue.extend(wbe.held_queue)
        extra_decided.update(wbe.held_decided)
        if wbe.admissions.num_rows > 0:
            if wpm_admissions_bulk is not None and wpm_admissions_bulk.num_rows > 0:
                combined_adm = pa.concat_tables([wpm_admissions_bulk, wbe.admissions])
                wpm_admissions_bulk = combined_adm.take(pc.sort_indices(combined_adm["anchor_witness_key"]))
            else:
                wpm_admissions_bulk = wbe.admissions
            wpm_admissions_sources = (
                frozenset(wpm_admissions_sources)
                | frozenset(wbe.sources)
                | frozenset(wbe.admissions["source_sha256"].unique().to_pylist())
            )

    # --- Stream 4 (seed-v37): All Clean Human Congressional Witness Public Mint (Passes 1, 2, & 3) ---
    wapm_people_landing = empty_people_landing()
    wbe_extra_rows: list[dict[str, Any]] = []
    wbe_extra_sources: set[str] = set()
    wapm_bundle = load_witness_all_public_mint_bundle(pins, verify_receipts=True)
    if wapm_bundle is not None:
        wapm_needed_targets: set[tuple[str, str]] = set()
        if wapm_bundle.existing_links.num_rows > 0:
            for ts, ti in zip(
                wapm_bundle.existing_links["target_system"].to_pylist(),
                wapm_bundle.existing_links["target_identifier"].to_pylist(),
                strict=True,
            ):
                wapm_needed_targets.add((ts, ti))

        wapm_reserved_wks: set[str] = set(open_quarantine_wks) | ct_official_wks | wl2_wks
        wapm_quarantined_ids: set[tuple[str, str]] = {
            ("ct_witness_appearance", w) for w in open_quarantine_wks
        } | {
            ("lda_lobbyist", lid) for lid in open_quarantine_lda_ids
        }
        wapm_target_index: dict[tuple[str, str], dict[str, Any]] = {}
        wapm_spine_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wapm_non_a3_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wapm_exec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wapm_lda_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wapm_fec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wapm_wpm_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wapm_wbe_owner: dict[tuple[str, str], tuple[str, str]] = {}

        for spec in out_specs:
            if spec["kind"] != "person":
                continue
            anchor = spec["anchor"]
            if anchor[0] == "ct_witness_appearance":
                wapm_reserved_wks.add(anchor[1])
            spec_pairs: list[tuple[str, str]] = []
            matched_keys: list[tuple[str, str]] = []
            for sys_name, val, *_ in spec["identifiers"]:
                pair = (sys_name, val)
                spec_pairs.append(pair)
                if sys_name == "ct_witness_appearance":
                    wapm_reserved_wks.add(val)
                if pair in wapm_needed_targets:
                    matched_keys.append(pair)
            if matched_keys:
                ent_info = {
                    "anchor": anchor,
                    "status": spec["row"]["status"],
                    "primary_role": spec["row"]["primary_role"],
                    "audience": spec["row"]["audience"],
                    "identifiers": spec_pairs,
                }
                for mk in matched_keys:
                    wapm_spine_owner[mk] = anchor
                    wapm_target_index[mk] = ent_info

        def _index_bulk_pool_for_wapm(
            pool: PeopleLanding | None,
            extra_rows: Sequence[Mapping[str, Any]],
            owner_map: dict[tuple[str, str], tuple[str, str]],
        ) -> None:
            if pool is None or pool.entities.num_rows == 0:
                return
            matched_anchors: set[tuple[str, str]] = set()
            key_to_anc: dict[tuple[str, str], tuple[str, str]] = {}
            ids_tbl = pool.identifiers
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    strict=True,
                ):
                    if src_sys == "ct_witness_appearance":
                        wapm_reserved_wks.add(src_id)
                    key = (src_sys, src_id)
                    if key in wapm_needed_targets:
                        anc = (anc_sys, anc_id)
                        owner_map[key] = anc
                        key_to_anc[key] = anc
                        matched_anchors.add(anc)
            for erow in extra_rows:
                if erow["source_system"] == "ct_witness_appearance":
                    wapm_reserved_wks.add(erow["source_identifier"])
                key = (erow["source_system"], erow["source_identifier"])
                if key in wapm_needed_targets:
                    anc = (erow["anchor_system"], erow["anchor_identifier"])
                    owner_map[key] = anc
                    key_to_anc[key] = anc
                    matched_anchors.add(anc)
            if not matched_anchors:
                return
            ids_by_anc: dict[tuple[str, str], list[tuple[str, str]]] = {a: [] for a in matched_anchors}
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    strict=True,
                ):
                    anc = (anc_sys, anc_id)
                    if anc in ids_by_anc:
                        ids_by_anc[anc].append((src_sys, src_id))
            for erow in extra_rows:
                anc = (erow["anchor_system"], erow["anchor_identifier"])
                if anc in ids_by_anc:
                    ids_by_anc[anc].append((erow["source_system"], erow["source_identifier"]))
            ent = pool.entities
            ent_by_anc: dict[tuple[str, str], dict[str, Any]] = {}
            for anc_sys, anc_id, status, role, aud in zip(
                ent["anchor_system"].to_pylist(),
                ent["anchor_identifier"].to_pylist(),
                ent["status"].to_pylist(),
                ent["primary_role"].to_pylist(),
                ent["audience"].to_pylist(),
                strict=True,
            ):
                anc = (anc_sys, anc_id)
                if anc in matched_anchors:
                    ent_by_anc[anc] = {
                        "anchor": anc,
                        "status": status,
                        "primary_role": role,
                        "audience": aud,
                        "identifiers": ids_by_anc[anc],
                    }
            for key, anc in key_to_anc.items():
                if anc in ent_by_anc:
                    wapm_target_index[key] = ent_by_anc[anc]

        _index_bulk_pool_for_wapm(
            cl_scdb.non_a3_people_landing if cl_scdb is not None else None,
            non_a3_extra_rows,
            wapm_non_a3_owner,
        )
        _index_bulk_pool_for_wapm(
            nom.exec_people_landing if nom is not None else None,
            exec_extra_rows,
            wapm_exec_owner,
        )
        _index_bulk_pool_for_wapm(lda_people_landing, lda_extra_rows, wapm_lda_owner)
        _index_bulk_pool_for_wapm(fec_people_landing, fec_extra_rows, wapm_fec_owner)
        _index_bulk_pool_for_wapm(wpm_people_landing, wpm_extra_rows, wapm_wpm_owner)
        _index_bulk_pool_for_wapm(wbe_people_landing, wbe_extra_rows, wapm_wbe_owner)

        wapm = build_witness_all_public_mint_landing(
            wapm_bundle,
            existing_target_index=wapm_target_index,
            reserved_witness_keys=wapm_reserved_wks,
            quarantined_identifiers=wapm_quarantined_ids,
            as_of=date.fromisoformat(as_of),
        )

        # Pass 1 link-only attachments (+0 ledger IDs)
        wapm_py_wks: set[str] = set()
        for id_row in wapm.link_identifiers:
            tkey = (id_row["target_system"], id_row["target_identifier"])
            wk = id_row["source_identifier"]
            vf = id_row["valid_from"]
            if tkey in wapm_spine_owner:
                target_spec = _clone_spec(wapm_spine_owner[tkey])
                existing_pairs = {(s, v) for s, v, *_ in target_spec["identifiers"]}
                if ("ct_witness_appearance", wk) not in existing_pairs:
                    target_spec["identifiers"].append(("ct_witness_appearance", wk, False, vf, None))
                wapm_py_wks.add(wk)
            elif tkey in wapm_non_a3_owner:
                anc = wapm_non_a3_owner[tkey]
                non_a3_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                non_a3_extra_sources |= wapm.sources
            elif tkey in wapm_exec_owner:
                anc = wapm_exec_owner[tkey]
                exec_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                exec_extra_sources |= wapm.sources
            elif tkey in wapm_lda_owner:
                anc = wapm_lda_owner[tkey]
                lda_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                lda_extra_sources |= wapm.sources
            elif tkey in wapm_fec_owner:
                anc = wapm_fec_owner[tkey]
                fec_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                fec_extra_sources |= wapm.sources
            elif tkey in wapm_wpm_owner:
                anc = wapm_wpm_owner[tkey]
                wpm_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                wpm_extra_sources |= wapm.sources
            elif tkey in wapm_wbe_owner:
                anc = wapm_wbe_owner[tkey]
                wbe_extra_rows.append({
                    "anchor_system": anc[0],
                    "anchor_identifier": anc[1],
                    "source_system": "ct_witness_appearance",
                    "source_identifier": wk,
                    "is_primary": False,
                    "valid_from": vf,
                    "valid_through": None,
                })
                wbe_extra_sources |= wapm.sources
            else:
                raise ValueError(f"Wave 4 WITNESS-ALL-PUBLIC-MINT target {tkey} not found in landed spine or bulk people")

        if wapm.link_claims.num_rows > 0:
            if wapm_py_wks:
                py_wk_arr = pa.array(sorted(wapm_py_wks), type=pa.string())
                in_py_mask = pc.is_in(wapm.link_claims["source_identifier"], value_set=py_wk_arr)
                py_slice = wapm.link_claims.filter(in_py_mask)
                bulk_slice = wapm.link_claims.filter(pc.invert(in_py_mask))
                if py_slice.num_rows > 0:
                    extra_claims_py.extend(py_slice.to_pylist())
                if bulk_slice.num_rows > 0:
                    extra_claims_bulk.append(bulk_slice)
                    extra_claims_sources |= wapm.sources
            else:
                extra_claims_bulk.append(wapm.link_claims)
                extra_claims_sources |= wapm.sources
        extra_judgements.extend(wapm.link_judgements)

        # Pass 2 & Pass 3 clean public witness mints & L1 internal admissions
        wapm_people_landing = wapm.people_landing
        if wapm.mint_claims_bulk.num_rows > 0:
            extra_claims_bulk.append(wapm.mint_claims_bulk)
            extra_claims_sources |= wapm.sources
        extra_judgements.extend(wapm.mint_judgements)
        extra_queue.extend(wapm.held_queue)
        extra_decided.update(wapm.held_decided)
        if wapm.admissions.num_rows > 0:
            if wpm_admissions_bulk is not None and wpm_admissions_bulk.num_rows > 0:
                combined_adm = pa.concat_tables([wpm_admissions_bulk, wapm.admissions])
                wpm_admissions_bulk = combined_adm.take(pc.sort_indices(combined_adm["anchor_witness_key"]))
            else:
                wpm_admissions_bulk = wapm.admissions
            wpm_admissions_sources = (
                frozenset(wpm_admissions_sources)
                | frozenset(wapm.sources)
                | frozenset(wapm.admissions["source_sha256"].unique().to_pylist())
            )

    # --- Stream 5 (seed-v38): Witness Cleanup, Verified Duplicate Consolidation & Dirty-Row Recovery ---
    wcr_people_landing = empty_people_landing()
    wapm_extra_rows: list[dict[str, Any]] = []
    wapm_extra_sources: set[str] = set()
    wcr_bundle = load_witness_cleanup_recovery_bundle(pins, verify_receipts=True)
    if wcr_bundle is not None:
        wcr_needed_targets: set[tuple[str, str]] = set()
        for row in wcr_bundle.merge_redirects.to_pylist():
            wcr_needed_targets.add((row["superseded_anchor_system"], row["superseded_anchor_identifier"]))
            wcr_needed_targets.add((row["surviving_anchor_system"], row["surviving_anchor_identifier"]))
        if wcr_bundle.existing_links.num_rows > 0:
            for ts, ti in zip(
                wcr_bundle.existing_links["target_system"].to_pylist(),
                wcr_bundle.existing_links["target_identifier"].to_pylist(),
                strict=True,
            ):
                wcr_needed_targets.add((ts, ti))

        wcr_reserved_wks: set[str] = set(open_quarantine_wks) | ct_official_wks | wl2_wks
        wcr_quarantined_ids: set[tuple[str, str]] = {
            ("ct_witness_appearance", w) for w in open_quarantine_wks
        } | {
            ("lda_lobbyist", lid) for lid in open_quarantine_lda_ids
        }
        wcr_target_index: dict[tuple[str, str], dict[str, Any]] = {}
        wcr_spine_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wcr_non_a3_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wcr_exec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wcr_lda_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wcr_fec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wcr_wpm_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wcr_wbe_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wcr_wapm_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wcr_valid_from_by_id: dict[tuple[str, str], date | None] = {}

        for spec in out_specs:
            if spec["kind"] != "person":
                continue
            anchor = spec["anchor"]
            if anchor[0] == "ct_witness_appearance":
                wcr_reserved_wks.add(anchor[1])
            spec_pairs: list[tuple[str, str]] = []
            matched_keys: list[tuple[str, str]] = []
            for sys_name, val, _ip, vf, *_ in spec["identifiers"]:
                pair = (sys_name, val)
                spec_pairs.append(pair)
                wcr_valid_from_by_id[pair] = vf
                if sys_name == "ct_witness_appearance":
                    wcr_reserved_wks.add(val)
                if pair in wcr_needed_targets:
                    matched_keys.append(pair)
            if anchor in wcr_needed_targets and anchor not in matched_keys:
                matched_keys.append(anchor)
            if matched_keys:
                ent_info = {
                    "anchor": anchor,
                    "status": spec["row"]["status"],
                    "primary_role": spec["row"]["primary_role"],
                    "audience": spec["row"]["audience"],
                    "identifiers": spec_pairs,
                }
                for mk in matched_keys:
                    wcr_spine_owner[mk] = anchor
                    wcr_target_index[mk] = ent_info

        def _index_bulk_pool_for_wcr(
            pool: PeopleLanding | None,
            extra_rows: Sequence[Mapping[str, Any]],
            owner_map: dict[tuple[str, str], tuple[str, str]],
        ) -> None:
            if pool is None or pool.entities.num_rows == 0:
                return
            matched_anchors: set[tuple[str, str]] = set()
            key_to_anc: dict[tuple[str, str], tuple[str, str]] = {}
            ids_tbl = pool.identifiers
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id, vf in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    ids_tbl["valid_from"].to_pylist(),
                    strict=True,
                ):
                    if src_sys == "ct_witness_appearance":
                        wcr_reserved_wks.add(src_id)
                    key = (src_sys, src_id)
                    anc = (anc_sys, anc_id)
                    if key in wcr_needed_targets or anc in wcr_needed_targets:
                        wcr_valid_from_by_id[key] = vf
                        owner_map[key] = anc
                        owner_map[anc] = anc
                        key_to_anc[key] = anc
                        key_to_anc[anc] = anc
                        matched_anchors.add(anc)
            for erow in extra_rows:
                if erow["source_system"] == "ct_witness_appearance":
                    wcr_reserved_wks.add(erow["source_identifier"])
                key = (erow["source_system"], erow["source_identifier"])
                anc = (erow["anchor_system"], erow["anchor_identifier"])
                if key in wcr_needed_targets or anc in wcr_needed_targets:
                    wcr_valid_from_by_id[key] = erow["valid_from"]
                    owner_map[key] = anc
                    owner_map[anc] = anc
                    key_to_anc[key] = anc
                    key_to_anc[anc] = anc
                    matched_anchors.add(anc)
            if not matched_anchors:
                return
            ids_by_anc: dict[tuple[str, str], list[tuple[str, str]]] = {a: [] for a in matched_anchors}
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id, vf in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    ids_tbl["valid_from"].to_pylist(),
                    strict=True,
                ):
                    anc = (anc_sys, anc_id)
                    if anc in ids_by_anc:
                        ids_by_anc[anc].append((src_sys, src_id))
                        wcr_valid_from_by_id[(src_sys, src_id)] = vf
            for erow in extra_rows:
                anc = (erow["anchor_system"], erow["anchor_identifier"])
                if anc in ids_by_anc:
                    ids_by_anc[anc].append((erow["source_system"], erow["source_identifier"]))
                    wcr_valid_from_by_id[(erow["source_system"], erow["source_identifier"])] = erow["valid_from"]
            ent = pool.entities
            ent_by_anc: dict[tuple[str, str], dict[str, Any]] = {}
            for anc_sys, anc_id, status, role, aud in zip(
                ent["anchor_system"].to_pylist(),
                ent["anchor_identifier"].to_pylist(),
                ent["status"].to_pylist(),
                ent["primary_role"].to_pylist(),
                ent["audience"].to_pylist(),
                strict=True,
            ):
                anc = (anc_sys, anc_id)
                if anc in matched_anchors:
                    ent_by_anc[anc] = {
                        "anchor": anc,
                        "status": status,
                        "primary_role": role,
                        "audience": aud,
                        "identifiers": ids_by_anc[anc],
                    }
            for key, anc in key_to_anc.items():
                if anc in ent_by_anc:
                    wcr_target_index[key] = ent_by_anc[anc]

        _index_bulk_pool_for_wcr(
            cl_scdb.non_a3_people_landing if cl_scdb is not None else None,
            non_a3_extra_rows,
            wcr_non_a3_owner,
        )
        _index_bulk_pool_for_wcr(
            nom.exec_people_landing if nom is not None else None,
            exec_extra_rows,
            wcr_exec_owner,
        )
        _index_bulk_pool_for_wcr(lda_people_landing, lda_extra_rows, wcr_lda_owner)
        _index_bulk_pool_for_wcr(fec_people_landing, fec_extra_rows, wcr_fec_owner)
        _index_bulk_pool_for_wcr(wpm_people_landing, wpm_extra_rows, wcr_wpm_owner)
        _index_bulk_pool_for_wcr(wbe_people_landing, wbe_extra_rows, wcr_wbe_owner)
        _index_bulk_pool_for_wcr(wapm_people_landing, wapm_extra_rows, wcr_wapm_owner)

        wcr = build_witness_cleanup_recovery_landing(
            wcr_bundle,
            existing_target_index=wcr_target_index,
            reserved_witness_keys=wcr_reserved_wks,
            quarantined_identifiers=wcr_quarantined_ids,
            as_of=date.fromisoformat(as_of),
        )

        # Apply Wave 5 1-hop duplicate consolidation redirects across out_specs & bulk pools
        wcr_retired_anchors: set[tuple[str, str]] = {spec["anchor"] for spec in wcr.redirect_specs}
        if wcr_retired_anchors:
            prior_redirect_targets = {
                spec["redirect"][0] for spec in out_specs if spec["kind"] == "person" and spec.get("redirect") is not None
            }
            for sup_anc in wcr_retired_anchors:
                if sup_anc in prior_redirect_targets:
                    raise ValueError(f"Wave 5 redirect for {sup_anc} would create a 2-hop redirect chain")

            def _drop_retired_from_pool(pool: PeopleLanding) -> PeopleLanding:
                if pool.entities.num_rows == 0:
                    return pool
                def _flt(tbl: pa.Table) -> pa.Table:
                    if tbl.num_rows == 0:
                        return tbl
                    keep = [
                        (s, i) not in wcr_retired_anchors
                        for s, i in zip(
                            tbl["anchor_system"].to_pylist(),
                            tbl["anchor_identifier"].to_pylist(),
                            strict=True,
                        )
                    ]
                    return tbl if all(keep) else tbl.filter(pa.array(keep, type=pa.bool_()))
                return PeopleLanding(
                    entities=_flt(pool.entities),
                    identifiers=_flt(pool.identifiers),
                    entity_names=_flt(pool.entity_names),
                    labels=_flt(pool.labels),
                    sources=pool.sources,
                    queue=pool.queue,
                    stats=pool.stats,
                )

            if cl_scdb is not None and cl_scdb.non_a3_people_landing.entities.num_rows > 0:
                cl_scdb.non_a3_people_landing = _drop_retired_from_pool(cl_scdb.non_a3_people_landing)
            if nom is not None and nom.exec_people_landing.entities.num_rows > 0:
                nom.exec_people_landing = _drop_retired_from_pool(nom.exec_people_landing)
            lda_people_landing = _drop_retired_from_pool(lda_people_landing)
            fec_people_landing = _drop_retired_from_pool(fec_people_landing)
            wpm_people_landing = _drop_retired_from_pool(wpm_people_landing)
            wbe_people_landing = _drop_retired_from_pool(wbe_people_landing)
            wapm_people_landing = _drop_retired_from_pool(wapm_people_landing)

            for rows_list in (
                non_a3_extra_rows, exec_extra_rows, lda_extra_rows, fec_extra_rows,
                wpm_extra_rows, wbe_extra_rows, wapm_extra_rows,
            ):
                if rows_list:
                    rows_list[:] = [
                        r for r in rows_list
                        if (r["anchor_system"], r["anchor_identifier"]) not in wcr_retired_anchors
                    ]

            for ret_spec in wcr.redirect_specs:
                sup_anc = ret_spec["anchor"]
                if sup_anc in person_idx_by_anchor:
                    out_specs[person_idx_by_anchor[sup_anc]] = ret_spec
                    cloned_anchors.add(sup_anc)
                else:
                    person_idx_by_anchor[sup_anc] = len(out_specs)
                    out_specs.append(ret_spec)
                    cloned_anchors.add(sup_anc)

        def _attach_wcr_id(tkey: tuple[str, str], s_sys: str, s_id: str, vf: date | None) -> bool:
            """Attach `(s_sys, s_id)` to target owner; returns True if target lives in out_specs."""
            if tkey in wcr_spine_owner:
                target_spec = _clone_spec(wcr_spine_owner[tkey])
                existing_pairs = {(s, v) for s, v, *_ in target_spec["identifiers"]}
                if (s_sys, s_id) not in existing_pairs:
                    target_spec["identifiers"].append((s_sys, s_id, False, vf, None))
                return True
            for owner_map, rows_list, src_set in (
                (wcr_non_a3_owner, non_a3_extra_rows, non_a3_extra_sources),
                (wcr_exec_owner, exec_extra_rows, exec_extra_sources),
                (wcr_lda_owner, lda_extra_rows, lda_extra_sources),
                (wcr_fec_owner, fec_extra_rows, fec_extra_sources),
                (wcr_wpm_owner, wpm_extra_rows, wpm_extra_sources),
                (wcr_wbe_owner, wbe_extra_rows, wbe_extra_sources),
                (wcr_wapm_owner, wapm_extra_rows, wapm_extra_sources),
            ):
                if tkey in owner_map:
                    anc = owner_map[tkey]
                    rows_list.append({
                        "anchor_system": anc[0],
                        "anchor_identifier": anc[1],
                        "source_system": s_sys,
                        "source_identifier": s_id,
                        "is_primary": False,
                        "valid_from": vf,
                        "valid_through": None,
                    })
                    src_set |= wcr.sources
                    return False
            raise ValueError(f"Wave 5 WITNESS-CLEANUP-RECOVERY target {tkey} not found in landed spine or bulk people")

        for att in wcr.redirect_attachments:
            pair = (att["source_system"], att["source_identifier"])
            _attach_wcr_id(att["target_anchor"], pair[0], pair[1], wcr_valid_from_by_id.get(pair))
        extra_judgements.extend(wcr.merge_judgements)

        wcr_py_wks: set[str] = set()
        for id_row in wcr.link_identifiers:
            tkey = (id_row["target_system"], id_row["target_identifier"])
            wk = id_row["source_identifier"]
            if _attach_wcr_id(tkey, "ct_witness_appearance", wk, id_row["valid_from"]):
                wcr_py_wks.add(wk)

        if wcr.link_claims.num_rows > 0:
            if wcr_py_wks:
                py_wk_arr = pa.array(sorted(wcr_py_wks), type=pa.string())
                in_py_mask = pc.is_in(wcr.link_claims["source_identifier"], value_set=py_wk_arr)
                py_slice = wcr.link_claims.filter(in_py_mask)
                bulk_slice = wcr.link_claims.filter(pc.invert(in_py_mask))
                if py_slice.num_rows > 0:
                    extra_claims_py.extend(py_slice.to_pylist())
                if bulk_slice.num_rows > 0:
                    extra_claims_bulk.append(bulk_slice)
                    extra_claims_sources |= wcr.sources
            else:
                extra_claims_bulk.append(wcr.link_claims)
                extra_claims_sources |= wcr.sources
        extra_judgements.extend(wcr.link_judgements)

        wcr_people_landing = wcr.people_landing
        if wcr.mint_claims_bulk.num_rows > 0:
            extra_claims_bulk.append(wcr.mint_claims_bulk)
            extra_claims_sources |= wcr.sources
        extra_judgements.extend(wcr.mint_judgements)
        extra_queue.extend(wcr.held_queue)
        extra_decided.update(wcr.held_decided)
        if wcr.admissions.num_rows > 0:
            if wpm_admissions_bulk is not None and wpm_admissions_bulk.num_rows > 0:
                combined_adm = pa.concat_tables([wpm_admissions_bulk, wcr.admissions])
                wpm_admissions_bulk = combined_adm.take(pc.sort_indices(combined_adm["anchor_witness_key"]))
            else:
                wpm_admissions_bulk = wcr.admissions
            wpm_admissions_sources = (
                frozenset(wpm_admissions_sources)
                | frozenset(wcr.sources)
                | frozenset(wcr.admissions["source_sha256"].unique().to_pylist())
            )

    # --- Stream 6 (seed-v39): Catalog-Wide Witness Profile Consolidation & Final Recovery ---
    wfc_people_landing = empty_people_landing()
    wcr_extra_rows: list[dict[str, Any]] = []
    wcr_extra_sources: set[str] = set()
    wfc_bundle = load_witness_full_consolidation_bundle(pins, verify_receipts=True)
    if wfc_bundle is not None:
        wfc_needed_targets: set[tuple[str, str]] = set()
        for row in wfc_bundle.merge_redirects.to_pylist():
            wfc_needed_targets.add((row["superseded_anchor_system"], row["superseded_anchor_identifier"]))
            wfc_needed_targets.add((row["surviving_anchor_system"], row["surviving_anchor_identifier"]))
        if wfc_bundle.existing_links.num_rows > 0:
            for ts, ti in zip(
                wfc_bundle.existing_links["target_system"].to_pylist(),
                wfc_bundle.existing_links["target_identifier"].to_pylist(),
                strict=True,
            ):
                wfc_needed_targets.add((ts, ti))

        wfc_reserved_wks: set[str] = set(open_quarantine_wks) | ct_official_wks | wl2_wks
        wfc_quarantined_ids: set[tuple[str, str]] = {
            ("ct_witness_appearance", w) for w in open_quarantine_wks
        } | {
            ("lda_lobbyist", lid) for lid in open_quarantine_lda_ids
        }
        wfc_target_index: dict[tuple[str, str], dict[str, Any]] = {}
        wfc_spine_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wfc_non_a3_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wfc_exec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wfc_lda_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wfc_fec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wfc_wpm_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wfc_wbe_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wfc_wapm_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wfc_wcr_owner: dict[tuple[str, str], tuple[str, str]] = {}
        wfc_valid_from_by_id: dict[tuple[str, str], date | None] = {}

        for spec in out_specs:
            if spec["kind"] != "person":
                continue
            anchor = spec["anchor"]
            if anchor[0] == "ct_witness_appearance":
                wfc_reserved_wks.add(anchor[1])
            spec_pairs: list[tuple[str, str]] = []
            matched_keys: list[tuple[str, str]] = []
            is_active_spec = spec["row"]["status"] == "active"
            for sys_name, val, _ip, vf, *_ in spec["identifiers"]:
                pair = (sys_name, val)
                spec_pairs.append(pair)
                wfc_valid_from_by_id[pair] = vf
                if sys_name == "ct_witness_appearance":
                    wfc_reserved_wks.add(val)
                if is_active_spec and pair in wfc_needed_targets:
                    matched_keys.append(pair)
            if is_active_spec and anchor in wfc_needed_targets and anchor not in matched_keys:
                matched_keys.append(anchor)
            if matched_keys:
                ent_info = {
                    "anchor": anchor,
                    "status": spec["row"]["status"],
                    "primary_role": spec["row"]["primary_role"],
                    "audience": spec["row"]["audience"],
                    "identifiers": spec_pairs,
                }
                for mk in matched_keys:
                    wfc_spine_owner[mk] = anchor
                    wfc_target_index[mk] = ent_info

        def _index_bulk_pool_for_wfc(
            pool: PeopleLanding | None,
            extra_rows: Sequence[Mapping[str, Any]],
            owner_map: dict[tuple[str, str], tuple[str, str]],
        ) -> None:
            if pool is None or pool.entities.num_rows == 0:
                return
            matched_anchors: set[tuple[str, str]] = set()
            key_to_anc: dict[tuple[str, str], tuple[str, str]] = {}
            ids_tbl = pool.identifiers
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id, vf in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    ids_tbl["valid_from"].to_pylist(),
                    strict=True,
                ):
                    if src_sys == "ct_witness_appearance":
                        wfc_reserved_wks.add(src_id)
                    key = (src_sys, src_id)
                    anc = (anc_sys, anc_id)
                    if key in wfc_needed_targets or anc in wfc_needed_targets:
                        wfc_valid_from_by_id[key] = vf
                        owner_map[key] = anc
                        owner_map[anc] = anc
                        key_to_anc[key] = anc
                        key_to_anc[anc] = anc
                        matched_anchors.add(anc)
            for erow in extra_rows:
                if erow["source_system"] == "ct_witness_appearance":
                    wfc_reserved_wks.add(erow["source_identifier"])
                key = (erow["source_system"], erow["source_identifier"])
                anc = (erow["anchor_system"], erow["anchor_identifier"])
                if key in wfc_needed_targets or anc in wfc_needed_targets:
                    wfc_valid_from_by_id[key] = erow["valid_from"]
                    owner_map[key] = anc
                    owner_map[anc] = anc
                    key_to_anc[key] = anc
                    key_to_anc[anc] = anc
                    matched_anchors.add(anc)
            if not matched_anchors:
                return
            ids_by_anc: dict[tuple[str, str], list[tuple[str, str]]] = {a: [] for a in matched_anchors}
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id, vf in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    ids_tbl["valid_from"].to_pylist(),
                    strict=True,
                ):
                    anc = (anc_sys, anc_id)
                    if anc in ids_by_anc:
                        ids_by_anc[anc].append((src_sys, src_id))
                        wfc_valid_from_by_id[(src_sys, src_id)] = vf
            for erow in extra_rows:
                anc = (erow["anchor_system"], erow["anchor_identifier"])
                if anc in ids_by_anc:
                    ids_by_anc[anc].append((erow["source_system"], erow["source_identifier"]))
                    wfc_valid_from_by_id[(erow["source_system"], erow["source_identifier"])] = erow["valid_from"]
            ent = pool.entities
            ent_by_anc: dict[tuple[str, str], dict[str, Any]] = {}
            for anc_sys, anc_id, status, role, aud in zip(
                ent["anchor_system"].to_pylist(),
                ent["anchor_identifier"].to_pylist(),
                ent["status"].to_pylist(),
                ent["primary_role"].to_pylist(),
                ent["audience"].to_pylist(),
                strict=True,
            ):
                anc = (anc_sys, anc_id)
                if anc in matched_anchors:
                    ent_by_anc[anc] = {
                        "anchor": anc,
                        "status": status,
                        "primary_role": role,
                        "audience": aud,
                        "identifiers": ids_by_anc[anc],
                    }
            for key, anc in key_to_anc.items():
                if anc in ent_by_anc:
                    wfc_target_index[key] = ent_by_anc[anc]

        _index_bulk_pool_for_wfc(
            cl_scdb.non_a3_people_landing if cl_scdb is not None else None,
            non_a3_extra_rows,
            wfc_non_a3_owner,
        )
        _index_bulk_pool_for_wfc(
            nom.exec_people_landing if nom is not None else None,
            exec_extra_rows,
            wfc_exec_owner,
        )
        _index_bulk_pool_for_wfc(lda_people_landing, lda_extra_rows, wfc_lda_owner)
        _index_bulk_pool_for_wfc(fec_people_landing, fec_extra_rows, wfc_fec_owner)
        _index_bulk_pool_for_wfc(wpm_people_landing, wpm_extra_rows, wfc_wpm_owner)
        _index_bulk_pool_for_wfc(wbe_people_landing, wbe_extra_rows, wfc_wbe_owner)
        _index_bulk_pool_for_wfc(wapm_people_landing, wapm_extra_rows, wfc_wapm_owner)
        _index_bulk_pool_for_wfc(wcr_people_landing, wcr_extra_rows, wfc_wcr_owner)

        wfc = build_witness_full_consolidation_landing(
            wfc_bundle,
            existing_target_index=wfc_target_index,
            reserved_witness_keys=wfc_reserved_wks,
            quarantined_identifiers=wfc_quarantined_ids,
            as_of=date.fromisoformat(as_of),
        )

        # Apply Wave 6 strictly 1-hop duplicate consolidation redirects across out_specs & all 8 bulk pools
        wfc_retired_anchors: set[tuple[str, str]] = {spec["anchor"] for spec in wfc.redirect_specs}
        if wfc_retired_anchors:
            prior_redirect_targets = {
                spec["redirect"][0] for spec in out_specs if spec["kind"] == "person" and spec.get("redirect") is not None
            }
            for sup_anc in wfc_retired_anchors:
                if sup_anc in prior_redirect_targets:
                    raise ValueError(f"Wave 6 redirect for {sup_anc} would create a 2-hop redirect chain")

            def _drop_wfc_retired_from_pool(pool: PeopleLanding) -> PeopleLanding:
                if pool.entities.num_rows == 0:
                    return pool
                def _flt(tbl: pa.Table) -> pa.Table:
                    if tbl.num_rows == 0:
                        return tbl
                    keep = [
                        (s, i) not in wfc_retired_anchors
                        for s, i in zip(
                            tbl["anchor_system"].to_pylist(),
                            tbl["anchor_identifier"].to_pylist(),
                            strict=True,
                        )
                    ]
                    return tbl if all(keep) else tbl.filter(pa.array(keep, type=pa.bool_()))
                return PeopleLanding(
                    entities=_flt(pool.entities),
                    identifiers=_flt(pool.identifiers),
                    entity_names=_flt(pool.entity_names),
                    labels=_flt(pool.labels),
                    sources=pool.sources,
                    queue=pool.queue,
                    stats=pool.stats,
                )

            if cl_scdb is not None and cl_scdb.non_a3_people_landing.entities.num_rows > 0:
                cl_scdb.non_a3_people_landing = _drop_wfc_retired_from_pool(cl_scdb.non_a3_people_landing)
            if nom is not None and nom.exec_people_landing.entities.num_rows > 0:
                nom.exec_people_landing = _drop_wfc_retired_from_pool(nom.exec_people_landing)
            lda_people_landing = _drop_wfc_retired_from_pool(lda_people_landing)
            fec_people_landing = _drop_wfc_retired_from_pool(fec_people_landing)
            wpm_people_landing = _drop_wfc_retired_from_pool(wpm_people_landing)
            wbe_people_landing = _drop_wfc_retired_from_pool(wbe_people_landing)
            wapm_people_landing = _drop_wfc_retired_from_pool(wapm_people_landing)
            wcr_people_landing = _drop_wfc_retired_from_pool(wcr_people_landing)

            for rows_list in (
                non_a3_extra_rows, exec_extra_rows, lda_extra_rows, fec_extra_rows,
                wpm_extra_rows, wbe_extra_rows, wapm_extra_rows, wcr_extra_rows,
            ):
                if rows_list:
                    rows_list[:] = [
                        r for r in rows_list
                        if (r["anchor_system"], r["anchor_identifier"]) not in wfc_retired_anchors
                    ]

            for ret_spec in wfc.redirect_specs:
                sup_anc = ret_spec["anchor"]
                if sup_anc in person_idx_by_anchor:
                    out_specs[person_idx_by_anchor[sup_anc]] = ret_spec
                    cloned_anchors.add(sup_anc)
                else:
                    person_idx_by_anchor[sup_anc] = len(out_specs)
                    out_specs.append(ret_spec)
                    cloned_anchors.add(sup_anc)

        def _attach_wfc_id(tkey: tuple[str, str], s_sys: str, s_id: str, vf: date | None) -> bool:
            """Attach `(s_sys, s_id)` to target owner; returns True if target lives in out_specs."""
            if tkey in wfc_spine_owner:
                target_spec = _clone_spec(wfc_spine_owner[tkey])
                existing_pairs = {(s, v) for s, v, *_ in target_spec["identifiers"]}
                if (s_sys, s_id) not in existing_pairs:
                    target_spec["identifiers"].append((s_sys, s_id, False, vf, None))
                return True
            for owner_map, rows_list, src_set in (
                (wfc_non_a3_owner, non_a3_extra_rows, non_a3_extra_sources),
                (wfc_exec_owner, exec_extra_rows, exec_extra_sources),
                (wfc_lda_owner, lda_extra_rows, lda_extra_sources),
                (wfc_fec_owner, fec_extra_rows, fec_extra_sources),
                (wfc_wpm_owner, wpm_extra_rows, wpm_extra_sources),
                (wfc_wbe_owner, wbe_extra_rows, wbe_extra_sources),
                (wfc_wapm_owner, wapm_extra_rows, wapm_extra_sources),
                (wfc_wcr_owner, wcr_extra_rows, wcr_extra_sources),
            ):
                if tkey in owner_map:
                    anc = owner_map[tkey]
                    rows_list.append({
                        "anchor_system": anc[0],
                        "anchor_identifier": anc[1],
                        "source_system": s_sys,
                        "source_identifier": s_id,
                        "is_primary": False,
                        "valid_from": vf,
                        "valid_through": None,
                    })
                    src_set |= wfc.sources
                    return False
            raise ValueError(f"Wave 6 WITNESS-FULL-CONSOLIDATION target {tkey} not found in landed spine or bulk people")

        for att in wfc.redirect_attachments:
            pair = (att["source_system"], att["source_identifier"])
            _attach_wfc_id(att["target_anchor"], pair[0], pair[1], wfc_valid_from_by_id.get(pair))
        extra_judgements.extend(wfc.merge_judgements)

        wfc_py_wks: set[str] = set()
        for id_row in wfc.link_identifiers:
            tkey = (id_row["target_system"], id_row["target_identifier"])
            wk = id_row["source_identifier"]
            if _attach_wfc_id(tkey, "ct_witness_appearance", wk, id_row["valid_from"]):
                wfc_py_wks.add(wk)

        if wfc.link_claims.num_rows > 0:
            if wfc_py_wks:
                py_wk_arr = pa.array(sorted(wfc_py_wks), type=pa.string())
                in_py_mask = pc.is_in(wfc.link_claims["source_identifier"], value_set=py_wk_arr)
                py_slice = wfc.link_claims.filter(in_py_mask)
                bulk_slice = wfc.link_claims.filter(pc.invert(in_py_mask))
                if py_slice.num_rows > 0:
                    extra_claims_py.extend(py_slice.to_pylist())
                if bulk_slice.num_rows > 0:
                    extra_claims_bulk.append(bulk_slice)
                    extra_claims_sources |= wfc.sources
            else:
                extra_claims_bulk.append(wfc.link_claims)
                extra_claims_sources |= wfc.sources
        extra_judgements.extend(wfc.link_judgements)

        wfc_people_landing = wfc.people_landing
        if wfc.mint_claims_bulk.num_rows > 0:
            extra_claims_bulk.append(wfc.mint_claims_bulk)
            extra_claims_sources |= wfc.sources
        extra_judgements.extend(wfc.mint_judgements)
        extra_queue.extend(wfc.held_queue)
        extra_decided.update(wfc.held_decided)
        if wfc.admissions.num_rows > 0:
            if wpm_admissions_bulk is not None and wpm_admissions_bulk.num_rows > 0:
                combined_adm = pa.concat_tables([wpm_admissions_bulk, wfc.admissions])
                wpm_admissions_bulk = combined_adm.take(pc.sort_indices(combined_adm["anchor_witness_key"]))
            else:
                wpm_admissions_bulk = wfc.admissions
            wpm_admissions_sources = (
                frozenset(wpm_admissions_sources)
                | frozenset(wfc.sources)
                | frozenset(wfc.admissions["source_sha256"].unique().to_pylist())
            )

    # --- Stream 7 (seed-v40): Witness-to-Organization Standing Relationships & Final Consolidation ---
    wfc_extra_rows: list[dict[str, Any]] = []
    wfc_extra_sources: set[str] = set()
    woc_bundle = load_witness_org_consolidation_bundle(pins, verify_receipts=True)
    if woc_bundle is not None:
        woc_needed_targets: set[tuple[str, str]] = set()
        for row in woc_bundle.redirects():
            woc_needed_targets.add((row["superseded_anchor_system"], row["superseded_anchor_identifier"]))
            woc_needed_targets.add((row["surviving_anchor_system"], row["surviving_anchor_identifier"]))

        woc_quarantined_ids: set[tuple[str, str]] = {
            ("ct_witness_appearance", w) for w in open_quarantine_wks
        } | {
            ("lda_lobbyist", lid) for lid in open_quarantine_lda_ids
        }
        woc_target_index: dict[tuple[str, str], dict[str, Any]] = {}
        woc_spine_owner: dict[tuple[str, str], tuple[str, str]] = {}
        woc_non_a3_owner: dict[tuple[str, str], tuple[str, str]] = {}
        woc_exec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        woc_lda_owner: dict[tuple[str, str], tuple[str, str]] = {}
        woc_fec_owner: dict[tuple[str, str], tuple[str, str]] = {}
        woc_wpm_owner: dict[tuple[str, str], tuple[str, str]] = {}
        woc_wbe_owner: dict[tuple[str, str], tuple[str, str]] = {}
        woc_wapm_owner: dict[tuple[str, str], tuple[str, str]] = {}
        woc_wcr_owner: dict[tuple[str, str], tuple[str, str]] = {}
        woc_wfc_owner: dict[tuple[str, str], tuple[str, str]] = {}
        woc_valid_from_by_id: dict[tuple[str, str], date | None] = {}

        for spec in out_specs:
            if spec["kind"] != "person":
                continue
            if spec["row"]["status"] != "active":
                continue
            anchor = spec["anchor"]
            spec_pairs: list[tuple[str, str]] = []
            matched_keys: list[tuple[str, str]] = []
            for sys_name, val, _ip, vf, *_ in spec["identifiers"]:
                pair = (sys_name, val)
                spec_pairs.append(pair)
                woc_valid_from_by_id[pair] = vf
                if pair in woc_needed_targets:
                    matched_keys.append(pair)
            if anchor in woc_needed_targets and anchor not in matched_keys:
                matched_keys.append(anchor)
            if matched_keys:
                ent_info = {
                    "anchor": anchor,
                    "status": spec["row"]["status"],
                    "primary_role": spec["row"]["primary_role"],
                    "audience": spec["row"]["audience"],
                    "identifiers": spec_pairs,
                }
                for mk in matched_keys:
                    woc_spine_owner[mk] = anchor
                    woc_target_index[mk] = ent_info

        def _index_bulk_pool_for_woc(
            pool: PeopleLanding | None,
            extra_rows: Sequence[Mapping[str, Any]],
            owner_map: dict[tuple[str, str], tuple[str, str]],
        ) -> None:
            if pool is None or pool.entities.num_rows == 0:
                return
            matched_anchors: set[tuple[str, str]] = set()
            key_to_anc: dict[tuple[str, str], tuple[str, str]] = {}
            ids_tbl = pool.identifiers
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id, vf in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    ids_tbl["valid_from"].to_pylist(),
                    strict=True,
                ):
                    key = (src_sys, src_id)
                    anc = (anc_sys, anc_id)
                    if key in woc_needed_targets or anc in woc_needed_targets:
                        woc_valid_from_by_id[key] = vf
                        owner_map[key] = anc
                        owner_map[anc] = anc
                        key_to_anc[key] = anc
                        key_to_anc[anc] = anc
                        matched_anchors.add(anc)
            for erow in extra_rows:
                key = (erow["source_system"], erow["source_identifier"])
                anc = (erow["anchor_system"], erow["anchor_identifier"])
                if key in woc_needed_targets or anc in woc_needed_targets:
                    woc_valid_from_by_id[key] = erow["valid_from"]
                    owner_map[key] = anc
                    owner_map[anc] = anc
                    key_to_anc[key] = anc
                    key_to_anc[anc] = anc
                    matched_anchors.add(anc)
            if not matched_anchors:
                return
            ids_by_anc: dict[tuple[str, str], list[tuple[str, str]]] = {a: [] for a in matched_anchors}
            if ids_tbl.num_rows > 0:
                for anc_sys, anc_id, src_sys, src_id, vf in zip(
                    ids_tbl["anchor_system"].to_pylist(),
                    ids_tbl["anchor_identifier"].to_pylist(),
                    ids_tbl["source_system"].to_pylist(),
                    ids_tbl["source_identifier"].to_pylist(),
                    ids_tbl["valid_from"].to_pylist(),
                    strict=True,
                ):
                    anc = (anc_sys, anc_id)
                    if anc in ids_by_anc:
                        ids_by_anc[anc].append((src_sys, src_id))
                        woc_valid_from_by_id[(src_sys, src_id)] = vf
            for erow in extra_rows:
                anc = (erow["anchor_system"], erow["anchor_identifier"])
                if anc in ids_by_anc:
                    ids_by_anc[anc].append((erow["source_system"], erow["source_identifier"]))
                    woc_valid_from_by_id[(erow["source_system"], erow["source_identifier"])] = erow["valid_from"]
            ent = pool.entities
            ent_by_anc: dict[tuple[str, str], dict[str, Any]] = {}
            for anc_sys, anc_id, status, role, aud in zip(
                ent["anchor_system"].to_pylist(),
                ent["anchor_identifier"].to_pylist(),
                ent["status"].to_pylist(),
                ent["primary_role"].to_pylist(),
                ent["audience"].to_pylist(),
                strict=True,
            ):
                anc = (anc_sys, anc_id)
                if anc in matched_anchors:
                    ent_by_anc[anc] = {
                        "anchor": anc,
                        "status": status,
                        "primary_role": role,
                        "audience": aud,
                        "identifiers": ids_by_anc[anc],
                    }
            for key, anc in key_to_anc.items():
                if anc in ent_by_anc:
                    woc_target_index[key] = ent_by_anc[anc]

        _index_bulk_pool_for_woc(
            cl_scdb.non_a3_people_landing if cl_scdb is not None else None,
            non_a3_extra_rows,
            woc_non_a3_owner,
        )
        _index_bulk_pool_for_woc(
            nom.exec_people_landing if nom is not None else None,
            exec_extra_rows,
            woc_exec_owner,
        )
        _index_bulk_pool_for_woc(lda_people_landing, lda_extra_rows, woc_lda_owner)
        _index_bulk_pool_for_woc(fec_people_landing, fec_extra_rows, woc_fec_owner)
        _index_bulk_pool_for_woc(wpm_people_landing, wpm_extra_rows, woc_wpm_owner)
        _index_bulk_pool_for_woc(wbe_people_landing, wbe_extra_rows, woc_wbe_owner)
        _index_bulk_pool_for_woc(wapm_people_landing, wapm_extra_rows, woc_wapm_owner)
        _index_bulk_pool_for_woc(wcr_people_landing, wcr_extra_rows, woc_wcr_owner)
        _index_bulk_pool_for_woc(wfc_people_landing, wfc_extra_rows, woc_wfc_owner)

        woc = build_witness_org_consolidation_landing(
            woc_bundle,
            existing_target_index=woc_target_index,
            quarantined_identifiers=woc_quarantined_ids,
            as_of=date.fromisoformat(as_of),
        )

        # Apply Wave 7 strictly 1-hop duplicate consolidation redirects across out_specs & all 9 bulk pools
        woc_retired_anchors: set[tuple[str, str]] = {spec["anchor"] for spec in woc.redirect_specs}
        if woc_retired_anchors:
            prior_redirect_targets = {
                spec["redirect"][0] for spec in out_specs if spec["kind"] == "person" and spec.get("redirect") is not None
            }
            for sup_anc in woc_retired_anchors:
                if sup_anc in prior_redirect_targets:
                    raise ValueError(f"Wave 7 redirect for {sup_anc} would create a 2-hop redirect chain")

            def _drop_woc_retired_from_pool(pool: PeopleLanding) -> PeopleLanding:
                if pool.entities.num_rows == 0:
                    return pool
                def _flt(tbl: pa.Table) -> pa.Table:
                    if tbl.num_rows == 0:
                        return tbl
                    keep = [
                        (s, i) not in woc_retired_anchors
                        for s, i in zip(
                            tbl["anchor_system"].to_pylist(),
                            tbl["anchor_identifier"].to_pylist(),
                            strict=True,
                        )
                    ]
                    return tbl if all(keep) else tbl.filter(pa.array(keep, type=pa.bool_()))
                return PeopleLanding(
                    entities=_flt(pool.entities),
                    identifiers=_flt(pool.identifiers),
                    entity_names=_flt(pool.entity_names),
                    labels=_flt(pool.labels),
                    sources=pool.sources,
                    queue=pool.queue,
                    stats=pool.stats,
                )

            if cl_scdb is not None and cl_scdb.non_a3_people_landing.entities.num_rows > 0:
                cl_scdb.non_a3_people_landing = _drop_woc_retired_from_pool(cl_scdb.non_a3_people_landing)
            if nom is not None and nom.exec_people_landing.entities.num_rows > 0:
                nom.exec_people_landing = _drop_woc_retired_from_pool(nom.exec_people_landing)
            lda_people_landing = _drop_woc_retired_from_pool(lda_people_landing)
            fec_people_landing = _drop_woc_retired_from_pool(fec_people_landing)
            wpm_people_landing = _drop_woc_retired_from_pool(wpm_people_landing)
            wbe_people_landing = _drop_woc_retired_from_pool(wbe_people_landing)
            wapm_people_landing = _drop_woc_retired_from_pool(wapm_people_landing)
            wcr_people_landing = _drop_woc_retired_from_pool(wcr_people_landing)
            wfc_people_landing = _drop_woc_retired_from_pool(wfc_people_landing)

            for rows_list in (
                non_a3_extra_rows, exec_extra_rows, lda_extra_rows, fec_extra_rows,
                wpm_extra_rows, wbe_extra_rows, wapm_extra_rows, wcr_extra_rows, wfc_extra_rows,
            ):
                if rows_list:
                    rows_list[:] = [
                        r for r in rows_list
                        if (r["anchor_system"], r["anchor_identifier"]) not in woc_retired_anchors
                    ]

            for ret_spec in woc.redirect_specs:
                sup_anc = ret_spec["anchor"]
                if sup_anc in person_idx_by_anchor:
                    out_specs[person_idx_by_anchor[sup_anc]] = ret_spec
                    cloned_anchors.add(sup_anc)
                else:
                    person_idx_by_anchor[sup_anc] = len(out_specs)
                    out_specs.append(ret_spec)
                    cloned_anchors.add(sup_anc)

        def _attach_woc_id(tkey: tuple[str, str], s_sys: str, s_id: str, vf: date | None) -> bool:
            if tkey in woc_spine_owner:
                target_spec = _clone_spec(woc_spine_owner[tkey])
                existing_pairs = {(s, v) for s, v, *_ in target_spec["identifiers"]}
                if (s_sys, s_id) not in existing_pairs:
                    target_spec["identifiers"].append((s_sys, s_id, False, vf, None))
                return True
            for owner_map, rows_list, src_set in (
                (woc_non_a3_owner, non_a3_extra_rows, non_a3_extra_sources),
                (woc_exec_owner, exec_extra_rows, exec_extra_sources),
                (woc_lda_owner, lda_extra_rows, lda_extra_sources),
                (woc_fec_owner, fec_extra_rows, fec_extra_sources),
                (woc_wpm_owner, wpm_extra_rows, wpm_extra_sources),
                (woc_wbe_owner, wbe_extra_rows, wbe_extra_sources),
                (woc_wapm_owner, wapm_extra_rows, wapm_extra_sources),
                (woc_wcr_owner, wcr_extra_rows, wcr_extra_sources),
                (woc_wfc_owner, wfc_extra_rows, wfc_extra_sources),
            ):
                if tkey in owner_map:
                    anc = owner_map[tkey]
                    rows_list.append({
                        "anchor_system": anc[0],
                        "anchor_identifier": anc[1],
                        "source_system": s_sys,
                        "source_identifier": s_id,
                        "is_primary": False,
                        "valid_from": vf,
                        "valid_through": None,
                    })
                    src_set |= woc.sources
                    return False
            raise ValueError(f"Wave 7 WITNESS-ORG-CONSOLIDATION target {tkey} not found in landed spine or bulk people")

        for att in woc.redirect_attachments:
            pair = (att["source_system"], att["source_identifier"])
            _attach_woc_id(att["target_anchor"], pair[0], pair[1], woc_valid_from_by_id.get(pair))
        extra_judgements.extend(woc.merge_judgements)
        if woc.witness_org_edges.num_rows > 0:
            extra_edges_bulk.append(woc.witness_org_edges)
            extra_edges_sources |= woc.sources

    for rows_list, src_set in (
        (non_a3_extra_rows, non_a3_extra_sources),
        (exec_extra_rows, exec_extra_sources),
        (lda_extra_rows, lda_extra_sources),
        (fec_extra_rows, fec_extra_sources),
        (wpm_extra_rows, wpm_extra_sources),
        (wbe_extra_rows, wbe_extra_sources),
        (wapm_extra_rows, wapm_extra_sources),
        (wcr_extra_rows, wcr_extra_sources),
        (wfc_extra_rows, wfc_extra_sources),
    ):
        if rows_list:
            extra_id_tables.append((
                _enforce_schema(
                    pa.table(
                        {f.name: pa.array([r[f.name] for r in rows_list], type=f.type) for f in _PRE_IDENTIFIERS_SCHEMA},
                        schema=_PRE_IDENTIFIERS_SCHEMA,
                    ),
                    _PRE_IDENTIFIERS_SCHEMA,
                ),
                frozenset(src_set),
            ))

    bulk_parts: list[PeopleLanding] = []
    if cl_scdb is not None and cl_scdb.non_a3_people_landing.entities.num_rows > 0:
        bulk_parts.append(cl_scdb.non_a3_people_landing)
    if nom is not None and nom.exec_people_landing.entities.num_rows > 0:
        bulk_parts.append(nom.exec_people_landing)
    if lda_people_landing.entities.num_rows > 0:
        bulk_parts.append(lda_people_landing)
    if fec_people_landing.entities.num_rows > 0:
        bulk_parts.append(fec_people_landing)
    if wpm_people_landing.entities.num_rows > 0:
        bulk_parts.append(wpm_people_landing)
    if wbe_people_landing.entities.num_rows > 0:
        bulk_parts.append(wbe_people_landing)
    if wapm_people_landing.entities.num_rows > 0:
        bulk_parts.append(wapm_people_landing)
    if wcr_people_landing.entities.num_rows > 0:
        bulk_parts.append(wcr_people_landing)
    if wfc_people_landing.entities.num_rows > 0:
        bulk_parts.append(wfc_people_landing)
    bulk_people = _combine_people_landings(bulk_parts, extra_identifiers=extra_id_tables)

    return _Wave3Overlay(
        specs=out_specs,
        bulk_people=bulk_people,
        extra_claims_py=extra_claims_py,
        extra_claims_bulk=extra_claims_bulk,
        extra_claims_sources=frozenset(extra_claims_sources),
        extra_judgements=extra_judgements,
        extra_edges_bulk=extra_edges_bulk,
        extra_edges_sources=frozenset(extra_edges_sources),
        extra_mentions_bulk=extra_mentions_bulk,
        extra_mentions_sources=frozenset(extra_mentions_sources),
        extra_queue=extra_queue,
        extra_decided=extra_decided,
        wpm_admissions_bulk=wpm_admissions_bulk,
        wpm_admissions_sources=wpm_admissions_sources,
    )


def _bulk_people(specs: Sequence[Mapping[str, Any]], pins: Pins, *, landing: Any = None,
                 ledger: Ledger | None = None, wave3: _Wave3Overlay | None = None) -> PeopleLanding:
    """Column-wise Arrow/DuckDB people landing for Wave 2+ civic registries (non-A3 judges, executive officials, LDA lobbyists)."""
    if wave3 is not None:
        return wave3.bulk_people
    cur_landing = landed(ledger, pins) if landing is None else landing
    parts: list[PeopleLanding] = []
    cl_scdb = getattr(cur_landing, "cl_scdb", None)
    if cl_scdb is not None and cl_scdb.non_a3_people_landing.entities.num_rows > 0:
        parts.append(cl_scdb.non_a3_people_landing)
    nom = getattr(cur_landing, "nominations", None)
    if nom is not None and nom.exec_people_landing.entities.num_rows > 0:
        parts.append(nom.exec_people_landing)
    return _combine_people_landings(parts)


def _claims(specs: Sequence[Mapping[str, Any]], pins: Pins, *, landing: Any = None,
            ledger: Ledger | None = None, wave3: _Wave3Overlay | None = None) -> list[EntityClaim]:
    """Ledger claims: an entity recovers its ID through any identifier it has held,
    except an ended value of a time-scoped system, which may now name another entity.
    The column-wise registrants and bulk people hold their anchors and non-expired identifiers as claims."""
    claims = [EntityClaim(spec["kind"], spec["anchor"], tuple(
        (system, value) for system, value, _, _, valid_through in spec["identifiers"]
        if valid_through is None or system not in TIME_SCOPED_SYSTEMS))
              for spec in specs]
    reg = _registrants(specs, pins)
    claims += [EntityClaim("organization", anchor, (anchor,)) for anchor in zip(
        reg.entities["anchor_system"].to_pylist(), reg.entities["anchor_identifier"].to_pylist(), strict=True)]
    bulk_ppl = _bulk_people(specs, pins, landing=landing, ledger=ledger, wave3=wave3)
    if bulk_ppl.entities.num_rows > 0:
        idents_by_anchor: dict[tuple[str, str], list[tuple[str, str]]] = {}
        for anc_sys, anc_id, src_sys, src_id, vt in zip(
            bulk_ppl.identifiers["anchor_system"].to_pylist(),
            bulk_ppl.identifiers["anchor_identifier"].to_pylist(),
            bulk_ppl.identifiers["source_system"].to_pylist(),
            bulk_ppl.identifiers["source_identifier"].to_pylist(),
            bulk_ppl.identifiers["valid_through"].to_pylist(),
            strict=True,
        ):
            if vt is None or src_sys not in TIME_SCOPED_SYSTEMS:
                idents_by_anchor.setdefault((anc_sys, anc_id), []).append((src_sys, src_id))
        claims += [
            EntityClaim("person", anchor, tuple(idents_by_anchor.get(anchor, (anchor,))))
            for anchor in zip(
                bulk_ppl.entities["anchor_system"].to_pylist(),
                bulk_ppl.entities["anchor_identifier"].to_pylist(),
                strict=True,
            )
        ]
    comment_organizations.check_issuers(pins, specs)
    claims.extend(comment_organizations.claims(pins))
    return claims


def seed_claims(agencies: Sequence[Mapping[str, Any]], uei: str, legal_business_name: str,
                ledger: Ledger | None = None, pins: Pins | None = None) -> list[EntityClaim]:
    """The seed entities, as ledger claims: issuance anchor plus every identifier each has held (I1: every bundle
    read through one pin snapshot, the manifest read once when none is given)."""
    pins = load_pins() if pins is None else pins
    # An issued anchor absorbed by another person still requires a retirement
    # claim. Omission of a ledger argument must not turn this into a first build.
    if ledger is None:
        ledger = load_ledger()
    cur_landing = landed(ledger, pins)
    cur_witnesses = landed_witnesses(pins, ledger=ledger)
    base_specs = _entity_specs(agencies, uei, legal_business_name, ledger, pins,
                               landing=cur_landing, witnesses=cur_witnesses)
    wave3 = _apply_wave3_overlay(base_specs, cur_landing, cur_witnesses, ledger, pins)
    from spicyentities import government
    claims = _claims(wave3.specs, pins, landing=cur_landing, ledger=ledger, wave3=wave3)
    return [*claims, *government.claims(government.load_data(pins))]


def _judgement(kind: str, left: Anchor, right: Anchor, judgement: str, grade: str, *, created_at: datetime,
               retracted_at: datetime | None = None, actor: str = SEED_ACTOR, method: str = SEED_METHOD,
               rationale: str | None = None, audience: str = "internal_evidence_only") -> dict[str, Any]:
    """A judgement row. Claims default to internal_evidence_only; publishing one needs an explicit audience."""
    (ls, li), (rs, ri) = sorted((left, right))
    return {
        "judgement_id": judgement_id(kind, left, right, created_at),
        "entity_kind": kind,
        "left_source_system": ls, "left_source_identifier": li,
        "right_source_system": rs, "right_source_identifier": ri,
        "judgement": judgement, "evidence_grade": grade, "method_version": method, "actor": actor,
        "created_at": created_at, "retracted_at": retracted_at, "rationale": rationale,
        "audience": audience,
    }


def _seed_judgements() -> list[dict[str, Any]]:
    at = lambda *ymd: datetime(*ymd, tzinfo=UTC)  # noqa: E731
    pac = ("fec_committee", "C99999993")
    sponsor_ein = ("ein", "999999902")
    # Every participant below is a constructed fixture, so every judgement stays internal (the default).
    return [
        _judgement("person", ("bioguide", "X999991"), ("fec_candidate", "H8CA99991"), "positive", "E4",
                   created_at=at(2026, 11, 15), rationale="Bioguide and FEC records name the same member and district."),
        _judgement("person", ("bioguide", "X999992"), ("fec_candidate", "S8NY99992"), "positive", "E4",
                   created_at=at(2026, 11, 15), rationale="Bioguide and FEC records name the same senator; merges the FEC-issued duplicate."),
        # An EIN-overlap proposal, retracted and superseded by a reviewer's negative.
        _judgement("organization", sponsor_ein, pac, "positive", "E5", created_at=at(2026, 11, 1),
                   retracted_at=at(2026, 11, 20), actor="matcher:ein-overlap", method="ein-overlap@0",
                   rationale="Shared EIN."),
        _judgement("organization", sponsor_ein, pac, "negative", "E4", created_at=at(2026, 11, 20),
                   actor="reviewer:seed", rationale="The PAC is the association's separate segregated fund: a shared EIN is not identity."),
        # The PAC's connected-organization mention resolves to the association through its LDA registrant ID.
        _judgement("organization", ("lda_registrant", "999999901"), SEED_SPONSOR_MENTION, "positive", "E4",
                   created_at=at(2026, 12, 5), actor="reviewer:seed",
                   rationale="FEC names EXAMPLE MEDICAL ASSOCIATION as the PAC's connected organization; the LDA registrant is that association."),
    ]


# The sponsor the PAC names, as FEC writes it; a mention until a judgement resolves it.
SEED_SPONSOR_MENTION = ("org_mention", "fec-connected-org:" + sha256(b"example medical association").hexdigest()[:16])


def _edge(rtype: str, subject: Anchor, obj: Anchor, valid_from: date, source: str, locator: str, *,
          valid_through: date | None = None, role_detail: str | None = None, basis: str = "publisher_stated",
          validity: str = "stated") -> dict[str, Any]:
    """A constructed edge row asserted by a seed fixture (source: its constructed system)."""
    key = relationship_key(subject[0], subject[1], rtype, obj[0], obj[1])
    kinds = SYSTEM_KINDS
    return {
        "relationship_id": relationship_id(key, "seed:constructed", valid_from.isoformat()),
        "relationship_key": key, "relationship_type": rtype,
        "subject_kind": kinds[subject[0]], "subject_system": subject[0], "subject_identifier": subject[1],
        "object_kind": kinds[obj[0]], "object_system": obj[0], "object_identifier": obj[1],
        "valid_from": valid_from, "valid_through": valid_through, "validity_basis": validity,
        "first_observed_on": None, "last_observed_on": None, "observation_count": 1, "role_detail": role_detail,
        "asserted_by": "seed:constructed", "method_version": SEED_METHOD, "evidence_locator": f"seed:{locator}",
        "assertion_basis": basis, "audience": "internal_evidence_only", "source": source,
    }


def seed_relationships() -> list[dict[str, Any]]:
    """Constructed edges over the fixtures: two principal committees, a connected sponsor (a mention the
    seed judgement resolves) and an LDA self-filer (lobbies_for in_house, the self-loop exception)."""
    return [
        _edge("principal_campaign_committee", ("fec_candidate", "H8CA99991"), ("fec_committee", "C99999991"),
              date(2023, 1, 1), "fec_candidate", 'fec-candidates-ref#{"candidate_id":"H8CA99991"}',
              valid_through=date(2024, 12, 31), validity="cycle"),
        _edge("principal_campaign_committee", ("fec_candidate", "S8NY99992"), ("fec_committee", "C99999992"),
              date(2027, 1, 1), "fec_candidate", 'fec-candidates-ref#{"candidate_id":"S8NY99992"}',
              valid_through=date(2028, 12, 31), validity="cycle"),
        _edge("connected_organization", ("fec_committee", "C99999993"), SEED_SPONSOR_MENTION, date(2021, 1, 1),
              "fec_committee", 'fec-committees-ref#{"committee_id":"C99999993"}',
              basis="publisher_stated_name_endpoint"),
        _edge("lobbies_for", ("lda_registrant", "999999901"), ("lda_client", "999999903"), date(2020, 1, 1),
              "lda_client", 'lda-clients-ref#{"client_id":"999999903"}', role_detail="in_house",
              validity="filing_period"),
    ]


def _with_insider_edges(rels: Any, pins: Pins) -> tuple[pa.Table | None, frozenset[str]]:
    """RL1-RL3's edges, RL4's insider roles and RL5's parents as one column-wise bulk, with their sources. H4: the
    RL4/RL5 landings are read before the base check; without the base bundle they refuse (as on the review-queue
    path), so no early return drops their edges while their other rows land."""
    extras = [extra for extra in (landed_insiders(pins), landed_ultimate_parents(pins)) if extra is not None]  # RL4, RL5
    if rels.edges is None:
        return rels.edges, rels.sources
    edges, sources = [rels.edges], set(rels.sources)
    for extra in extras:
        edges.append(extra.edges.select(rels.edges.column_names).cast(rels.edges.schema))
        sources |= extra.sources
    return pa.concat_tables(edges), frozenset(sources)


def _lda_episodes_agree(rows: list[dict[str, Any]], edges: Any) -> list[dict[str, Any]]:
    """E3 section 4: the rows ruled a new episode are exactly the pairs the extraction gave a second episode."""
    if edges is None:
        return rows
    import pyarrow.compute as pc

    second = edges.filter(pc.and_(pc.equal(edges["asserted_by"], "lda:filing"),
                                  pc.match_substring(edges["evidence_locator"], '"episode":2')))
    split = set(zip(second["object_identifier"].to_pylist(), second["subject_identifier"].to_pylist(), strict=True))
    ruled = {(r["left_source_identifier"], r["right_source_identifier"]) for r in rows
             if r["ruling"] == "e3-s4-new-episode"}
    if split != ruled:
        raise ValueError(f"E3 s4: {len(ruled)} rows ruled a new episode, {len(split)} pairs split; they must agree")
    return rows


def _build_entity_matches(
    match_targets: Mapping[tuple[str, str], tuple[str, str]],
    match_prefix: Mapping[str, str],
    identifiers: Sequence[Mapping[str, Any]],
    judgements: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Build linked/entity-matches rows backed by REF-035 judgement references or direct primary anchors (ss-4sa2)."""
    primary_anchors: set[tuple[str, str, str, str]] = set()
    primary_by_entity: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for row in identifiers:
        if not row.get("is_primary"):
            continue
        ent_id = row.get("person_id") if row["entity_kind"] == "person" else row.get("org_id")
        if ent_id is None:
            continue
        primary_anchors.add((row["entity_kind"], row["source_system"], row["source_identifier"], ent_id))
        primary_by_entity.setdefault((row["entity_kind"], ent_id), set()).add(
            (row["source_system"], row["source_identifier"])
        )

    positive_by_side: dict[tuple[str, str, str], list[Mapping[str, Any]]] = {}
    for j in judgements:
        if j.get("retracted_at") is not None or j.get("judgement") != "positive":
            continue
        kind = j["entity_kind"]
        positive_by_side.setdefault((kind, j["left_source_system"], j["left_source_identifier"]), []).append(j)
        positive_by_side.setdefault((kind, j["right_source_system"], j["right_source_identifier"]), []).append(j)

    matches: list[dict[str, Any]] = []
    for (system, key), (kind, entity_id) in match_targets.items():
        id_system = MATCH_IDENTIFIER_SYSTEMS.get(system, system)
        if (kind, id_system, key, entity_id) in primary_anchors:
            grade = DIRECT_ANCHOR_EVIDENCE_GRADE
            matches.append({
                "match_id": f"m-{match_prefix[system]}-{key}",
                "entity_id": entity_id,
                "entity_kind": kind,
                "source_system": system,
                "source_key": key,
                "match_method": "exact_authority_key",
                "confidence": confidence_for_grade(grade),
                "override_id": None,
                "judgement_id": None,
                "evidence_grade": grade,
                "method_version": DIRECT_ANCHOR_METHOD_VERSION,
            })
            continue

        candidates = positive_by_side.get((kind, id_system, key), ())
        if not candidates:
            raise ValueError(
                f"Non-primary entity-matches row ({kind}, {system}:{key}) -> {entity_id} "
                "has no current positive judgement in linked/entity-judgements"
            )
        entity_primaries = primary_by_entity.get((kind, entity_id), set())

        def _rank(j: Mapping[str, Any]) -> tuple[int, int, str]:
            left = (j["left_source_system"], j["left_source_identifier"])
            right = (j["right_source_system"], j["right_source_identifier"])
            other = right if left == (id_system, key) else left
            hits_primary = 0 if other in entity_primaries else 1
            return (hits_primary, EVIDENCE_GRADE_RANK[j["evidence_grade"]], j["judgement_id"])

        backing = min(candidates, key=_rank)
        grade = backing["evidence_grade"]
        matches.append({
            "match_id": f"m-{match_prefix[system]}-{key}",
            "entity_id": entity_id,
            "entity_kind": kind,
            "source_system": system,
            "source_key": key,
            "match_method": "judgement_reference",
            "confidence": confidence_for_grade(grade),
            "override_id": None,
            "judgement_id": backing["judgement_id"],
            "evidence_grade": grade,
            "method_version": backing["method_version"],
        })
    return matches


def _apply_witness_revision_holds(
    people: list[dict[str, Any]],
    bulk_ppl_people: pa.Table,
    identifiers: list[dict[str, Any]],
    bulk_ids: pa.Table,
    all_judgements: list[dict[str, Any]],
    *,
    as_of: str,
) -> tuple[pa.Table, pa.Table]:
    """Apply WITNESS_REVISION_HOLDS pre-DocSpec by demoting audience without deleting rows."""
    holds = frozenset(WITNESS_REVISION_HOLDS)
    if not holds:
        return bulk_ppl_people, bulk_ids
    as_of_date = date.fromisoformat(as_of)

    held_primary_people: set[str] = set()
    for row in identifiers:
        if (row["entity_kind"] == "person" and row["is_primary"]
                and row["source_system"] == "ct_witness_appearance"
                and row["source_identifier"] in holds
                and (row["valid_from"] is None or row["valid_from"] <= as_of_date)
                and (row["valid_through"] is None or row["valid_through"] >= as_of_date)
                and row["person_id"] is not None):
            held_primary_people.add(row["person_id"])

    holds_arr = pa.array(sorted(holds), type=pa.string())
    if bulk_ids.num_rows > 0:
        as_of_scalar = pa.scalar(as_of_date, type=pa.date32())
        vf_ok = pc.or_kleene(pc.is_null(bulk_ids["valid_from"]), pc.less_equal(bulk_ids["valid_from"], as_of_scalar))
        vt_ok = pc.or_kleene(pc.is_null(bulk_ids["valid_through"]), pc.greater_equal(bulk_ids["valid_through"], as_of_scalar))
        held_primary_mask = pc.and_kleene(
            pc.and_kleene(
                pc.and_kleene(pc.equal(bulk_ids["entity_kind"], "person"), bulk_ids["is_primary"]),
                pc.and_kleene(pc.equal(bulk_ids["source_system"], "ct_witness_appearance"),
                              pc.is_in(bulk_ids["source_identifier"], value_set=holds_arr)),
            ),
            pc.and_kleene(vf_ok, vt_ok),
        )
        matched_bulk = bulk_ids.filter(pc.fill_null(held_primary_mask, False))
        for pid in matched_bulk["person_id"].to_pylist():
            if pid is not None:
                held_primary_people.add(pid)

    if held_primary_people:
        for row in people:
            if row["person_id"] in held_primary_people:
                row["audience"] = "internal_evidence_only"
        if bulk_ppl_people.num_rows > 0:
            hp_arr = pa.array(sorted(held_primary_people), type=pa.string())
            aud_idx = bulk_ppl_people.schema.get_field_index("audience")
            demoted_aud = pc.if_else(
                pc.fill_null(pc.is_in(bulk_ppl_people["person_id"], value_set=hp_arr), False),
                pa.scalar("internal_evidence_only", type=pa.string()),
                bulk_ppl_people["audience"],
            )
            bulk_ppl_people = bulk_ppl_people.set_column(
                aud_idx, bulk_ppl_people.schema.field(aud_idx), demoted_aud
            )

    internal_people: set[str] = {row["person_id"] for row in people if row["audience"] != "publishable"}
    if bulk_ppl_people.num_rows > 0:
        non_pub_bulk = bulk_ppl_people.filter(pc.not_equal(bulk_ppl_people["audience"], "publishable"))
        internal_people.update(pid for pid in non_pub_bulk["person_id"].to_pylist() if pid is not None)

    held_person_id_pairs: set[tuple[str, str]] = set()
    if held_primary_people:
        for row in identifiers:
            if row["entity_kind"] == "person" and row["person_id"] in held_primary_people:
                held_person_id_pairs.add((row["source_system"], row["source_identifier"]))
        if bulk_ids.num_rows > 0:
            hp_arr = pa.array(sorted(held_primary_people), type=pa.string())
            hp_rows = bulk_ids.filter(pc.and_kleene(
                pc.equal(bulk_ids["entity_kind"], "person"),
                pc.fill_null(pc.is_in(bulk_ids["person_id"], value_set=hp_arr), False),
            ))
            for sys_name, val in zip(hp_rows["source_system"].to_pylist(), hp_rows["source_identifier"].to_pylist(), strict=True):
                held_person_id_pairs.add((sys_name, val))

    for row in identifiers:
        if ((row["entity_kind"] == "person" and row["person_id"] in internal_people)
                or (row["source_system"] == "ct_witness_appearance" and row["source_identifier"] in holds)):
            row["audience"] = "internal_evidence_only"

    if bulk_ids.num_rows > 0:
        is_held_wk = pc.and_kleene(
            pc.equal(bulk_ids["source_system"], "ct_witness_appearance"),
            pc.is_in(bulk_ids["source_identifier"], value_set=holds_arr),
        )
        if internal_people:
            int_arr = pa.array(sorted(internal_people), type=pa.string())
            is_int_person = pc.and_kleene(
                pc.equal(bulk_ids["entity_kind"], "person"),
                pc.fill_null(pc.is_in(bulk_ids["person_id"], value_set=int_arr), False),
            )
            demote_id_mask = pc.or_kleene(is_held_wk, is_int_person)
        else:
            demote_id_mask = is_held_wk
        aud_idx = bulk_ids.schema.get_field_index("audience")
        demoted_id_aud = pc.if_else(
            pc.fill_null(demote_id_mask, False),
            pa.scalar("internal_evidence_only", type=pa.string()),
            bulk_ids["audience"],
        )
        bulk_ids = bulk_ids.set_column(aud_idx, bulk_ids.schema.field(aud_idx), demoted_id_aud)

    for j in all_judgements:
        if j["retracted_at"] is not None:
            continue
        left = (j["left_source_system"], j["left_source_identifier"])
        right = (j["right_source_system"], j["right_source_identifier"])
        if ((left[0] == "ct_witness_appearance" and left[1] in holds)
                or (right[0] == "ct_witness_appearance" and right[1] in holds)
                or (j["entity_kind"] == "person" and (left in held_person_id_pairs or right in held_person_id_pairs))):
            j["audience"] = "internal_evidence_only"

    return bulk_ppl_people, bulk_ids


def _seed_rows_by_dataset(
    sha_by_system: Mapping[str, str],
    agencies: Sequence[Mapping[str, Any]],
    sam_row: dict[str, Any],
    ledger: Ledger,
    pins: Pins,
    *,
    agency_view: AgencyView | None = None,
    as_of: str = "2026-11-22",
) -> dict[str, list[dict[str, Any]]]:
    """Every seed dataset's rows, each bundle read through `pins`, the build's one pin snapshot (I1)."""
    agency_rows = _agency_rows(agencies, sha_by_system["federal_agencies"])
    gov = agency_records(load_agency_view() if agency_view is None else agency_view, list(agencies), pins)
    landing = landed(ledger, pins)
    witnesses = landed_witnesses(pins, ledger=ledger)
    base_specs = _entity_specs(agencies, sam_row["uei"], sam_row["legal_business_name"], ledger, pins,
                               landing=landing, witnesses=witnesses)
    wave3 = _apply_wave3_overlay(base_specs, landing, witnesses, ledger, pins, as_of=as_of)
    specs = wave3.specs
    ids, missing = ledger.resolve(_claims(specs, pins, landing=landing, ledger=ledger, wave3=wave3),
                                  recovery_systems=anchor_recovery_systems())
    if missing:
        raise KeyError(f"No entity ID issued for {[claim.anchor for claim in missing]}; "
                       "run `python -m spicyentities.ledger issue-seed`")

    if agency_sam.CANDIDATES in pins:
        agency_sam.record_evidence(gov, ids, pins)

    people, organizations, identifiers, labels, redirects, events = [], [], [], [], [], []
    for spec in specs:
        entity_id, kind = ids[spec["anchor"]], spec["kind"]
        if kind == "person":
            people.append({"person_id": entity_id, **spec["row"]})
        else:
            organizations.append({
                "org_id": entity_id, **spec["row"],
                "parent_org_id": ids[spec["parent"]] if spec.get("parent") else None,
            })
        for system, value, primary, valid_from, valid_through in spec["identifiers"]:
            identifiers.append({
                "entity_kind": kind, "source_system": system, "source_identifier": value,
                "person_id": entity_id if kind == "person" else None,
                "org_id": entity_id if kind == "organization" else None,
                "is_primary": primary, "valid_from": valid_from, "valid_through": valid_through,
                "audience": spec["row"]["audience"],
            })
        # tenure numbers the separate intervals of one (kind, name) on an entity by start (R2: A -> B -> A).
        tenure: dict[tuple[str, str], int] = {}
        for label_kind, label, valid_from, valid_through in sorted(
                spec["labels"], key=lambda lab: (lab[0], lab[1], lab[2] is not None, lab[2] or date.min)):
            ordinal = tenure[(label_kind, label)] = tenure.get((label_kind, label), -1) + 1
            labels.append({"entity_id": entity_id, "label_kind": label_kind, "label": label, "tenure": ordinal,
                           "entity_kind": kind, "valid_from": valid_from, "valid_through": valid_through})
        if (redirect := spec.get("redirect")) is not None:
            target, reason, since = redirect
            redirects.append({"superseded_id": entity_id, "entity_kind": kind, "current_id": ids[target],
                              "reason": reason, "since": since})
        for event_kind, effective_on, related, evidence in spec.get("events", ()):
            related_id = ids[related] if related else None
            event_id = "/".join(filter(None, (entity_id, event_kind, effective_on.isoformat(), related_id)))
            events.append({"event_id": event_id, "entity_id": entity_id, "entity_kind": kind,
                           "event_kind": event_kind, "effective_on": effective_on,
                           "related_entity_id": related_id, "evidence": evidence})

    def pid(system: str, value: str) -> str:
        return ids[(system, value)]

    reg = _registrants(specs, pins)
    org_ids = pa.array([ids[anchor] for anchor in zip(reg.entities["anchor_system"].to_pylist(),
                                                      reg.entities["anchor_identifier"].to_pylist(), strict=True)],
                       pa.string())
    n = reg.entities.num_rows
    nulls = pa.nulls(n, pa.string())
    bulk_orgs = pa.table({"org_id": org_ids, **{c: reg.entities[c] for c in (
        "canonical_name", "org_kind", "state", "country", "status", "audience")},
        "parent_org_id": nulls})
    bulk_ids = pa.table({
        "entity_kind": pa.array(["organization"] * n), "source_system": reg.entities["anchor_system"],
        "source_identifier": reg.entities["anchor_identifier"], "person_id": nulls, "org_id": org_ids,
        "is_primary": pa.array([True] * n), "valid_from": pa.nulls(n, pa.date32()),
        "valid_through": pa.nulls(n, pa.date32()), "audience": reg.entities["audience"]})
    by_anchor = dict(zip(zip(reg.entities["anchor_system"].to_pylist(), reg.entities["anchor_identifier"].to_pylist(),
                             strict=True), org_ids.to_pylist(), strict=True))
    m = reg.labels.num_rows
    bulk_labels = pa.table({
        "entity_id": pa.array([by_anchor[a] for a in zip(reg.labels["anchor_system"].to_pylist(),
                                                          reg.labels["anchor_identifier"].to_pylist(), strict=True)],
                              pa.string()),
        "label_kind": reg.labels["label_kind"], "label": reg.labels["label"], "tenure": pa.array([0] * m, pa.int64()),
        "entity_kind": pa.array(["organization"] * m), "valid_from": pa.nulls(m, pa.date32()),
        "valid_through": pa.nulls(m, pa.date32())})
    org_bulk_sources = frozenset(reg.sources)
    id_label_bulk_sources = org_bulk_sources
    claims_bulk = reg.claims
    claims_bulk_sources = set(reg.sources)
    bulk_ppl_landing = _bulk_people(specs, pins, landing=landing, ledger=ledger, wave3=wave3)
    bulk_ppl = materialize_people_bulk(bulk_ppl_landing, ids)
    if bulk_ppl.people.num_rows > 0:
        bulk_ids = pa.concat_tables([bulk_ids, bulk_ppl.entity_identifiers.cast(bulk_ids.schema)])
        bulk_labels = pa.concat_tables([bulk_labels, bulk_ppl.entity_labels.cast(bulk_labels.schema)])
        id_label_bulk_sources = org_bulk_sources | bulk_ppl.sources
    cl_scdb = getattr(landing, "cl_scdb", None)
    bulk_claim_tables: list[pa.Table] = [claims_bulk]
    if cl_scdb is not None and cl_scdb.non_a3_claims.num_rows > 0:
        bulk_claim_tables.append(cl_scdb.non_a3_claims.select(reg.claims.column_names).cast(reg.claims.schema))
        claims_bulk_sources |= bulk_ppl.sources
    for extra_claims_tbl in wave3.extra_claims_bulk:
        if extra_claims_tbl.num_rows > 0:
            bulk_claim_tables.append(extra_claims_tbl.select(reg.claims.column_names).cast(reg.claims.schema))
    if wave3.extra_claims_sources:
        claims_bulk_sources |= wave3.extra_claims_sources
    if len(bulk_claim_tables) > 1:
        claims_bulk = pa.concat_tables(bulk_claim_tables)
    # Every bulk identifier (registrant orgs and bulk civic people, including identifiers re-homed from
    # out_specs via 1-hop consolidation redirects) is carried by its own L1 claim in source/bundle-identifier-claims.
    py_claim_rows = [*gov["claims"], *landing.claims, *witnesses.claims, *wave3.extra_claims_py]
    claimed: pa.Array | pa.ChunkedArray = pc.binary_join_element_wise(
        claims_bulk["source_system"], claims_bulk["source_identifier"], "\x1f"
    )
    if py_claim_rows:
        py_claimed = pa.array(
            [f"{c['source_system']}\x1f{c['source_identifier']}" for c in py_claim_rows],
            type=pa.string(),
        )
        claimed = pa.concat_arrays([claimed.combine_chunks(), py_claimed])
    held = pc.binary_join_element_wise(bulk_ids["source_system"], bulk_ids["source_identifier"], "\x1f")
    if not pc.all(pc.is_in(held, claimed)).as_py():
        raise ValueError("A bulk identifier has no L1 claim")

    avery, morgan = pid("bioguide", "X999991"), pid("bioguide", "X999992")
    sage = pid("nppes", "1999999919")
    rels = landed_relationships(pins)
    # RL0's recorded upgrade: committee-seat mentions resolve to the landed committees (GB3).
    committee_judgements = committee_mention_judgements(
        rels.mentions, frozenset(anchor[1] for anchor in (spec["anchor"] for spec in landing.specs) if anchor[0] == "house_committee"),
        committee_era_corroboration(pins))[0] if rels.mentions is not None else []
    # D7: exact-unique-name proposals for FEC connected organizations (queued, never applied).
    all_ids = pa.concat_tables([pa.Table.from_pylist(identifiers, schema=bulk_ids.schema), bulk_ids])
    proposals = mention_proposals(
        rels.mentions,
        pa.concat_tables([pa.Table.from_pylist(labels, schema=bulk_labels.schema), bulk_labels]),
        all_ids,
    ) if rels.mentions is not None else []
    name_decided, name_judgements, _ = rule_name_matches(proposals, pins) if proposals else ({}, [], {})
    # Wave 8 (seed-v41): ORG-GRAPH-ENRICHMENT (additive witness-org-link@v2 + org-mention-resolve@v1).
    from spicyentities.acquisitions.org_graph_enrichment import (
        build_org_graph_enrichment_landing,
        load_org_graph_enrichment_bundle,
    )
    oge_bundle = load_org_graph_enrichment_bundle(pins, verify_receipts=True)
    oge_mention_judgements: tuple[dict[str, Any], ...] = ()
    oge_edges_bulk: pa.Table | None = None
    oge_sources: frozenset[str] = frozenset()
    if oge_bundle is not None:
        existing_resolved_mentions: set[str] = set()
        for j in (*gov["judgements"], *landing.judgements, *committee_judgements, *name_judgements,
                  *witnesses.judgements, *wave3.extra_judgements):
            if j.get("retracted_at") is None and j.get("judgement") == "positive":
                if j["left"][0] == "org_mention":
                    existing_resolved_mentions.add(str(j["left"][1]))
                if j["right"][0] == "org_mention":
                    existing_resolved_mentions.add(str(j["right"][1]))
        oge = build_org_graph_enrichment_landing(
            oge_bundle,
            existing_resolved_mentions=existing_resolved_mentions,
        )
        oge_mention_judgements = oge.mention_judgements
        if oge.witness_org_edges.num_rows > 0:
            oge_edges_bulk = oge.witness_org_edges
        oge_sources = oge.sources

    all_judgements = _seed_judgements() + [
        _judgement(j["kind"], j["left"], j["right"], j["judgement"], j["grade"], created_at=j["created_at"],
                   retracted_at=j.get("retracted_at"), actor=j["actor"], method=j["method"],
                   rationale=j["rationale"], audience=j["audience"])
        for j in (*gov["judgements"], *landing.judgements, *committee_judgements, *name_judgements,
                  *witnesses.judgements, *wave3.extra_judgements, *oge_mention_judgements)
    ]
    bulk_ppl.people, bulk_ids = _apply_witness_revision_holds(
        people, bulk_ppl.people, identifiers, bulk_ids, all_judgements, as_of=as_of,
    )
    all_ids = pa.concat_tables([pa.Table.from_pylist(identifiers, schema=bulk_ids.schema), bulk_ids])
    edges_bulk, edge_sources = _with_insider_edges(rels, pins)
    extra_edges_all = list(wave3.extra_edges_bulk)
    extra_edge_sources_all = set(wave3.extra_edges_sources)
    # ss-llh1: dated observations use the same identity and audience rules as
    # other standing edges. Neither fresh people nor organizations are issued.
    from spicyentities.acquisitions.official_tenures import PIN as tenure_pin

    if "gb-court-fjc-labels" in pins and tenure_pin not in pins:
        raise ValueError("Missing official tenure episodes pin")
    if tenure_pin in pins:
        digest = pins[tenure_pin].sha256
        episodes = pins.table(tenure_pin)
        extra_edges_all.append(episodes.append_column("source_sha256", pa.array([digest] * len(episodes))))
        extra_edge_sources_all.add(digest)
    if oge_edges_bulk is not None:
        extra_edges_all.append(oge_edges_bulk)
        extra_edge_sources_all |= set(oge_sources)
    if extra_edges_all:
        edge_parts: list[pa.Table] = []
        edge_sources_set = set(edge_sources) | extra_edge_sources_all
        if edges_bulk is not None:
            edge_parts.append(edges_bulk)
            target_edge_cols, target_edge_schema = edges_bulk.column_names, edges_bulk.schema
        else:
            target_edge_cols = extra_edges_all[0].column_names
            target_edge_schema = extra_edges_all[0].schema
        for extra_e in extra_edges_all:
            if extra_e.num_rows > 0:
                edge_parts.append(extra_e.select(target_edge_cols).cast(target_edge_schema))
        if edge_parts:
            edges_bulk = pa.concat_tables(edge_parts)
            edge_sources = frozenset(edge_sources_set)

    mentions_bulk = rels.mentions
    mention_sources = set(rels.sources)
    if wave3.extra_mentions_bulk:
        mention_parts: list[pa.Table] = []
        mention_sources |= set(wave3.extra_mentions_sources)
        if mentions_bulk is not None:
            mention_parts.append(mentions_bulk)
            target_m_cols, target_m_schema = mentions_bulk.column_names, mentions_bulk.schema
        else:
            target_m_cols = wave3.extra_mentions_bulk[0].column_names
            target_m_schema = wave3.extra_mentions_bulk[0].schema
        for extra_m in wave3.extra_mentions_bulk:
            if extra_m.num_rows > 0:
                mention_parts.append(extra_m.select(target_m_cols).cast(target_m_schema))
        if mention_parts:
            mentions_bulk = pa.concat_tables(mention_parts)
    if edges_bulk is not None and edges_bulk.num_rows > 0:
        people_aud = pa.table({
            "person_id": pa.array([row["person_id"] for row in people], pa.string()),
            "audience": pa.array([row["audience"] for row in people], pa.string()),
        })
        if bulk_ppl.people.num_rows > 0:
            people_aud = pa.concat_tables([
                people_aud,
                bulk_ppl.people.select(["person_id", "audience"]).cast(people_aud.schema),
            ])
        orgs_aud = pa.concat_tables([
            pa.table({
                "org_id": pa.array([row["org_id"] for row in organizations], pa.string()),
                "audience": pa.array([row["audience"] for row in organizations], pa.string()),
            }),
            bulk_orgs.select(["org_id", "audience"]),
        ])
        judg_table = pa.table({
            "left_source_system": pa.array([j["left_source_system"] for j in all_judgements], pa.string()),
            "left_source_identifier": pa.array([j["left_source_identifier"] for j in all_judgements], pa.string()),
            "right_source_system": pa.array([j["right_source_system"] for j in all_judgements], pa.string()),
            "right_source_identifier": pa.array([j["right_source_identifier"] for j in all_judgements], pa.string()),
            "judgement": pa.array([j["judgement"] for j in all_judgements], pa.string()),
            "retracted_at": pa.array([j["retracted_at"] for j in all_judgements], pa.timestamp("us", tz="UTC")),
        })
        redir_table = pa.table({
            "superseded_id": pa.array([r["superseded_id"] for r in redirects], pa.string()),
            "current_id": pa.array([r["current_id"] for r in redirects], pa.string()),
        })
        if "wit-ct-witnesses" in pins:
            hearing_representation.verify_representation_review(pins, edges_bulk)
        edges_bulk = apply_relationship_audience_policy(
            edges_bulk,
            people=people_aud,
            organizations=orgs_aud,
            identifiers=all_ids,
            judgements=judg_table,
            redirects=redir_table,
            as_of=as_of,
        )
    match_targets = {
        ("irs_eo", "999999902"): ("organization", pid("ein", "999999902")),
        ("bioguide", "X999991"): ("person", avery),
        ("fec_candidate", "H8CA99991"): ("person", avery),
        ("bioguide", "X999992"): ("person", morgan),
        ("fec_candidate", "S8NY99992"): ("person", morgan),
        ("fjc", "999999991"): ("person", pid("fjc", "999999991")),
        ("fjc", "999999992"): ("person", pid("fjc", "999999992")),
        ("nppes", "1999999919"): ("person", sage),
        ("sam", sam_row["uei"]): ("organization", pid("sam", sam_row["uei"])),
        ("sec", "9999999901"): ("organization", pid("sec", "9999999901")),
        ("fec_committee", "C99999993"): ("organization", pid("fec_committee", "C99999993")),
    }
    match_prefix = {"irs_eo": "irs", "bioguide": "bio", "fec_candidate": "fec", "fjc": "fjc", "nppes": "npi",
                    "sam": "sam", "sec": "sec", "fec_committee": "fec"}
    bulk_orgs, bulk_labels = comment_organizations.resolve_filers(pins, ids, bulk_orgs, bulk_labels, redirects, events)
    org_audiences = {row["org_id"]: row["audience"] for row in organizations}
    if bulk_orgs.num_rows > 0:
        org_audiences.update(
            zip(bulk_orgs["org_id"].to_pylist(), bulk_orgs["audience"].to_pylist(), strict=True)
        )
    reviewed = comment_organizations.land(pins, ids, organizations, identifiers, labels, org_audiences=org_audiences)
    from spicyentities import government
    return {
        **government.materialize(government.load_data(pins), ledger),
        "source/federal-agencies": agency_rows,
        "source/sam-entities-ref": [sam_row],
        "linked/people": BulkRows(
            people,
            bulk_ppl.people if bulk_ppl.people.num_rows > 0 else None,
            bulk_ppl.sources,
        ),
        "linked/organizations": BulkRows(organizations, bulk_orgs, org_bulk_sources),
        "linked/entity-relationships": BulkRows(
            [{**{k: v for k, v in edge.items() if k != "source"}, "source_sha256": sha_by_system[edge["source"]]}
             for edge in seed_relationships()], edges_bulk, edge_sources),
        "source/relationship-mentions": BulkRows([{
            "mention_system": SEED_SPONSOR_MENTION[0], "mention_identifier": SEED_SPONSOR_MENTION[1],
            "mention_family": "fec-connected-org", "mention_text": "EXAMPLE MEDICAL ASSOCIATION",
            "normalized_text": "example medical association", "rule_version": NAME_RULE, "edge_count": 1,
            "locator": 'seed:fec-committees-ref#{"committee_id":"C99999993"}',
            "source_sha256": sha_by_system["fec_committee"],
        }], mentions_bulk, frozenset(mention_sources)),
        "linked/entity-identifiers": BulkRows(identifiers, bulk_ids, id_label_bulk_sources),
        "linked/entity-judgements": all_judgements,
        "linked/entity-redirects": redirects,
        "linked/entity-labels": BulkRows(labels, bulk_labels, id_label_bulk_sources),
        "linked/entity-lifecycle-events": events,
        "linked/entity-overrides": [],
        "linked/review-queue": sorted(_lda_episodes_agree(rule_queue(
            [*gov["queue"], *landing.queue, *reg.queue, *bulk_ppl_landing.queue, *proposals, *rels.review,
             *(parents.review if (parents := landed_ultimate_parents(pins)) else ()), *witnesses.queue,
             *wave3.extra_queue, *(row for row, _ in SETTLED_RECORDS)],
            {**gov["decided"], **landing.decided, **name_decided, **witnesses.decided, **wave3.extra_decided,
             **{row["queue_id"]: ruling for row, ruling in SETTLED_RECORDS}}), rels.edges),
            key=lambda row: row["queue_id"]),
        "source/identity-review-events": witnesses.events,
        "source/ct-witness-appearances": witnesses.appearances,
        "source/ct-meetings": witnesses.meetings,
        "source/witness-public-mint-admissions": BulkRows(
            [],
            wave3.wpm_admissions_bulk,
            wave3.wpm_admissions_sources,
        ),
        "linked/identifier-attributes": sorted(landing.attributes, key=lambda row: (
            row["entity_kind"], row["source_system"], row["source_identifier"], row["attribute"], row["value"])),
        "source/bundle-identifier-claims": BulkRows(
            [*gov["claims"], *landing.claims, *witnesses.claims, *wave3.extra_claims_py, *reviewed],
            claims_bulk,
            frozenset(claims_bulk_sources),
        ),
        "source/agency-fiscal-codes": gov["fiscal"],
        "source/irs527-ein-attributes": BulkRows([], reg.ein_attributes),
        "linked/entity-matches": _build_entity_matches(match_targets, match_prefix, identifiers, all_judgements),
    }
