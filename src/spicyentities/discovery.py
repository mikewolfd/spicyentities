"""Publisher-authored entity profile lookups, navigation actions, and discovery metadata.

Emits the DDK ``urn:ddk:publisher:discovery`` project extension (schemaVersion 1)
and the 15 read-only DataFusion SQL profile/lookup recipes declared under
``datamap/answers/project.ddk.json``.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

PROJECT_URN = "urn:spicyentities"
DISCOVERY_EXTENSION = "urn:ddk:publisher:discovery"
GUIDE_ID = f"{PROJECT_URN}:guide:entity-profile"

# Datasets whose rows contain private individuals, unratified assertions, or internal-only edges
# in local builds (always marked internal_evidence_only or mixed publishable/internal_evidence_only).
_MIXED_AUDIENCE_DATASETS: frozenset[str] = frozenset({
    "linked/people",
    "linked/organizations",
    "linked/entity-judgements",
    "linked/entity-relationships",
    "answers/person-crosswalk",
    "answers/organization-crosswalk",
    "answers/entity-resolution",
    "answers/projected-relationships",
    "answers/witness-appearance-decisions",
})

_INTERNAL_ONLY_DATASETS: frozenset[str] = frozenset({
    "source/identity-review-events",
    "source/ct-witness-appearances",
    "source/witness-public-mint-admissions",
    "linked/review-queue",
    "linked/organization-history",
})


@dataclass(frozen=True, slots=True)
class DatasetDiscoveryMeta:
    """Exact catalog, contract, version, and representation identity for one dataset."""

    alias: str
    dataset_id: str
    contract_id: str
    contract_version: str
    object_id: str
    source_sha256: str
    version_id: str
    representation_id: str


@dataclass(frozen=True, slots=True)
class ProfileWorkflowSpec:
    """Declarative specification for one saved profile or lookup workflow and its recipe."""

    name: str
    sql: str
    title: str
    summary: str
    empty: str
    inputs: tuple[tuple[str, str], ...]
    result_dataset: str
    parameters: tuple[tuple[str, str], ...]

    @property
    def recipe_id(self) -> str:
        return f"{PROJECT_URN}:recipe:{self.name}"

    @property
    def workflow_id(self) -> str:
        return f"{PROJECT_URN}:workflow:{self.name}"


# Workflows (<= DDK viewer's 16-workflow cap):
# - First 4 are entry lookups (first is single-parameter `name_query` so catalog search handoff binds it).
# - Other workflows are entity profile sections, hops, and custody lookups targeted by rowActions.
PROFILE_WORKFLOW_SPECS: tuple[ProfileWorkflowSpec, ...] = (
    # --- 4 Entry Lookup Workflows ---
    ProfileWorkflowSpec(
        name="find-people-by-name",
        sql="sql/profile_find_people_by_name.sql",
        title="Find people by name",
        summary="Search canonical and historical person labels (case-insensitive substring match).",
        empty="No person in this release has a canonical name or recorded label containing that text.",
        inputs=(("people", "/linked/people"), ("entity_labels", "/linked/entity-labels")),
        result_dataset="/linked/people",
        parameters=(("name_query", "Name contains"),),
    ),
    ProfileWorkflowSpec(
        name="find-organizations-by-name",
        sql="sql/profile_find_organizations_by_name.sql",
        title="Find organizations by name",
        summary="Search canonical, former, DBA, short, and alias organization labels (case-insensitive substring match).",
        empty="No organization in this release has a canonical name or recorded label containing that text.",
        inputs=(("organizations", "/linked/organizations"), ("entity_labels", "/linked/entity-labels")),
        result_dataset="/linked/organizations",
        parameters=(("name_query", "Name contains"),),
    ),
    ProfileWorkflowSpec(
        name="find-by-identifier",
        sql="sql/profile_find_by_identifier.sql",
        title="Find entity by external identifier",
        summary="Look up which person or organization holds an exact external identifier across registries.",
        empty="No entity in this release holds that exact external identifier.",
        inputs=(("entity_identifiers", "/linked/entity-identifiers"),),
        result_dataset="/linked/entity-identifiers",
        parameters=(("source_identifier", "External identifier"),),
    ),
    ProfileWorkflowSpec(
        name="find-by-system-and-id",
        sql="sql/profile_find_by_system_and_id.sql",
        title="Find entity by system and identifier",
        summary="Look up an entity by both its exact identifier system (such as bioguide, sam, sec, or ein) and identifier value.",
        empty="No entity in this release holds that exact system and identifier pair.",
        inputs=(("entity_identifiers", "/linked/entity-identifiers"),),
        result_dataset="/linked/entity-identifiers",
        parameters=(("source_system", "Identifier system"), ("source_identifier", "External identifier")),
    ),
    # --- 11 Entity Profile Section, Hop & Custody Workflows ---
    ProfileWorkflowSpec(
        name="person-by-id",
        sql="sql/profile_person_by_id.sql",
        title="Open person profile",
        summary="Open a canonical person record by its opaque issued person_id.",
        empty="No person record matches this issued entity ID in this release.",
        inputs=(("people", "/linked/people"),),
        result_dataset="/linked/people",
        parameters=(("entity_id", "Person ID"),),
    ),
    ProfileWorkflowSpec(
        name="organization-by-id",
        sql="sql/profile_organization_by_id.sql",
        title="Open organization profile",
        summary="Open a canonical organization record by its opaque issued org_id.",
        empty="No organization record matches this issued entity ID in this release.",
        inputs=(("organizations", "/linked/organizations"),),
        result_dataset="/linked/organizations",
        parameters=(("entity_id", "Organization ID"),),
    ),
    ProfileWorkflowSpec(
        name="entity-resolution-by-id",
        sql="sql/profile_entity_resolution_by_id.sql",
        title="Resolution & redirects",
        summary="Inspect how an issued entity ID answers (current, redirected, split, or withdrawn) and which superseded IDs redirect to it.",
        empty="No resolution or redirect row matches this entity ID in this release.",
        inputs=(("entity_resolution", "entity-resolution"),),
        result_dataset="entity-resolution",
        parameters=(("entity_id", "Entity ID"),),
    ),
    ProfileWorkflowSpec(
        name="entity-identifiers-by-id",
        sql="sql/profile_entity_identifiers_by_id.sql",
        title="IDs across systems",
        summary="List every external registry identifier held by an entity, with primary status and validity dates.",
        empty="No external identifiers are indexed for this entity ID in this release.",
        inputs=(("entity_identifiers", "/linked/entity-identifiers"),),
        result_dataset="/linked/entity-identifiers",
        parameters=(("entity_id", "Entity ID"),),
    ),
    ProfileWorkflowSpec(
        name="entity-labels-by-id",
        sql="sql/profile_entity_labels_by_id.sql",
        title="Names over time",
        summary="List canonical, short, DBA, former, and alias labels recorded for an entity across tenures.",
        empty="No recorded labels match this entity ID in this release.",
        inputs=(("entity_labels", "/linked/entity-labels"),),
        result_dataset="/linked/entity-labels",
        parameters=(("entity_id", "Entity ID"),),
    ),
    ProfileWorkflowSpec(
        name="entity-judgements-by-id",
        sql="sql/profile_entity_judgements_by_id.sql",
        title="Why we think these match",
        summary="Inspect the append-only identity judgements (evidence grade, method, actor, rationale, and retractions) touching this entity's identifiers.",
        empty="No identity judgements reference any identifier held by this entity in this release.",
        inputs=(
            ("entity_judgements", "/linked/entity-judgements"),
            ("entity_identifiers", "/linked/entity-identifiers"),
        ),
        result_dataset="/linked/entity-judgements",
        parameters=(("entity_id", "Entity ID"),),
    ),
    ProfileWorkflowSpec(
        name="entity-lifecycle-by-id",
        sql="sql/profile_entity_lifecycle_by_id.sql",
        title="History & lifecycle",
        summary="Inspect dated renames, merges, splits, deactivations, and counterpart links involving this entity.",
        empty="No lifecycle events are recorded for this entity ID in this release.",
        inputs=(("entity_lifecycle_events", "/linked/entity-lifecycle-events"),),
        result_dataset="/linked/entity-lifecycle-events",
        parameters=(("entity_id", "Entity ID"),),
    ),
    ProfileWorkflowSpec(
        name="entity-connections-by-id",
        sql="sql/profile_entity_connections_by_id.sql",
        title="Connections",
        summary="List standing relationships (committees, lobbying, SEC insider roles, campaign committees, corporate parents) projected to this entity.",
        empty="No projected standing relationships involve this entity ID in this release.",
        inputs=(("projected_relationships", "projected-relationships"),),
        result_dataset="projected-relationships",
        parameters=(("entity_id", "Entity ID"),),
    ),
    ProfileWorkflowSpec(
        name="entity-witness-appearances-by-id",
        sql="sql/profile_entity_witness_appearances_by_id.sql",
        title="Hearing appearances",
        summary="List congressional witness appearance decisions linked to a person's witness or LDA lobbyist identifiers.",
        empty="No congressional witness appearance decisions are linked to this person in this release.",
        inputs=(
            ("witness_appearance_decisions", "witness-appearance-decisions"),
            ("entity_identifiers", "/linked/entity-identifiers"),
        ),
        result_dataset="witness-appearance-decisions",
        parameters=(("entity_id", "Person ID"),),
    ),
    ProfileWorkflowSpec(
        name="entity-review-queue-by-id",
        sql="sql/profile_entity_review_queue_by_id.sql",
        title="Open review items",
        summary="Inspect held and settled review-queue assertions touching this entity's identifiers (held items listed first).",
        empty="No held or settled review-queue items reference this entity's identifiers in this release.",
        inputs=(
            ("review_queue", "/linked/review-queue"),
            ("entity_identifiers", "/linked/entity-identifiers"),
        ),
        result_dataset="/linked/review-queue",
        parameters=(("entity_id", "Entity ID"),),
    ),
    ProfileWorkflowSpec(
        name="source-acquisitions-by-sha256",
        sql="sql/profile_source_acquisitions_by_sha256.sql",
        title="Source acquisition custody",
        summary="Inspect acquisition provenance, publisher system, URL, and capture time for a retained input SHA-256 digest.",
        empty="No acquisition custody record matches that SHA-256 digest in this release.",
        inputs=(("acquisitions", "/original/acquisitions"),),
        result_dataset="/original/acquisitions",
        parameters=(("source_sha256", "Source SHA-256"),),
    ),
    ProfileWorkflowSpec(
        name="organization-history-by-id",
        sql="sql/profile_organization_history_by_id.sql",
        title="Organization history",
        summary="Read names, roles and change evidence. An identifier alone cannot establish historical ownership.",
        empty="No local history in this release for the organization ID.",
        inputs=(("organization_history", "/linked/organization-history"),),
        result_dataset="/linked/organization-history",
        parameters=(("entity_id", "Organization ID"),),
    ),
)

PROFILE_RECIPE_IDS: frozenset[str] = frozenset(spec.recipe_id for spec in PROFILE_WORKFLOW_SPECS)


def _resolve_answers_alias(ref: str) -> str:
    return ref[1:] if ref.startswith("/") else f"answers/{ref}"


def profile_recipes() -> list[dict[str, Any]]:
    """Return the DDK recipe declarations for ``datamap/answers/project.ddk.json``."""
    return [
        {
            "id": spec.recipe_id,
            "title": spec.title,
            "notes": [spec.summary, spec.empty],
            "sql": spec.sql,
            "dialect": "datafusion",
            "inputs": dict(spec.inputs),
            "relationships": [],
            "parameters": {
                "type": "object",
                "properties": {
                    param_name: {
                        "type": "string",
                        "minLength": 1,
                        "title": param_title,
                    }
                    for param_name, param_title in spec.parameters
                },
                "required": [param_name for param_name, _ in spec.parameters],
                "additionalProperties": False,
            },
            "parameterOrder": [param_name for param_name, _ in spec.parameters],
            "resultDataset": spec.result_dataset,
        }
        for spec in PROFILE_WORKFLOW_SPECS
    ]


def _recipe_action(
    action_id: str,
    label: str,
    workflow_name: str,
    parameters: Mapping[str, str],
    *,
    when: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    action: dict[str, Any] = {
        "id": action_id,
        "label": label,
        "kind": "recipe",
        "workflowId": f"{PROJECT_URN}:workflow:{workflow_name}",
        "parameters": dict(parameters),
    }
    if when is not None:
        action["when"] = {"field": when["field"], "equals": when["equals"]}
    return action


def _person_profile_actions() -> list[dict[str, Any]]:
    return [
        _recipe_action("ids-across-systems", "IDs across systems", "entity-identifiers-by-id", {"entity_id": "person_id"}),
        _recipe_action("names-over-time", "Names over time", "entity-labels-by-id", {"entity_id": "person_id"}),
        _recipe_action("match-judgements", "Why we think these match", "entity-judgements-by-id", {"entity_id": "person_id"}),
        _recipe_action("lifecycle-history", "History & lifecycle", "entity-lifecycle-by-id", {"entity_id": "person_id"}),
        _recipe_action("resolution-redirects", "Resolution & redirects", "entity-resolution-by-id", {"entity_id": "person_id"}),
        _recipe_action("connections", "Connections", "entity-connections-by-id", {"entity_id": "person_id"}),
        _recipe_action("hearing-appearances", "Hearing appearances", "entity-witness-appearances-by-id", {"entity_id": "person_id"}),
        _recipe_action("open-review-items", "Open review items", "entity-review-queue-by-id", {"entity_id": "person_id"}),
    ]


def _organization_profile_actions() -> list[dict[str, Any]]:
    return [
        _recipe_action("ids-across-systems", "IDs across systems", "entity-identifiers-by-id", {"entity_id": "org_id"}),
        _recipe_action("names-over-time", "Names over time", "entity-labels-by-id", {"entity_id": "org_id"}),
        _recipe_action("match-judgements", "Why we think these match", "entity-judgements-by-id", {"entity_id": "org_id"}),
        _recipe_action("lifecycle-history", "History & lifecycle", "entity-lifecycle-by-id", {"entity_id": "org_id"}),
        _recipe_action("resolution-redirects", "Resolution & redirects", "entity-resolution-by-id", {"entity_id": "org_id"}),
        _recipe_action("connections", "Connections", "entity-connections-by-id", {"entity_id": "org_id"}),
        _recipe_action("open-review-items", "Open review items", "entity-review-queue-by-id", {"entity_id": "org_id"}),
        _recipe_action("parent-organization", "Parent organization", "organization-by-id", {"entity_id": "parent_org_id"}),
    ]


VERSION_ROW_ACTIONS: dict[str, list[dict[str, Any]]] = {
    "linked/people": _person_profile_actions(),
    "answers/person-crosswalk": _person_profile_actions(),
    "linked/organizations": _organization_profile_actions(),
    "answers/organization-crosswalk": _organization_profile_actions(),
    "linked/entity-identifiers": [
        _recipe_action(
            "open-person-profile",
            "Open person profile",
            "person-by-id",
            {"entity_id": "person_id"},
            when={"field": "entity_kind", "equals": "person"},
        ),
        _recipe_action(
            "open-organization-profile",
            "Open organization profile",
            "organization-by-id",
            {"entity_id": "org_id"},
            when={"field": "entity_kind", "equals": "organization"},
        ),
    ],
    "answers/projected-relationships": [
        _recipe_action(
            "open-subject-person",
            "Open subject person",
            "person-by-id",
            {"entity_id": "subject_entity_id"},
            when={"field": "subject_kind", "equals": "person"},
        ),
        _recipe_action(
            "open-subject-organization",
            "Open subject organization",
            "organization-by-id",
            {"entity_id": "subject_entity_id"},
            when={"field": "subject_kind", "equals": "organization"},
        ),
        _recipe_action(
            "open-object-person",
            "Open object person",
            "person-by-id",
            {"entity_id": "object_entity_id"},
            when={"field": "object_kind", "equals": "person"},
        ),
        _recipe_action(
            "open-object-organization",
            "Open object organization",
            "organization-by-id",
            {"entity_id": "object_entity_id"},
            when={"field": "object_kind", "equals": "organization"},
        ),
    ],
    "answers/entity-resolution": [
        _recipe_action(
            "open-person-record",
            "Open person record",
            "person-by-id",
            {"entity_id": "entity_id"},
            when={"field": "entity_kind", "equals": "person"},
        ),
        _recipe_action(
            "open-organization-record",
            "Open organization record",
            "organization-by-id",
            {"entity_id": "entity_id"},
            when={"field": "entity_kind", "equals": "organization"},
        ),
        _recipe_action(
            "open-current-person",
            "Open current person",
            "person-by-id",
            {"entity_id": "current_entity_id"},
            when={"field": "entity_kind", "equals": "person"},
        ),
        _recipe_action(
            "open-current-organization",
            "Open current organization",
            "organization-by-id",
            {"entity_id": "current_entity_id"},
            when={"field": "entity_kind", "equals": "organization"},
        ),
        _recipe_action(
            "open-rekinded-organization",
            "Open re-kinded organization",
            "organization-by-id",
            {"entity_id": "current_entity_id"},
            when={"field": "status", "equals": "rekinded"},
        ),
    ],
    "linked/entity-lifecycle-events": [
        _recipe_action(
            "open-entity-person",
            "Open person",
            "person-by-id",
            {"entity_id": "entity_id"},
            when={"field": "entity_kind", "equals": "person"},
        ),
        _recipe_action(
            "open-entity-organization",
            "Open organization",
            "organization-by-id",
            {"entity_id": "entity_id"},
            when={"field": "entity_kind", "equals": "organization"},
        ),
        _recipe_action(
            "open-related-person",
            "Open related person",
            "person-by-id",
            {"entity_id": "related_entity_id"},
            when={"field": "entity_kind", "equals": "person"},
        ),
        _recipe_action(
            "open-related-organization",
            "Open related organization",
            "organization-by-id",
            {"entity_id": "related_entity_id"},
            when={"field": "entity_kind", "equals": "organization"},
        ),
        _recipe_action(
            "open-rekinded-organization",
            "Open re-kinded organization",
            "organization-by-id",
            {"entity_id": "related_entity_id"},
            when={"field": "event_kind", "equals": "rekinded"},
        ),
    ],
    "linked/review-queue": [
        _recipe_action(
            "source-acquisition-custody",
            "Source acquisition custody",
            "source-acquisitions-by-sha256",
            {"source_sha256": "source_sha256"},
        ),
    ],
}


def _dataset_target(meta: DatasetDiscoveryMeta) -> dict[str, Any]:
    return {
        "kind": "dataset",
        "datasetId": meta.dataset_id,
        "definition": {
            "contractId": meta.contract_id,
            "version": meta.contract_version,
            "object": meta.object_id,
            "sourceSha256": meta.source_sha256,
        },
    }


def _dataset_caution(alias: str, evidence: list[dict[str, Any]]) -> dict[str, Any]:
    if alias in _MIXED_AUDIENCE_DATASETS:
        return {
            "summary": "Local catalog includes both publishable and internal_evidence_only rows.",
            "details": (
                "Check the audience column before publishing externally: private individuals, "
                "constructed fixtures, and unratified records are marked internal_evidence_only "
                "and excluded from public audiences."
            ),
            "evidence": evidence,
        }
    if alias in _INTERNAL_ONLY_DATASETS:
        return {
            "summary": "Internal evidence dataset in the local audience.",
            "details": (
                "Rows in this table carry internal_evidence_only governance or owner adjudication "
                "state for local review and audit; do not treat held or internal rows as published claims."
            ),
            "evidence": evidence,
        }
    return {
        "summary": "Local catalog release built from pinned source captures and authority views.",
        "details": (
            "Records reflect the pinned source files and RefSpec authority views listed in the "
            "release manifest rather than a live upstream registry query."
        ),
        "evidence": evidence,
    }


def _derive_workflow_defaults(rows_by_alias: Mapping[str, Any] | None) -> dict[str, dict[str, str]]:
    """Derive realistic default parameter values from the built rows with safe fallbacks."""
    people = list(rows_by_alias.get("linked/people", ())) if rows_by_alias else []
    orgs = list(rows_by_alias.get("linked/organizations", ())) if rows_by_alias else []
    identifiers = list(rows_by_alias.get("linked/entity-identifiers", ())) if rows_by_alias else []
    lifecycle = list(rows_by_alias.get("linked/entity-lifecycle-events", ())) if rows_by_alias else []
    redirects = list(rows_by_alias.get("linked/entity-redirects", ())) if rows_by_alias else []
    review_queue = list(rows_by_alias.get("linked/review-queue", ())) if rows_by_alias else []
    acquisitions = list(rows_by_alias.get("original/acquisitions", ())) if rows_by_alias else []

    # 1. Default person name query and bioguide lookup (preferring Sen. Schumer / S000148 when present)
    name_query_person = "Schumer"
    if people and not any("schumer" in str(r.get("canonical_name", "")).lower() for r in people):
        first_person = next((r for r in people if r.get("audience") == "publishable"), people[0])
        name_query_person = str(first_person["canonical_name"])

    name_query_org = "Environmental Protection Agency"
    if orgs and not any("environmental protection agency" in str(r.get("canonical_name", "")).lower() for r in orgs):
        first_org = next((r for r in orgs if r.get("audience") == "publishable"), orgs[0])
        name_query_org = str(first_org["canonical_name"])

    source_system = "bioguide"
    source_identifier = "S000148"
    person_id: str | None = None
    org_id: str | None = None
    cms_org_id: str | None = None
    id_to_entity: dict[tuple[str, str, str], str] = {}

    for row in identifiers:
        kind = row.get("entity_kind")
        sys_name = row.get("source_system")
        val = row.get("source_identifier")
        holder = row.get("person_id") if kind == "person" else row.get("org_id")
        if kind and sys_name and val and holder:
            id_to_entity[(kind, sys_name, val)] = holder
            if sys_name == "bioguide" and val == "S000148":
                person_id = holder
            elif sys_name == "federal_agencies" and val == "environmental-protection-agency":
                org_id = holder
            elif sys_name == "federal_agencies" and val == "centers-for-medicare-medicaid-services":
                cms_org_id = holder

    if person_id is None:
        if identifiers:
            first_person_id = next((r for r in identifiers if r.get("person_id")), None)
            if first_person_id is not None:
                source_system = str(first_person_id["source_system"])
                source_identifier = str(first_person_id["source_identifier"])
                person_id = str(first_person_id["person_id"])
        if person_id is None and people:
            person_id = str(people[0]["person_id"])
        if person_id is None:
            person_id = "person:2d5a62b3d50d73fa"

    if org_id is None:
        org_id = str(orgs[0]["org_id"]) if orgs else "org:a8f7781fd854b9f5"

    # Most hearing identifiers have no reviewed decision. Match the workflow's
    # actual join keys, keeping both the decision and its example person public.
    decisions = (rows_by_alias or {}).get("answers/witness-appearance-decisions", ())
    witnesses = {
        holder
        for decision in decisions if decision.get("audience") == "publishable"
        for system, column in (
            ("ct_witness_appearance", "witness_key"),
            ("ct_witness_appearance", "witness_key_current"),
            ("lda_lobbyist", "lda_lobbyist_id"),
        )
        if (holder := id_to_entity.get(("person", system, decision.get(column))))
    }
    witness_person_id = min(
        (p["person_id"] for p in people if p.get("audience") == "publishable" and p["person_id"] in witnesses),
        default=person_id,
    )

    lifecycle_entity_id: str | None = None
    if cms_org_id and any(r.get("entity_id") == cms_org_id for r in lifecycle):
        lifecycle_entity_id = cms_org_id
    elif lifecycle:
        lifecycle_entity_id = str(lifecycle[0]["entity_id"])
    else:
        lifecycle_entity_id = org_id

    # Without the external history index only organizations with lifecycle
    # events have a local history. EPA has no event in this release.
    local_history = (rows_by_alias or {}).get("linked/organization-history", ())
    history_org_id = (
        cms_org_id if cms_org_id and any(r.get("org_id") == cms_org_id for r in local_history) else org_id
    )

    resolution_entity_id: str | None = None
    if cms_org_id and any(r.get("current_id") == cms_org_id or r.get("superseded_id") == cms_org_id for r in redirects):
        resolution_entity_id = cms_org_id
    elif redirects:
        resolution_entity_id = str(redirects[0]["current_id"])
    else:
        resolution_entity_id = lifecycle_entity_id

    review_entity_id: str | None = None
    for prefer_held in (True, False):
        for qrow in review_queue:
            if prefer_held and qrow.get("disposition") != "held":
                continue
            kind = qrow.get("entity_kind")
            for side in ("left", "right"):
                sys_name = qrow.get(f"{side}_source_system")
                val = qrow.get(f"{side}_source_identifier")
                if kind and sys_name and val and (kind, sys_name, val) in id_to_entity:
                    review_entity_id = id_to_entity[(kind, sys_name, val)]
                    break
            if review_entity_id is not None:
                break
        if review_entity_id is not None:
            break
    if review_entity_id is None:
        review_entity_id = org_id

    source_sha256 = str(acquisitions[0]["sha256"]) if acquisitions else ("0" * 64)

    return {
        "find-people-by-name": {"name_query": name_query_person},
        "find-organizations-by-name": {"name_query": name_query_org},
        "find-by-identifier": {"source_identifier": source_identifier},
        "find-by-system-and-id": {"source_system": source_system, "source_identifier": source_identifier},
        "person-by-id": {"entity_id": person_id},
        "organization-by-id": {"entity_id": org_id},
        "organization-history-by-id": {"entity_id": history_org_id},
        "entity-resolution-by-id": {"entity_id": resolution_entity_id},
        "entity-identifiers-by-id": {"entity_id": person_id},
        "entity-labels-by-id": {"entity_id": lifecycle_entity_id},
        "entity-judgements-by-id": {"entity_id": person_id},
        "entity-lifecycle-by-id": {"entity_id": lifecycle_entity_id},
        "entity-connections-by-id": {"entity_id": person_id},
        "entity-witness-appearances-by-id": {"entity_id": witness_person_id},
        "entity-review-queue-by-id": {"entity_id": review_entity_id},
        "source-acquisitions-by-sha256": {"source_sha256": source_sha256},
    }


def build_discovery(
    datasets: Mapping[str, DatasetDiscoveryMeta],
    *,
    owner_record: Mapping[str, str],
    reviewed_on: str,
    rows_by_alias: Mapping[str, Any] | None = None,
    inclusion_scope: str = "Pinned federal registry extracts, RefSpec authority views, and owner-adjudicated linkages listed in seed-manifest.json.",
) -> dict[str, Any]:
    """Build the DDK ``urn:ddk:publisher:discovery`` (schemaVersion 1) extension payload."""
    evidence = [{"label": "Release manifest and input pins", "record": dict(owner_record)}]
    coverage = {
        "population": "Civic people, federal agencies, congressional committees, federal courts, companies, nonprofits, PACs, and their cross-registry identifiers and standing relationships.",
        "inclusion": inclusion_scope,
        "exclusions": "Unacquired external registries, live publisher changes after capture, and private individuals outside the local audience.",
    }

    defaults_by_name = _derive_workflow_defaults(rows_by_alias)
    workflows: list[dict[str, Any]] = []
    for spec in PROFILE_WORKFLOW_SPECS:
        bindings: dict[str, dict[str, str]] = {}
        for input_name, ref in spec.inputs:
            alias = _resolve_answers_alias(ref)
            meta = datasets[alias]
            bindings[input_name] = {
                "datasetId": meta.dataset_id,
                "versionId": meta.version_id,
                "representationId": meta.representation_id,
            }
        workflows.append(
            {
                "id": spec.workflow_id,
                "title": spec.title,
                "summary": spec.summary,
                "recipeId": spec.recipe_id,
                "bindings": bindings,
                "defaults": defaults_by_name[spec.name],
                "emptyMessage": spec.empty,
            }
        )

    records: list[dict[str, Any]] = [
        {
            "target": _dataset_target(meta),
            "coverage": coverage,
            "publishers": [{"name": "SpicyEntities civic entity catalog"}],
            "terms": [
                {
                    "label": (
                        "Derived civic entity crosswalk combining U.S. federal public-domain works "
                        "(17 U.S.C. § 105) and CC0 1.0 registries (ROR, Wikidata, congress-legislators); "
                        "subject to statutory restrictions in cautions (52 U.S.C. § 30111(a)(4), 5 U.S.C. § 13107)"
                    ),
                    "scope": "derivedView",
                    "url": "https://creativecommons.org/publicdomain/zero/1.0/",
                }
            ],
            "cautions": [_dataset_caution(alias, evidence)],
            "unknowns": [
                {
                    "fact": "External registry completeness",
                    "reason": "Only the pinned source captures and authority views listed in the release manifest are included; uncaptured publisher records are absent.",
                }
            ],
        }
        for alias, meta in sorted(datasets.items())
    ]

    for alias, actions in VERSION_ROW_ACTIONS.items():
        meta = datasets[alias]
        records.append(
            {
                "target": {
                    "kind": "version",
                    "datasetId": meta.dataset_id,
                    "versionId": meta.version_id,
                },
                "rowActions": actions,
            }
        )

    guides = [
        {
            "id": GUIDE_ID,
            "title": "Explore a civic entity profile, identifiers, and evidence",
            "question": "Who is this person or organization across federal registries, what connects them, and what evidence backs each match?",
            "summary": (
                "Start by searching for a person or organization by name or by any external identifier. "
                "From any returned row, open its identifiers across systems, names over time, match judgements, "
                "lifecycle history, resolution redirects, standing connections, congressional hearing appearances, "
                "or open review items. Local builds retain internal_evidence_only rows beside publishable records."
            ),
            "author": {"name": "SpicyEntities"},
            "reviewedOn": reviewed_on,
            "reviewTrigger": "Review when entity schemas, audience rules, profile SQL recipes, or pinned source releases change.",
            "coverage": coverage,
            "links": [
                {
                    "label": spec.title,
                    "purpose": spec.summary,
                    "target": {"kind": "recipe", "recipeId": spec.recipe_id},
                }
                for spec in PROFILE_WORKFLOW_SPECS
            ],
            "evidence": evidence,
        }
    ]

    return {
        "schemaVersion": 1,
        "records": records,
        "workflows": workflows,
        "guides": guides,
    }
