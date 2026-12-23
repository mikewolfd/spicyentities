"""Zero-copy DDK remote catalog sidecar and Iceberg v2 metadata publisher for SpicyEntities.

Publishes a strictly ``publishable``-only DDK remote catalog sidecar under
``ddk-catalogs/spicyentities/`` pointing zero-copy via Iceberg v2 metadata and DDK
``ddk-remote-pointer-v1`` pins at already-live immutable entity-sorted ZSTD Parquet files under
``https://data.spicygov.ai/spicyentities/releases/<slug>/*.parquet``.

Safety invariants enforced fail-closed:
- Strictly allows ONLY the public tables in ``publish_public.PUBLIC_TABLES``; zero internal
  or quarantine tables (e.g. ``identity_review_events``, ``ct_witness_appearances``,
  ``review_queue``, ``entity_relationships``) may appear anywhere in the catalog, Iceberg
  snapshots, manifests, or discovery metadata.
- Requires ``publication.v1.json`` to carry ``privacyAudit.passed == True`` and
  ``audience == 'publishable'`` on every table.
- Hard-refuses any R2 key outside ``ddk-catalogs/spicyentities/`` and any ``.parquet`` PUT.
- Uploads immutable ``ddk-catalogs/spicyentities/releases/<release_id>/*`` objects first (with
  HEAD verification), runs pre-cutover readback, and only then atomically updates
  ``ddk-catalogs/spicyentities/current.json`` (``Cache-Control: no-store``) with CAS.
- Strictly additive: never deletes or modifies ``ddk-catalogs/spicy-regs/``,
  ``spicyentities/publication.v1.json``, ``publication.v2.json``, or ``generations/``.

CLI usage:
    python -m spicyentities.ddk_sidecar build   --output-dir <dir> [--publication-manifest <path> | --public-dir <dir> | --publication-url <url>]
    python -m spicyentities.ddk_sidecar verify  [--bundle-dir <dir> | --live]
    python -m spicyentities.ddk_sidecar publish [--dry-run] [--publication-manifest <path> | --public-dir <dir> | --publication-url <url>]
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
from typing import Any
import urllib.error
from urllib.parse import urlsplit
import urllib.request
from uuid import NAMESPACE_URL, uuid5

import pyarrow as pa
import pyarrow.parquet as pq

from ddk.catalog import assemble_catalog
from ddk.catalog_access import CatalogError
from ddk.catalog_delivery import export_frozen_catalog_release
from ddk.documents import json_dumps
import ddk.publication as dp

from spicyentities import publish_public as pp
from spicyentities.paths import REPO_ROOT

SIDECAR_PREFIX = "ddk-catalogs/spicyentities"
SIDECAR_POINTER_KEY = f"{SIDECAR_PREFIX}/current.json"
SIDECAR_RELEASES_PREFIX = f"{SIDECAR_PREFIX}/releases"
SIDECAR_USER_AGENT = "spicyentities-ddk-sidecar/1.0"
ICEBERG_METADATA_FORMAT_REVISION = "v2-partitions-507-split-133-name-mapping"
MAX_PARQUET_FOOTER_BYTES = 128 << 20

DEFAULT_PUBLIC_BASE_URL = "https://data.spicygov.ai"
DEFAULT_PUBLICATION_URL = f"{DEFAULT_PUBLIC_BASE_URL}/spicyentities/publication.v1.json"
DEFAULT_BUCKET = "spicy-regs"
DEFAULT_DATASET = "spicyentities"
DEFAULT_CATALOG_ID = "urn:spicyentities:catalog:public"
DEFAULT_PROJECT_ID = "urn:spicyentities:project:public"
DEFAULT_AUTHORITY_ID = "urn:spicyentities:authority:spicygov"
DEFAULT_PRODUCT_ID = "urn:spicyentities:product:public"
UPSTREAM_PRODUCT_ID = "urn:spicyentities:product:upstream-registries"
DEFAULT_PURPOSE = "public-read"
DEFAULT_AUDIENCE = "public"
DEFAULT_VERSION = "1.0.0"

CACHE_CONTROL_POINTER = "no-store"
CACHE_CONTROL_IMMUTABLE = "public, max-age=31536000, immutable"

LOOKUP_KEYS_EXT = "urn:ddk:catalog:lookup-keys"
SEARCH_SOURCE_MAP_EXT = "urn:ddk:search:source-map"
DISCOVERY_EXT = "urn:ddk:publisher:discovery"
DERIVATIONS_EXT = "urn:ddk:lineage:derivations"
READ_PRESETS_EXT = "urn:ddk:read-presets"

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_PART_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_SAFE_PART_WITH_EQ_RE = re.compile(r"^[A-Za-z0-9._=-]{1,128}$")
_SENTINEL: Any = object()

STATUTORY_BOUNDARIES_DISCLOSURE = (
    "Strictly publishable-only public slice: private individuals (internal_evidence_only), "
    "unratified or quarantined witness appearances, negative or retracted identity judgements, "
    "and internal review queues are excluded and enforced fail-closed. Campaign contribution "
    "edges (52 U.S.C. 30111(a)(4)) and financial-disclosure edges (5 U.S.C. 13107) are strictly "
    "prohibited and excluded."
)

# The same boundaries in plain words, for readers of each dataset's page.
PUBLIC_BOUNDARIES = (
    "Only publishable records are here. Private individuals, hearing witnesses whose identity "
    "hasn't been approved, rejected or withdrawn matches, and records still being reviewed are left "
    "out. Campaign contributions (52 U.S.C. 30111(a)(4)) and personal financial disclosures "
    "(5 U.S.C. 13107) are never included."
)

# Forbidden internal / non-public dataset names and aliases that MUST NEVER appear in the sidecar.
# Note: non-sensitive public government bulk registries in PUBLIC_L1_SOURCE_META may appear as
# metadata-only L1 provenance datasets in catalog.ddk.json, but are STILL strictly refused in
# publication.v1.json, versions, representations, logical_tables, and Iceberg snapshots.
FORBIDDEN_SIDECAR_NAMES: frozenset[str] = frozenset(
    {
        *pp.FORBIDDEN_INTERNAL_TABLES,
        "entity_relationships",
        "entity-relationships",
        "identifier_attributes",
        "identifier-attributes",
        "acquisitions",
        "originals",
        "normalized_entity_names",
        "normalized-entity-names",
    }
)


class SidecarError(RuntimeError):
    """Raised fail-closed when DDK sidecar validation, privacy auditing, or publishing fails."""


@dataclass(frozen=True, slots=True)
class PublicTableMeta:
    """Metadata mapping one public SpicyEntities table to its DDK layer, role, origin, and title."""

    table_name: str
    alias: str
    catalog_id: str
    layer: str
    role: str
    origin: str
    title: str
    purpose: str
    row_meaning: str
    usage: str
    limitations: str
    caution_summary: str
    technical_notes: str
    publisher_name: str = "SpicyEntities civic entity catalog"
    hosted_parquet: bool = True


# Tables whose rows only say that one thing goes with another. The viewer shows them
# inside the connections of the tables they join, not in the list of datasets.
LINKING_TAG = "kind:linking"
LINKING_TABLES = frozenset(
    {
        "entity_identifiers",
        "entity_judgements",
        "entity_redirects",
        "entity_resolution",
        "witness_appearance_decisions",
    }
)


PUBLIC_TABLE_META: Mapping[str, PublicTableMeta] = {
    "people": PublicTableMeta(
        table_name="people",
        alias="people",
        catalog_id="urn:spicyentities:dataset:people",
        layer="linked",
        role="derived",
        origin="rule",
        title="People in public life",
        purpose=(
            "Members of Congress, federal judges, nominees, federal candidates, registered lobbyists and "
            "some hearing witnesses, each with one ID that stays the same across datasets. Private "
            "individuals are left out."
        ),
        row_meaning="One person.",
        usage="Use the person's ID to connect records. Two different people can share a name.",
        limitations=(
            "A person missing here may still hold or have held public office."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="Private individuals are left out, and a missing person may simply not have been added.",
        technical_notes=(
            "Canonical person spine for publishable public officials, legislators, Senate-nominated "
            "executive officials, Article III and non-Article-III federal judges, public FEC federal "
            "candidates, registered Senate LDA lobbyists, and owner-ratified, audited official, or "
            "corroborated public-official and repeat congressional hearing witnesses (hearing_witness, "
            "owner-witness-publication@2026-12-08-v3) keyed by opaque issued person_id values. Look up a "
            "person by person_id (sorted ascending for fast HTTPS Parquet range pruning) or join from "
            "entity-identifiers and person-crosswalk to resolve external registry IDs. Contains only "
            "audience='publishable' people; private citizens, uncorroborated 1-hearing private witnesses,"
            " unratified or quarantined witnesses, SEC reporting owners, commenters, and clinicians are "
            "withheld."
        ),
    ),
    "organizations": PublicTableMeta(
        table_name="organizations",
        alias="organizations",
        catalog_id="urn:spicyentities:dataset:organizations",
        layer="linked",
        role="derived",
        origin="rule",
        title="Organizations in public life",
        purpose=(
            "Federal agencies, congressional committees, courts, companies, nonprofits, political "
            "committees and others, each with one ID that stays the same across datasets. A missing "
            "organization may simply not have been added."
        ),
        row_meaning="One organization.",
        usage="Use the organization's ID to connect records. Different organizations can share a name.",
        limitations=(
            "Smaller offices that haven't been confirmed are also left out."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="Built from saved copies of federal lists, so recent changes may not show yet.",
        technical_notes=(
            "Canonical organization spine covering federal agencies, congressional committees, federal "
            "courts, SAM.gov registrants, SEC filers, FEC political committees, lobbying firms, schools, "
            "and FDIC-insured institutions keyed by opaque org_id values. Filter by org_id, org_kind, "
            "state, or parent_org_id, or join via entity-identifiers and organization-crosswalk to bridge"
            " UEI, CIK, EIN, agency codes, and FEC committees. Contains only audience='publishable' "
            "organizations; provisional sub-units, private internal evidence entries, and constructed "
            "fixtures are excluded."
        ),
    ),
    "government_units": PublicTableMeta(
        table_name="government_units",
        alias="government-units",
        catalog_id="urn:spicyentities:dataset:government-units",
        layer="linked",
        role="derived",
        origin="rule",
        title="States, counties and other government areas",
        purpose=(
            "States, territories, counties and statistical areas, with the state or territory each "
            "belongs to. A statistical area is drawn for counting people and may have no government."
        ),
        row_meaning="One place or area.",
        usage=(
            "Check the kind of area before you treat it as a government. Some areas exist only for "
            "counting people."
        ),
        limitations=(
            "Covers only reviewed Census Bureau areas and confirmed state and territorial courts."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="A statistical area isn't a government.",
        technical_notes=(
            "Government units and statistical areas with state or territorial parents. Follow gov_unit_id"
            " through the dated unit codes and entity resolution. Limited to reviewed Census geography "
            "and verified state and territorial courts."
        ),
    ),
    "government_unit_codes": PublicTableMeta(
        table_name="government_unit_codes",
        alias="government-unit-codes",
        catalog_id="urn:spicyentities:dataset:government-unit-codes",
        layer="linked",
        role="derived",
        origin="rule",
        title="Codes for government areas over time",
        purpose=(
            "The Census Bureau and CourtListener codes for each state, county or court area, with the "
            "dates each code applied."
        ),
        row_meaning="One code for one place over one period.",
        usage=(
            "Match the date as well as the code. A code can apply to a place for only part of its "
            "history."
        ),
        limitations=(
            "Covers only reviewed Census Bureau areas and confirmed state and territorial courts."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="A code can apply for only some years.",
        technical_notes=(
            "Dated assignments of Census and CourtListener codes to permanent IDs. Follow gov_unit_id "
            "through the dated unit codes and entity resolution. Limited to reviewed Census geography and"
            " verified state and territorial courts."
        ),
    ),
    "government_unit_events": PublicTableMeta(
        table_name="government_unit_events",
        alias="government-unit-events",
        catalog_id="urn:spicyentities:dataset:government-unit-events",
        layer="linked",
        role="derived",
        origin="rule",
        title="Boundary changes to government areas",
        purpose=(
            "When government areas were created, split, merged or changed, with the date each change took"
            " effect. One change can lead to several new areas."
        ),
        row_meaning="One change that links one place to another.",
        usage="When one area became several, keep every new area. No single one replaces the old area.",
        limitations=(
            "Covers only reviewed Census Bureau areas and confirmed state and territorial courts."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="One change can lead to several new areas.",
        technical_notes=(
            "Immediate boundary changes with effective dates and observation times. Follow gov_unit_id "
            "through the dated unit codes and entity resolution. Limited to reviewed Census geography and"
            " verified state and territorial courts."
        ),
    ),
    "entity_resolution": PublicTableMeta(
        table_name="entity_resolution",
        alias="entity-resolution",
        catalog_id="urn:spicyentities:dataset:entity-resolution",
        layer="answers",
        role="application",
        origin="rule",
        title="Current status of IDs",
        purpose=(
            "Shows whether an ID for a person or organization is current, replaced, split or withdrawn, "
            "and which ID to use now. An ID that was split or withdrawn has no single replacement."
        ),
        row_meaning="One ID.",
        usage=(
            "Check the status before you use an ID. An ID that was split or withdrawn has no single "
            "current ID."
        ),
        limitations=(
            "IDs used only inside this project are left out."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="IDs that were split or withdrawn have no single replacement.",
        technical_notes=(
            "Authoritative ID-to-current-entity lookup mapping every publishable issued entity_id to its "
            "current answering entity, one-hop redirect target, or split successors. Filter by entity_id "
            "(primary lookup key) or current_entity_id to check whether an opaque ID is current, "
            "redirected, split, or withdrawn as of the release date. Covers only publishable entity IDs; "
            "internal_evidence_only and rekinded internal IDs are excluded fail-closed."
        ),
    ),
    "person_crosswalk": PublicTableMeta(
        table_name="person_crosswalk",
        alias="person-crosswalk",
        catalog_id="urn:spicyentities:dataset:person-crosswalk",
        layer="answers",
        role="application",
        origin="rule",
        title="ID numbers for people across sources",
        purpose=(
            "Matches each person to the ID numbers that Congress, the courts and the Federal Election "
            "Commission use for them. Shows one number for each source. A person can have more."
        ),
        row_meaning="One person.",
        usage=(
            "Some people have several ID numbers from one source. For all of them, use All ID numbers for"
            " people and organizations."
        ),
        limitations=(
            "Shows only numbers in use on the release date, and only one for each source."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="Shows one ID number for each source, even when a person has more.",
        technical_notes=(
            "Ready-to-join projection placing each publishable person's current Bioguide ID, FJC judge "
            "NID, CourtListener person ID, SCDB justice ID, FEC candidate ID, and NPI alongside their "
            "canonical person_id. Filter by bioguide_id, fjc_nid, courtlistener_person_id, "
            "scdb_justice_id, fec_candidate_id, primary_role, or person_id to map public officials across"
            " legislative, federal judicial, and campaign-committee registries. Includes direct "
            "identifiers current at as_of for publishable people. Each column shows the first current ID "
            "in lexical order. For all Voteview ICPSR codes and FEC candidate IDs, use entity-"
            "identifiers."
        ),
    ),
    "organization_crosswalk": PublicTableMeta(
        table_name="organization_crosswalk",
        alias="organization-crosswalk",
        catalog_id="urn:spicyentities:dataset:organization-crosswalk",
        layer="answers",
        role="application",
        origin="rule",
        title="ID numbers for organizations across sources",
        purpose=(
            "Matches each organization to the ID numbers other sources use, such as SAM.gov, the SEC, the"
            " IRS and the Federal Election Commission. Shows one number for each source. Separate "
            "organizations can share a tax number."
        ),
        row_meaning="One organization.",
        usage="Don't treat two organizations as the same because they share a tax number (EIN).",
        limitations=(
            "Shows only one number for each source."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="Separate organizations can share a tax number.",
        technical_notes=(
            "Ready-to-join projection placing each publishable organization's current SAM UEI, SEC CIK, "
            "EIN, Regulations.gov agency_code, Federal Register agency_id, FEC committee ID, and Senate "
            "LDA IDs alongside its canonical org_id. Filter by uei, sec_cik, fec_committee_id, "
            "agency_code, agency_id, ein, or org_kind to bridge federal agencies, companies, nonprofits, "
            "and PACs across datasets. EIN is exposed strictly as a crosswalk attribute and is never used"
            " as an automated merge key because distinct entities can share an EIN. Covers publishable "
            "organizations only."
        ),
    ),
    "entity_identifiers": PublicTableMeta(
        table_name="entity_identifiers",
        alias="entity-identifiers",
        catalog_id="urn:spicyentities:dataset:entity-identifiers",
        layer="linked",
        role="derived",
        origin="rule",
        title="All ID numbers for people and organizations",
        purpose=(
            "Every ID number recorded for each person and organization in this catalog, from more than 50"
            " sources, including numbers no longer in use. Dates show when each applied."
        ),
        row_meaning="One ID number from one source.",
        usage=(
            "Check the dates. Some numbers are no longer in use, and a few were later given to someone "
            "else."
        ),
        limitations=(
            "ID numbers whose owner isn't settled are left out."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="Includes old ID numbers, so check the dates each one applied.",
        technical_notes=(
            "Single authoritative identity join surface mapping every publishable (entity_kind, "
            "source_system, source_identifier) triple across 50+ federal and civic identifier systems to "
            "its holding person_id or org_id. Filter by source_system and source_identifier (e.g. "
            "bioguide, sam, sec, fec_committee, regulations_gov_agency, ct_witness_appearance) or by "
            "person_id/org_id to retrieve all current and historical external identifiers. Contains only "
            "identifiers owned by publishable entities; internal or quarantined identifier claims are "
            "omitted. Retired identifiers carry valid_through end dates."
        ),
    ),
    "entity_labels": PublicTableMeta(
        table_name="entity_labels",
        alias="entity-labels",
        catalog_id="urn:spicyentities:dataset:entity-labels",
        layer="linked",
        role="derived",
        origin="rule",
        title="Names of people and organizations",
        purpose=(
            "Current, former, short and trading names for each person and organization, with dates. "
            "Different people and groups can share a name, so use the ID to connect records."
        ),
        row_meaning="One name for one person or organization.",
        usage="Don't use a name to connect records. Different people and organizations can share one.",
        limitations=(
            "Other names may exist that no source here recorded."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="Names aren't unique, so connect records by ID.",
        technical_notes=(
            "Dated name history recording canonical, doing-business-as (dba), former, short, and alias "
            "labels for every publishable person and organization across tenures. Filter by entity_id "
            "(sorted ascending) or label_kind to trace agency renames, corporate DBA names, and "
            "historical aliases without confusing names for identity keys. Covers publishable entities "
            "only. Names are non-unique descriptive labels, never join keys; always join through entity-"
            "identifiers or opaque entity IDs."
        ),
    ),
    "entity_judgements": PublicTableMeta(
        table_name="entity_judgements",
        alias="entity-judgements",
        catalog_id="urn:spicyentities:dataset:entity-judgements",
        layer="linked",
        role="evidence",
        origin="rule",
        title="Why two records were matched",
        purpose=(
            "The evidence for treating two ID numbers as the same person or organization. Most matches "
            "were made by rules and some by a reviewer. Rejected matches aren't included."
        ),
        row_meaning="One match between two ID numbers.",
        usage="Each row says whether a rule or a person made the match, and how strong the evidence is.",
        limitations=(
            "Only accepted matches still in use are here. Rejected, uncertain and withdrawn matches are "
            "left out."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="Shows accepted matches only, not ones that were rejected or withdrawn.",
        technical_notes=(
            "Append-only provenance ledger of current, unretracted positive identity judgements linking "
            "pairs of publishable external identifiers with RefSpec E1–E5 evidence grades, combining "
            "deterministic rule reconcilers, owner-ratified rules, and human adjudications (distinguished"
            " by actor and method_version). Filter by left_source_system/left_source_identifier, "
            "right_source_system/right_source_identifier, evidence_grade, actor, or judgement_id to audit"
            " why two registry identifiers were linked to the same entity. Public slice includes strictly"
            " current, unretracted positive judgements where both endpoints belong to publishable "
            "entities; most rows come from deterministic reconciler rules with owner-ratified rules and "
            "human adjudications recorded under actor='owner:*'. Negative, unsure, retracted, and "
            "quarantined review judgements stay internal_evidence_only."
        ),
    ),
    "entity_lifecycle_events": PublicTableMeta(
        table_name="entity_lifecycle_events",
        alias="entity-lifecycle-events",
        catalog_id="urn:spicyentities:dataset:entity-lifecycle-events",
        layer="linked",
        role="derived",
        origin="rule",
        title="Changes to people and organizations",
        purpose=(
            "When organizations and other records were renamed, merged, split or closed, with the source "
            "for each change."
        ),
        row_meaning="One change to one person or organization.",
        usage="To find the ID to use today, look in Current status of IDs.",
        limitations=(
            "A change is left out when it involves a person or organization that isn't published here."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="Shows recorded changes only, so some may be missing.",
        technical_notes=(
            "Dated history of renames, merges, splits, deactivations, reactivations, and succession "
            "transitions affecting publishable entities with source citations. Filter by entity_id, "
            "event_kind, or effective_on to understand why an agency or organization changed names, "
            "merged, split, or redirected. Filtered strictly to events whose entity_id and optional "
            "related_entity_id belong to publishable entities."
        ),
    ),
    "entity_redirects": PublicTableMeta(
        table_name="entity_redirects",
        alias="entity-redirects",
        catalog_id="urn:spicyentities:dataset:entity-redirects",
        layer="linked",
        role="derived",
        origin="rule",
        title="Replaced IDs and their replacements",
        purpose=(
            "Connects each old ID to the ID that replaced it. IDs that were split into several aren't "
            "here. Look for those in Current status of IDs."
        ),
        row_meaning="One old ID.",
        usage="Look up an old ID to find the one that replaced it.",
        limitations=(
            "IDs that were split into several are listed in Current status of IDs instead."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="IDs that were split into several aren't here.",
        technical_notes=(
            "Permanent one-hop redirect map forwarding superseded publishable entity IDs (merged, "
            "duplicate, or rekinded) to their current answering entity ID. Look up superseded_id (sorted "
            "ascending) to forward older published entity references to current_id in a single hop. "
            "Contains only redirects where both superseded_id and current_id are publishable. Split "
            "entities appear in entity-lifecycle-events and entity-resolution rather than single-target "
            "redirects."
        ),
    ),
    "projected_relationships": PublicTableMeta(
        table_name="projected_relationships",
        alias="projected-relationships",
        catalog_id="urn:spicyentities:dataset:projected-relationships",
        layer="answers",
        role="application",
        origin="rule",
        title="Connections between people and organizations",
        purpose=(
            "Who holds which role and who is tied to whom, such as committee members, appointees, "
            "lobbying clients and parent companies. Campaign contributions and personal finances are left"
            " out."
        ),
        row_meaning="One connection between two people or organizations.",
        usage=(
            "Check the dates and whether the connection is current. Sources can disagree, and rows that "
            "conflict are marked."
        ),
        limitations=(
            "A connection is listed only when both sides are published here. No payments of any kind are "
            "included."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="Shows roles and ties only, never money.",
        technical_notes=(
            "Standing role, membership, Senate-confirmed appointment, revolving-door covered-position, "
            "committee, lobbying representation, sponsorship, and corporate parent relationships "
            "projected onto current publishable entity IDs with validity intervals, asserters, and "
            "conflict flags. Filter by subject_entity_id, object_entity_id, relationship_type, or "
            "is_current to trace standing structural links such as committee memberships, Senate-"
            "confirmed appointments (appointed_to), former official revolving-door links "
            "(former_official_of), campaign committees, connected organizations, lobbying clients, and "
            "SAM ultimate parents. Standing structural relationships only—zero money flows or transaction"
            " records. Campaign contribution edges (52 U.S.C. 30111(a)(4)) and financial-disclosure edges"
            " (5 U.S.C. 13107) are prohibited and absent. Both endpoints and every episode must be "
            "publishable."
        ),
    ),
    "relationship_episodes": PublicTableMeta(
        table_name="relationship_episodes",
        alias="relationship-episodes",
        catalog_id="urn:spicyentities:dataset:relationship-episodes",
        layer="answers",
        role="application",
        origin="rule",
        title="Dates of connections between people and organizations",
        purpose=(
            "When each role or connection began and ended. A gap means a break in the source's record. "
            "Campaign contributions and personal finances are left out."
        ),
        row_meaning="One unbroken period of one connection, according to one source.",
        usage="Two sources can give different dates for the same connection, and each has its own rows.",
        limitations=(
            "A connection is listed only when both sides are published here. No payments of any kind are "
            "included."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="A gap between dates is kept as a gap, not filled in.",
        technical_notes=(
            "Contiguous standing relationship episodes per (relationship_key, asserted_by, "
            "episode_ordinal) projected onto current publishable entity IDs with explicit end_kind "
            "classification, date_precision, date_basis, and evidence locators. Filter by "
            "relationship_key, subject_entity_id, object_entity_id, relationship_type, end_kind, or "
            "asserted_by to inspect individual non-bridged service, membership, representation, and "
            "corporate-parent intervals. Standing structural relationship episodes only—zero money flows "
            "or transaction records. Contiguous coalescing never bridges gaps or merges point events. "
            "Campaign contribution edges (52 U.S.C. 30111(a)(4)) and financial-disclosure edges (5 U.S.C."
            " 13107) are prohibited and absent. Both endpoints and every episode must be publishable."
        ),
    ),
    "witness_appearance_decisions": PublicTableMeta(
        table_name="witness_appearance_decisions",
        alias="witness-appearance-decisions",
        catalog_id="urn:spicyentities:dataset:witness-appearance-decisions",
        layer="answers",
        role="application",
        origin="rule",
        title="Hearing witnesses matched to registered lobbyists",
        purpose=(
            "Congressional hearing witnesses found to be the same person as a registered lobbyist. Each "
            "match was approved by a reviewer. A witness missing here may still be a lobbyist."
        ),
        row_meaning="One witness appearance matched to one lobbyist.",
        usage=(
            "Connect records by the witness appearance ID, not by the displayed person key, which can "
            "change."
        ),
        limitations=(
            "Only approved matches are here. Uncertain ones are left out."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="A witness missing here may still be a registered lobbyist.",
        technical_notes=(
            "Owner-ratified linkage surface joining Congressional Tech hearing witness_key appearances to"
            " Senate LDA lobbyist identifiers and hearing meeting metadata. Filter by witness_key (16-hex"
            " Congressional Tech appearance key), lda_lobbyist_id, chamber, or house_event_id. Join to "
            "entity-identifiers where source_system = 'ct_witness_appearance'. Strictly contains "
            "accepted, owner-ratified publishable witness decisions with zero quarantined or unratified "
            "pairs. ct_person_key_display is display-only and must never be used as a join key."
        ),
    ),
}

_UPSTREAM_L1_NOT_REHOSTED = (
    "Schema and provenance metadata only — rows are hosted by the upstream federal publisher "
    "rather than re-hosted as Parquet in SpicyEntities. "
)

# Strictly non-sensitive public federal bulk registries surfaced as metadata-only L1 provenance datasets.
# Zero private individuals, zero witness appearances, zero review queues, zero re-hosted Parquet files.
PUBLIC_L1_SOURCE_META: Mapping[str, PublicTableMeta] = {
    "bioguide_members_ref": PublicTableMeta(
        table_name="bioguide_members_ref",
        alias="bioguide-members-ref",
        catalog_id="urn:spicyentities:dataset:bioguide-members-ref",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Members of Congress from the official directory",
        purpose=(
            "The source list of senators and representatives used to build this catalog, with name, state"
            " and party. Only the description is here. The rows are with the publisher."
        ),
        row_meaning="One member of Congress.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream bulk directory of U.S. Senators and Representatives keyed by Bioguide ID, supplying"
            " canonical legislator names, birth/death years, chamber, state, and party. Reference schema "
            "for the Bioguide legislator feed normalized into SpicyEntities people, entity-identifiers, "
            "and entity-labels. Schema and provenance metadata only — rows are hosted by the upstream "
            "federal publisher rather than re-hosted as Parquet in SpicyEntities."
        ),
        publisher_name="Office of the Historian, U.S. House of Representatives / congress-legislators",
        hosted_parquet=False,
    ),
    "fjc_judges_ref": PublicTableMeta(
        table_name="fjc_judges_ref",
        alias="fjc-judges-ref",
        catalog_id="urn:spicyentities:dataset:fjc-judges-ref",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Federal judges from the Federal Judicial Center",
        purpose=(
            "The source list of federal judges with lifetime appointments used to build this catalog. "
            "Only the description is here. The rows are with the publisher."
        ),
        row_meaning="One judge.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream bulk roster of Article III federal judges keyed by FJC NID, supplying judicial "
            "names, birth/death years, commission dates, and primary CourtListener court IDs. Reference "
            "schema for the FJC biographical feed normalized into SpicyEntities people, entity-"
            "identifiers, and entity-labels. Schema and provenance metadata only — rows are hosted by the"
            " upstream federal publisher rather than re-hosted as Parquet in SpicyEntities."
        ),
        publisher_name="Federal Judicial Center (FJC)",
        hosted_parquet=False,
    ),
    "federal_agencies": PublicTableMeta(
        table_name="federal_agencies",
        alias="federal-agencies",
        catalog_id="urn:spicyentities:dataset:federal-agencies",
        layer="source",
        role="source_record",
        origin="rule",
        title="Federal agencies from official lists",
        purpose=(
            "The source list of federal departments and agencies used to build this catalog, combined "
            "from the Federal Register and other official lists. Only the description is here. The rows "
            "are with the publisher."
        ),
        row_meaning="One federal agency.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Canonical upstream roster of U.S. federal departments, independent agencies, and sub-tier "
            "bureaus compiled from the Federal Register API, GSA Federal Hierarchy, and Regulations.gov "
            "agency codes. Reference schema for the RefSpec Agency Registry View feeding SpicyEntities "
            "organizations, entity-identifiers, entity-labels, and entity-lifecycle-events. Schema and "
            "provenance metadata only — rows are hosted by the upstream federal publisher rather than re-"
            "hosted as Parquet in SpicyEntities."
        ),
        publisher_name="Office of the Federal Register & RefSpec Agency Registry View",
        hosted_parquet=False,
    ),
    "agency_fiscal_codes": PublicTableMeta(
        table_name="agency_fiscal_codes",
        alias="agency-fiscal-codes",
        catalog_id="urn:spicyentities:dataset:agency-fiscal-codes",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Budget codes for federal agencies",
        purpose=(
            "The source list of the codes that budget and spending systems use for federal agencies. Only"
            " the description is here. The rows are with the publisher."
        ),
        row_meaning="One budget code for one agency.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream mapping of CGAC, OMB toptier, and subtier fiscal codes attached to Federal "
            "Hierarchy agency records. Reference schema for federal agency budget/fiscal code bridges "
            "normalized into SpicyEntities entity-identifiers. Schema and provenance metadata only — rows"
            " are hosted by the upstream federal publisher rather than re-hosted as Parquet in "
            "SpicyEntities."
        ),
        publisher_name="U.S. Treasury Bureau of the Fiscal Service (USAspending / OMB)",
        hosted_parquet=False,
    ),
    "sam_entities_ref": PublicTableMeta(
        table_name="sam_entities_ref",
        alias="sam-entities-ref",
        catalog_id="urn:spicyentities:dataset:sam-entities-ref",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Contractors and grant recipients from SAM.gov",
        purpose=(
            "The source list of organizations registered to receive federal contracts and grants. Only "
            "the description is here. The rows are with the publisher."
        ),
        row_meaning="One registered organization.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream public federal contractor and grant recipient registrations keyed by 12-character "
            "Unique Entity Identifier (UEI), including legal names, CAGE codes, and corporate parent "
            "links. Reference schema for the public SAM.gov extract normalized into SpicyEntities "
            "organizations, entity-identifiers, entity-labels, and parent-company projected-"
            "relationships. Schema and provenance metadata only — rows are hosted by the upstream federal"
            " publisher rather than re-hosted as Parquet in SpicyEntities."
        ),
        publisher_name="U.S. General Services Administration (SAM.gov)",
        hosted_parquet=False,
    ),
    "sec_issuers_ref": PublicTableMeta(
        table_name="sec_issuers_ref",
        alias="sec-issuers-ref",
        catalog_id="urn:spicyentities:dataset:sec-issuers-ref",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Companies that file with the SEC",
        purpose=(
            "The source list of companies and others that file with the Securities and Exchange "
            "Commission. Only the description is here. The rows are with the publisher."
        ),
        row_meaning="One company or other filer.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream bulk roster of SEC EDGAR corporate registrants and public issuers keyed by 10-digit"
            " zero-padded Central Index Key (CIK). Reference schema for public SEC EDGAR issuer metadata "
            "feeding SpicyEntities organizations, entity-identifiers, entity-labels, and cross-registry "
            "entity-judgements. Schema and provenance metadata only — rows are hosted by the upstream "
            "federal publisher rather than re-hosted as Parquet in SpicyEntities."
        ),
        publisher_name="U.S. Securities and Exchange Commission (EDGAR)",
        hosted_parquet=False,
    ),
    "irs_exempt_organizations_ref": PublicTableMeta(
        table_name="irs_exempt_organizations_ref",
        alias="irs-exempt-organizations-ref",
        catalog_id="urn:spicyentities:dataset:irs-exempt-organizations-ref",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Tax-exempt organizations from the IRS",
        purpose=(
            "The source list of charities and other tax-exempt groups, with tax number, type and state. "
            "Only the description is here. The rows are with the publisher."
        ),
        row_meaning="One tax-exempt organization.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream public tax-exempt nonprofit registry keyed by 9-digit Employer Identification "
            "Number (EIN), including legal name, NTEE classification, and state. Reference schema for the"
            " IRS EO BMF public extract feeding SpicyEntities organizations, entity-identifiers, entity-"
            "labels, and corroborating entity-judgements. Schema and provenance metadata only — rows are "
            "hosted by the upstream federal publisher rather than re-hosted as Parquet in SpicyEntities."
        ),
        publisher_name="Internal Revenue Service (IRS EO BMF)",
        hosted_parquet=False,
    ),
    "irs527_ein_attributes": PublicTableMeta(
        table_name="irs527_ein_attributes",
        alias="irs527-ein-attributes",
        catalog_id="urn:spicyentities:dataset:irs527-ein-attributes",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Tax numbers of political organizations",
        purpose=(
            "The source list of tax numbers that political organizations (527 groups) gave the IRS. Used "
            "only to support a match. Only the description is here. The rows are with the publisher."
        ),
        row_meaning="One political organization's tax number.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream corroborating EIN attributes from IRS Form 8871 political organization notices used"
            " to support cross-registry entity matching (never as a standalone merge key). Reference "
            "schema for IRS Form 8871 attributes feeding corroborating cross-registry evidence in entity-"
            "judgements. Schema and provenance metadata only — rows are hosted by the upstream federal "
            "publisher rather than re-hosted as Parquet in SpicyEntities."
        ),
        publisher_name="Internal Revenue Service (Form 8871)",
        hosted_parquet=False,
    ),
    "nppes_providers_ref": PublicTableMeta(
        table_name="nppes_providers_ref",
        alias="nppes-providers-ref",
        catalog_id="urn:spicyentities:dataset:nppes-providers-ref",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Health care organizations and their provider numbers",
        purpose=(
            "The source list of health care organizations and their national provider numbers. Only the "
            "description is here. The rows are with the publisher."
        ),
        row_meaning="One health care organization.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog. Individual doctors and other clinicians are never "
            "published here."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream CMS National Plan and Provider Enumeration System registry keyed by 10-digit NPI, "
            "used strictly for public organizational healthcare entities. Reference schema for CMS NPPES "
            "organizational records feeding SpicyEntities organizations, entity-identifiers, and cross-"
            "registry entity-judgements. Individual private clinicians are excluded from public "
            "SpicyEntities exports. Schema and provenance metadata only — rows are hosted by the upstream"
            " federal publisher rather than re-hosted as Parquet in SpicyEntities."
        ),
        publisher_name="Centers for Medicare & Medicaid Services (CMS NPPES)",
        hosted_parquet=False,
    ),
    "fec_candidates_ref": PublicTableMeta(
        table_name="fec_candidates_ref",
        alias="fec-candidates-ref",
        catalog_id="urn:spicyentities:dataset:fec-candidates-ref",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Federal candidates from the Federal Election Commission",
        purpose=(
            "The source list of candidates for president, Senate and House, with office, party and main "
            "committee. Only the description is here. The rows are with the publisher."
        ),
        row_meaning="One candidate.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog. It lists candidates, not contributions."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream bulk federal candidate master registry keyed by FEC candidate_id, supplying "
            "candidate names, offices sought, parties, and principal campaign committees. Reference "
            "schema for FEC candidate master records normalized into SpicyEntities people, entity-"
            "identifiers, and candidate-committee projected-relationships. Candidate registration roster "
            "only; campaign contribution records are strictly excluded under 52 U.S.C. 30111(a)(4). "
            "Schema and provenance metadata only — rows are hosted by the upstream federal publisher "
            "rather than re-hosted as Parquet in SpicyEntities."
        ),
        publisher_name="Federal Election Commission (FEC)",
        hosted_parquet=False,
    ),
    "fec_committees_ref": PublicTableMeta(
        table_name="fec_committees_ref",
        alias="fec-committees-ref",
        catalog_id="urn:spicyentities:dataset:fec-committees-ref",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Political committees from the Federal Election Commission",
        purpose=(
            "The source list of campaign committees, PACs and party committees. Only the description is "
            "here. The rows are with the publisher."
        ),
        row_meaning="One political committee.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog. It lists committees, not contributions or donors."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream bulk registered political committee roster (campaign committees, PACs, and party "
            "committees) keyed by FEC committee_id. Reference schema for FEC committee master records "
            "normalized into SpicyEntities organizations, entity-identifiers, entity-labels, and "
            "projected-relationships. Committee registration roster only; contribution receipts and donor"
            " records are strictly excluded under 52 U.S.C. 30111(a)(4). Schema and provenance metadata "
            "only — rows are hosted by the upstream federal publisher rather than re-hosted as Parquet in"
            " SpicyEntities."
        ),
        publisher_name="Federal Election Commission (FEC)",
        hosted_parquet=False,
    ),
    "lda_registrants_ref": PublicTableMeta(
        table_name="lda_registrants_ref",
        alias="lda-registrants-ref",
        catalog_id="urn:spicyentities:dataset:lda-registrants-ref",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Lobbying firms from Senate filings",
        purpose=(
            "The source list of firms and organizations registered to lobby. Only the description is "
            "here. The rows are with the publisher."
        ),
        row_meaning="One firm or organization.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream bulk registry of registered lobbying firms and self-filing organizations from "
            "Senate Lobbying Disclosure Act filings keyed by registrant_id. Reference schema for Senate "
            "LDA registrant records normalized into SpicyEntities organizations, entity-identifiers, "
            "entity-labels, and lobbying projected-relationships. Schema and provenance metadata only — "
            "rows are hosted by the upstream federal publisher rather than re-hosted as Parquet in "
            "SpicyEntities."
        ),
        publisher_name="U.S. Senate Office of Public Records (LDA)",
        hosted_parquet=False,
    ),
    "lda_clients_ref": PublicTableMeta(
        table_name="lda_clients_ref",
        alias="lda-clients-ref",
        catalog_id="urn:spicyentities:dataset:lda-clients-ref",
        layer="source",
        role="source_record",
        origin="third_party",
        title="Lobbying clients from Senate filings",
        purpose=(
            "The source list of organizations that lobbyists work for. Only the description is here. The "
            "rows are with the publisher."
        ),
        row_meaning="One client of one lobbying firm.",
        usage="Only the description and columns are here. Get the rows from the publisher.",
        limitations=(
            "The rows aren't included in this catalog."
            f" {PUBLIC_BOUNDARIES}"
        ),
        caution_summary="This catalog describes the list but doesn't hold its rows.",
        technical_notes=(
            "Upstream bulk registry of organizations represented in Senate Lobbying Disclosure Act "
            "filings keyed by client_id and linked to filing registrants. Reference schema for Senate LDA"
            " client records normalized into SpicyEntities organizations, entity-identifiers, entity-"
            "labels, and lobbying projected-relationships. Schema and provenance metadata only — rows are"
            " hosted by the upstream federal publisher rather than re-hosted as Parquet in SpicyEntities."
        ),
        publisher_name="U.S. Senate Office of Public Records (LDA)",
        hosted_parquet=False,
    ),
}

ALLOWED_PUBLIC_L1_TABLE_NAMES: frozenset[str] = frozenset(PUBLIC_L1_SOURCE_META)
ALL_PUBLIC_CATALOG_META: Mapping[str, PublicTableMeta] = {
    **PUBLIC_TABLE_META,
    **PUBLIC_L1_SOURCE_META,
}
ALL_PUBLIC_CATALOG_TABLE_NAMES: frozenset[str] = frozenset(ALL_PUBLIC_CATALOG_META)

# Relationships strictly within the public tables (same-release scope).
_PUBLIC_RELATIONSHIPS: tuple[dict[str, Any], ...] = (
    {
        "id": "urn:spicyentities:relationship:organizations-parent",
        "source": {"dataset": "organizations", "paths": [[{"field": "parent_org_id"}]]},
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "skip",
        "meaning": "Links a subagency or subsidiary to its parent publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-identifiers-person",
        "source": {
            "dataset": "entity-identifiers",
            "paths": [[{"field": "person_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each publishable person identifier resolves to its holding person.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-identifiers-org",
        "source": {
            "dataset": "entity-identifiers",
            "paths": [[{"field": "org_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each publishable organization identifier resolves to its holding organization.",
    },
    {
        "id": "urn:spicyentities:relationship:person-crosswalk-people",
        "source": {"dataset": "person-crosswalk", "paths": [[{"field": "person_id"}]]},
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each person crosswalk row projects one canonical publishable person.",
    },
    {
        "id": "urn:spicyentities:relationship:organization-crosswalk-organizations",
        "source": {"dataset": "organization-crosswalk", "paths": [[{"field": "org_id"}]]},
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each organization crosswalk row projects one canonical publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-resolution-person",
        "source": {
            "dataset": "entity-resolution",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each person resolution row maps one issued publishable person ID.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-resolution-org",
        "source": {
            "dataset": "entity-resolution",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each organization resolution row maps one issued publishable organization ID.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-resolution-current-person",
        "source": {
            "dataset": "entity-resolution",
            "paths": [[{"field": "current_entity_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "skip",
        "meaning": "Each answering person resolution lands on a current publishable person.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-resolution-current-org",
        "source": {
            "dataset": "entity-resolution",
            "paths": [[{"field": "current_entity_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "skip",
        "meaning": "Each answering organization resolution lands on a current publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:projected-relationships-subject-person",
        "source": {
            "dataset": "projected-relationships",
            "paths": [[{"field": "subject_entity_id"}]],
            "when": {"field": "subject_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each projected person subject lands on a current publishable person.",
    },
    {
        "id": "urn:spicyentities:relationship:projected-relationships-subject-org",
        "source": {
            "dataset": "projected-relationships",
            "paths": [[{"field": "subject_entity_id"}]],
            "when": {"field": "subject_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each projected organization subject lands on a current publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:projected-relationships-object-person",
        "source": {
            "dataset": "projected-relationships",
            "paths": [[{"field": "object_entity_id"}]],
            "when": {"field": "object_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each projected person object lands on a current publishable person.",
    },
    {
        "id": "urn:spicyentities:relationship:projected-relationships-object-org",
        "source": {
            "dataset": "projected-relationships",
            "paths": [[{"field": "object_entity_id"}]],
            "when": {"field": "object_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each projected organization object lands on a current publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-labels-person",
        "source": {
            "dataset": "entity-labels",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each person label names a publishable person.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-labels-org",
        "source": {
            "dataset": "entity-labels",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each organization label names a publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-lifecycle-person",
        "source": {
            "dataset": "entity-lifecycle-events",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each person lifecycle event applies to a publishable person.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-lifecycle-org",
        "source": {
            "dataset": "entity-lifecycle-events",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each organization lifecycle event applies to a publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-redirects-superseded-person",
        "source": {
            "dataset": "entity-redirects",
            "paths": [[{"field": "superseded_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each superseded person ID names a retired publishable person record.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-redirects-superseded-org",
        "source": {
            "dataset": "entity-redirects",
            "paths": [[{"field": "superseded_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each superseded organization ID names a retired publishable organization record.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-redirects-current-person",
        "source": {
            "dataset": "entity-redirects",
            "paths": [[{"field": "current_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each redirected person resolves in one hop to a current publishable person.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-redirects-current-org",
        "source": {
            "dataset": "entity-redirects",
            "paths": [[{"field": "current_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each redirected organization resolves in one hop to a current publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-judgements-left",
        "source": {
            "dataset": "entity-judgements",
            "paths": [
                [{"field": "entity_kind"}],
                [{"field": "left_source_system"}],
                [{"field": "left_source_identifier"}],
            ],
        },
        "target": {
            "dataset": "entity-identifiers",
            "paths": [
                [{"field": "entity_kind"}],
                [{"field": "source_system"}],
                [{"field": "source_identifier"}],
            ],
        },
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "The left side of each publishable positive judgement names an indexed publishable identifier.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-judgements-right",
        "source": {
            "dataset": "entity-judgements",
            "paths": [
                [{"field": "entity_kind"}],
                [{"field": "right_source_system"}],
                [{"field": "right_source_identifier"}],
            ],
        },
        "target": {
            "dataset": "entity-identifiers",
            "paths": [
                [{"field": "entity_kind"}],
                [{"field": "source_system"}],
                [{"field": "source_identifier"}],
            ],
        },
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "The right side of each publishable positive judgement names an indexed publishable identifier.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-lifecycle-related-person",
        "source": {
            "dataset": "entity-lifecycle-events",
            "paths": [[{"field": "related_entity_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "skip",
        "meaning": "When a person lifecycle event names a related successor or target entity, it resolves to a publishable person.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-lifecycle-related-org",
        "source": {
            "dataset": "entity-lifecycle-events",
            "paths": [[{"field": "related_entity_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "skip",
        "meaning": "When an organization lifecycle event names a related successor or target entity, it resolves to a publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:witness-appearance-decisions-witness-key",
        "source": {
            "dataset": "witness-appearance-decisions",
            "paths": [[{"field": "witness_key"}]],
        },
        "target": {
            "dataset": "entity-identifiers",
            "paths": [[{"field": "source_identifier"}]],
            "when": {
                "all": [
                    {"field": "entity_kind", "equals": "person"},
                    {"field": "source_system", "equals": "ct_witness_appearance"},
                ]
            },
        },
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each ratified witness appearance key resolves to its indexed ct_witness_appearance person identifier.",
    },
    {
        "id": "urn:spicyentities:relationship:witness-appearance-decisions-witness-key-current",
        "source": {
            "dataset": "witness-appearance-decisions",
            "paths": [[{"field": "witness_key_current"}]],
        },
        "target": {
            "dataset": "entity-identifiers",
            "paths": [[{"field": "source_identifier"}]],
            "when": {
                "all": [
                    {"field": "entity_kind", "equals": "person"},
                    {"field": "source_system", "equals": "ct_witness_appearance"},
                ]
            },
        },
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "skip",
        "meaning": "Each current witness appearance key resolves to its indexed ct_witness_appearance person identifier.",
    },
    {
        "id": "urn:spicyentities:relationship:witness-appearance-decisions-lda-lobbyist",
        "source": {
            "dataset": "witness-appearance-decisions",
            "paths": [[{"field": "lda_lobbyist_id"}]],
        },
        "target": {
            "dataset": "entity-identifiers",
            "paths": [[{"field": "source_identifier"}]],
            "when": {
                "all": [
                    {"field": "entity_kind", "equals": "person"},
                    {"field": "source_system", "equals": "lda_lobbyist"},
                ]
            },
        },
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each ratified witness decision's Senate LDA lobbyist ID resolves to its indexed lda_lobbyist person identifier.",
    },
    {
        "id": "urn:spicyentities:relationship:federal-agencies-parent",
        "source": {"dataset": "federal-agencies", "paths": [[{"field": "parent_agency_id"}]]},
        "target": {"dataset": "federal-agencies", "paths": [[{"field": "agency_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "version_pair",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "skip",
        "meaning": "Links sub-tier federal agencies to their parent Cabinet department or independent agency.",
    },
    {
        "id": "urn:spicyentities:relationship:fec-candidates-principal-committee",
        "source": {"dataset": "fec-candidates-ref", "paths": [[{"field": "principal_committee_id"}]]},
        "target": {"dataset": "fec-committees-ref", "paths": [[{"field": "committee_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "version_pair",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "skip",
        "meaning": "Links FEC federal candidates to their designated principal campaign committee.",
    },
    {
        "id": "urn:spicyentities:relationship:lda-clients-registrant",
        "source": {"dataset": "lda-clients-ref", "paths": [[{"field": "registrant_id"}]]},
        "target": {"dataset": "lda-registrants-ref", "paths": [[{"field": "registrant_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "version_pair",
        "resolution": "unresolved_allowed",
        "nulls": "reject",
        "meaning": "Links each Senate LDA lobbying client record to its filing registrant.",
    },
    # Parent -> child traversals from organizations (fixes 0/6 follow_relationship ACTION-STALE-CONTEXT)
    {
        "id": "urn:spicyentities:relationship:organizations-child-organizations",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {"dataset": "organizations", "paths": [[{"field": "parent_org_id"}]]},
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a parent publishable organization to its child subagencies or subsidiaries.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-projected-relationships-subject",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {
            "dataset": "projected-relationships",
            "paths": [[{"field": "subject_entity_id"}]],
            "when": {"field": "subject_kind", "equals": "organization"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable organization to standing relationships where it is the subject.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-projected-relationships-object",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {
            "dataset": "projected-relationships",
            "paths": [[{"field": "object_entity_id"}]],
            "when": {"field": "object_kind", "equals": "organization"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable organization to standing relationships where it is the object.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-entity-identifiers",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {
            "dataset": "entity-identifiers",
            "paths": [[{"field": "org_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable organization to all external registry identifiers it holds.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-entity-labels",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {
            "dataset": "entity-labels",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Follows a publishable organization to its canonical, DBA, former, short, and alias names.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-organization-crosswalk",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {"dataset": "organization-crosswalk", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Follows a publishable organization to its projected cross-registry identifier crosswalk row.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-entity-redirects-superseded",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {
            "dataset": "entity-redirects",
            "paths": [[{"field": "superseded_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a superseded publishable organization ID to its one-hop redirect record.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-entity-redirects-current",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {
            "dataset": "entity-redirects",
            "paths": [[{"field": "current_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a current publishable organization to superseded IDs that redirect to it.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-entity-resolution",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {
            "dataset": "entity-resolution",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Follows a publishable organization to its authoritative ID resolution and succession row.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-entity-lifecycle-events",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {
            "dataset": "entity-lifecycle-events",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "organization"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable organization to dated rename, merge, split, and succession events.",
    },
    # Parent -> child traversals from people
    {
        "id": "urn:spicyentities:relationship:people-projected-relationships-subject",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {
            "dataset": "projected-relationships",
            "paths": [[{"field": "subject_entity_id"}]],
            "when": {"field": "subject_kind", "equals": "person"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable person to standing relationships where they are the subject.",
    },
    {
        "id": "urn:spicyentities:relationship:people-projected-relationships-object",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {
            "dataset": "projected-relationships",
            "paths": [[{"field": "object_entity_id"}]],
            "when": {"field": "object_kind", "equals": "person"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable person to standing relationships where they are the object.",
    },
    {
        "id": "urn:spicyentities:relationship:people-entity-identifiers",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {
            "dataset": "entity-identifiers",
            "paths": [[{"field": "person_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable person to all external registry identifiers they hold.",
    },
    {
        "id": "urn:spicyentities:relationship:people-entity-labels",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {
            "dataset": "entity-labels",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Follows a publishable person to their canonical, former, short, and alias names.",
    },
    {
        "id": "urn:spicyentities:relationship:people-person-crosswalk",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {"dataset": "person-crosswalk", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Follows a publishable person to their projected cross-registry identifier crosswalk row.",
    },
    {
        "id": "urn:spicyentities:relationship:people-entity-redirects-superseded",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {
            "dataset": "entity-redirects",
            "paths": [[{"field": "superseded_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a superseded publishable person ID to its one-hop redirect record.",
    },
    {
        "id": "urn:spicyentities:relationship:people-entity-redirects-current",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {
            "dataset": "entity-redirects",
            "paths": [[{"field": "current_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a current publishable person to superseded IDs that redirect to them.",
    },
    {
        "id": "urn:spicyentities:relationship:people-entity-resolution",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {
            "dataset": "entity-resolution",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "match": "equal",
        "cardinality": "one_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Follows a publishable person to their authoritative ID resolution and succession row.",
    },
    {
        "id": "urn:spicyentities:relationship:people-entity-lifecycle-events",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {
            "dataset": "entity-lifecycle-events",
            "paths": [[{"field": "entity_id"}]],
            "when": {"field": "entity_kind", "equals": "person"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable person to dated rename, merge, split, and succession events.",
    },
    # Parent -> child traversals from entity-identifiers (2nd hop to witness decisions & match judgements)
    {
        "id": "urn:spicyentities:relationship:entity-identifiers-witness-appearance-decisions-witness-key",
        "source": {
            "dataset": "entity-identifiers",
            "paths": [[{"field": "source_identifier"}]],
            "when": {
                "all": [
                    {"field": "entity_kind", "equals": "person"},
                    {"field": "source_system", "equals": "ct_witness_appearance"},
                ]
            },
        },
        "target": {
            "dataset": "witness-appearance-decisions",
            "paths": [[{"field": "witness_key"}]],
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a person's ct_witness_appearance identifier to ratified congressional witness decisions.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-identifiers-witness-appearance-decisions-lda-lobbyist",
        "source": {
            "dataset": "entity-identifiers",
            "paths": [[{"field": "source_identifier"}]],
            "when": {
                "all": [
                    {"field": "entity_kind", "equals": "person"},
                    {"field": "source_system", "equals": "lda_lobbyist"},
                ]
            },
        },
        "target": {
            "dataset": "witness-appearance-decisions",
            "paths": [[{"field": "lda_lobbyist_id"}]],
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a person's lda_lobbyist identifier to ratified congressional witness decisions.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-identifiers-entity-judgements-left",
        "source": {
            "dataset": "entity-identifiers",
            "paths": [
                [{"field": "entity_kind"}],
                [{"field": "source_system"}],
                [{"field": "source_identifier"}],
            ],
        },
        "target": {
            "dataset": "entity-judgements",
            "paths": [
                [{"field": "entity_kind"}],
                [{"field": "left_source_system"}],
                [{"field": "left_source_identifier"}],
            ],
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows an indexed external identifier to publishable positive judgements where it is the left side.",
    },
    {
        "id": "urn:spicyentities:relationship:entity-identifiers-entity-judgements-right",
        "source": {
            "dataset": "entity-identifiers",
            "paths": [
                [{"field": "entity_kind"}],
                [{"field": "source_system"}],
                [{"field": "source_identifier"}],
            ],
        },
        "target": {
            "dataset": "entity-judgements",
            "paths": [
                [{"field": "entity_kind"}],
                [{"field": "right_source_system"}],
                [{"field": "right_source_identifier"}],
            ],
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows an indexed external identifier to publishable positive judgements where it is the right side.",
    },
)

# Additive v68 relationship-episodes edges; included only when `relationship_episodes` is in the catalog.
_EPISODE_RELATIONSHIPS: tuple[dict[str, Any], ...] = (
    {
        "id": "urn:spicyentities:relationship:relationship-episodes-projected-relationships",
        "source": {"dataset": "relationship-episodes", "paths": [[{"field": "relationship_key"}]]},
        "target": {"dataset": "projected-relationships", "paths": [[{"field": "relationship_key"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each publishable relationship episode rolls up into its projected standing relationship key.",
    },
    {
        "id": "urn:spicyentities:relationship:projected-relationships-relationship-episodes",
        "source": {"dataset": "projected-relationships", "paths": [[{"field": "relationship_key"}]]},
        "target": {"dataset": "relationship-episodes", "paths": [[{"field": "relationship_key"}]]},
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Follows a projected standing relationship key to its contiguous per-asserter episodes.",
    },
    {
        "id": "urn:spicyentities:relationship:relationship-episodes-subject-person",
        "source": {
            "dataset": "relationship-episodes",
            "paths": [[{"field": "subject_entity_id"}]],
            "when": {"field": "subject_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each person relationship episode subject lands on a current publishable person.",
    },
    {
        "id": "urn:spicyentities:relationship:relationship-episodes-subject-org",
        "source": {
            "dataset": "relationship-episodes",
            "paths": [[{"field": "subject_entity_id"}]],
            "when": {"field": "subject_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each organization relationship episode subject lands on a current publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:relationship-episodes-object-person",
        "source": {
            "dataset": "relationship-episodes",
            "paths": [[{"field": "object_entity_id"}]],
            "when": {"field": "object_kind", "equals": "person"},
        },
        "target": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each person relationship episode object lands on a current publishable person.",
    },
    {
        "id": "urn:spicyentities:relationship:relationship-episodes-object-org",
        "source": {
            "dataset": "relationship-episodes",
            "paths": [[{"field": "object_entity_id"}]],
            "when": {"field": "object_kind", "equals": "organization"},
        },
        "target": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "match": "equal",
        "cardinality": "many_to_one",
        "scope": "same_release",
        "resolution": "required",
        "nulls": "reject",
        "meaning": "Each organization relationship episode object lands on a current publishable organization.",
    },
    {
        "id": "urn:spicyentities:relationship:people-relationship-episodes-subject",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {
            "dataset": "relationship-episodes",
            "paths": [[{"field": "subject_entity_id"}]],
            "when": {"field": "subject_kind", "equals": "person"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable person to standing relationship episodes where they are the subject.",
    },
    {
        "id": "urn:spicyentities:relationship:people-relationship-episodes-object",
        "source": {"dataset": "people", "paths": [[{"field": "person_id"}]]},
        "target": {
            "dataset": "relationship-episodes",
            "paths": [[{"field": "object_entity_id"}]],
            "when": {"field": "object_kind", "equals": "person"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable person to standing relationship episodes where they are the object.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-relationship-episodes-subject",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {
            "dataset": "relationship-episodes",
            "paths": [[{"field": "subject_entity_id"}]],
            "when": {"field": "subject_kind", "equals": "organization"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable organization to standing relationship episodes where it is the subject.",
    },
    {
        "id": "urn:spicyentities:relationship:organizations-relationship-episodes-object",
        "source": {"dataset": "organizations", "paths": [[{"field": "org_id"}]]},
        "target": {
            "dataset": "relationship-episodes",
            "paths": [[{"field": "object_entity_id"}]],
            "when": {"field": "object_kind", "equals": "organization"},
        },
        "match": "equal",
        "cardinality": "one_to_many",
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "design_optional",
        "nulls": "reject",
        "meaning": "Follows a publishable organization to standing relationship episodes where it is the object.",
    },
)

# Public DataFusion SQL recipes strictly referencing the hosted public tables.
# Parameters use org_id / person_id matching the parent dataset PK so MCP related_rows auto-binds cleanly.
_ORG_ID_PARAMS: dict[str, Any] = {
    "type": "object",
    "properties": {"org_id": {"type": "string", "minLength": 1}},
    "required": ["org_id"],
    "additionalProperties": False,
}
_PERSON_ID_PARAMS: dict[str, Any] = {
    "type": "object",
    "properties": {"person_id": {"type": "string", "minLength": 1}},
    "required": ["person_id"],
    "additionalProperties": False,
}

_PUBLIC_RECIPE_SPECS: tuple[dict[str, Any], ...] = (
    {
        "id": "urn:spicyentities:recipe:org-projected-relationships",
        "filename": "org_projected_relationships.sql",
        "title": "Organization standing relationships",
        "notes": [
            "Returns all publishable standing relationships where the organization is either subject or object.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "organizations": "organizations",
            "projected_relationships": "projected-relationships",
        },
        "relationships": [
            "urn:spicyentities:relationship:organizations-projected-relationships-subject",
            "urn:spicyentities:relationship:organizations-projected-relationships-object",
        ],
        "parameters": _ORG_ID_PARAMS,
        "resultDataset": "projected-relationships",
        "sql_text": (
            "-- Standing relationships where $org_id is either subject or object.\n"
            "SELECT r.*\n"
            "FROM projected_relationships AS r\n"
            "JOIN organizations AS o\n"
            "  ON o.org_id = $org_id\n"
            " AND (\n"
            "   (r.subject_kind = 'organization' AND r.subject_entity_id = o.org_id)\n"
            "   OR (r.object_kind = 'organization' AND r.object_entity_id = o.org_id)\n"
            " )\n"
            "ORDER BY r.is_current DESC, r.valid_from DESC, r.relationship_key\n"
        ),
    },
    {
        "id": "urn:spicyentities:recipe:org-entity-identifiers",
        "filename": "org_entity_identifiers.sql",
        "title": "Organization cross-registry identifiers",
        "notes": [
            "Lists all external registry identifiers (SAM UEI, SEC CIK, EIN, agency codes, FEC, LDA) held by an organization.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "organizations": "organizations",
            "entity_identifiers": "entity-identifiers",
        },
        "relationships": [
            "urn:spicyentities:relationship:organizations-entity-identifiers",
        ],
        "parameters": _ORG_ID_PARAMS,
        "resultDataset": "entity-identifiers",
        "sql_text": (
            "-- External registry identifiers held by $org_id.\n"
            "SELECT i.*\n"
            "FROM entity_identifiers AS i\n"
            "JOIN organizations AS o\n"
            "  ON i.entity_kind = 'organization'\n"
            " AND i.org_id = o.org_id\n"
            "WHERE o.org_id = $org_id\n"
            "ORDER BY i.is_primary DESC, i.source_system, i.source_identifier\n"
        ),
    },
    {
        "id": "urn:spicyentities:recipe:org-entity-labels",
        "filename": "org_entity_labels.sql",
        "title": "Organization canonical, DBA, former, and alias labels",
        "notes": [
            "Lists all dated canonical, short, DBA, former, and alias labels recorded for an organization.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "organizations": "organizations",
            "entity_labels": "entity-labels",
        },
        "relationships": [
            "urn:spicyentities:relationship:organizations-entity-labels",
        ],
        "parameters": _ORG_ID_PARAMS,
        "resultDataset": "entity-labels",
        "sql_text": (
            "-- Canonical, short, DBA, former, and alias names recorded for $org_id.\n"
            "SELECT l.*\n"
            "FROM entity_labels AS l\n"
            "JOIN organizations AS o\n"
            "  ON l.entity_kind = 'organization'\n"
            " AND l.entity_id = o.org_id\n"
            "WHERE o.org_id = $org_id\n"
            "ORDER BY\n"
            "  CASE l.label_kind\n"
            "    WHEN 'canonical' THEN 0\n"
            "    WHEN 'short' THEN 1\n"
            "    WHEN 'dba' THEN 2\n"
            "    WHEN 'former' THEN 3\n"
            "    ELSE 4\n"
            "  END,\n"
            "  l.valid_from NULLS FIRST,\n"
            "  l.tenure,\n"
            "  l.label\n"
        ),
    },
    {
        "id": "urn:spicyentities:recipe:org-crosswalk",
        "filename": "org_crosswalk.sql",
        "title": "Organization cross-registry identifier crosswalk",
        "notes": [
            "Returns the projected current-identifier crosswalk row for an organization.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "organizations": "organizations",
            "organization_crosswalk": "organization-crosswalk",
        },
        "relationships": [
            "urn:spicyentities:relationship:organizations-organization-crosswalk",
        ],
        "parameters": _ORG_ID_PARAMS,
        "resultDataset": "organization-crosswalk",
        "sql_text": (
            "-- Projected cross-registry identifier crosswalk for $org_id.\n"
            "SELECT x.*\n"
            "FROM organization_crosswalk AS x\n"
            "JOIN organizations AS o\n"
            "  ON x.org_id = o.org_id\n"
            "WHERE o.org_id = $org_id\n"
            "ORDER BY x.org_id\n"
        ),
    },
    {
        "id": "urn:spicyentities:recipe:org-entity-redirects",
        "filename": "org_entity_redirects.sql",
        "title": "Organization superseded and incoming entity redirects",
        "notes": [
            "Returns one-hop redirects where the organization is either superseded_id or current_id.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "organizations": "organizations",
            "entity_redirects": "entity-redirects",
        },
        "relationships": [
            "urn:spicyentities:relationship:organizations-entity-redirects-superseded",
            "urn:spicyentities:relationship:organizations-entity-redirects-current",
        ],
        "parameters": _ORG_ID_PARAMS,
        "resultDataset": "entity-redirects",
        "sql_text": (
            "-- One-hop redirects touching $org_id (either superseded_id or current_id).\n"
            "SELECT r.*\n"
            "FROM entity_redirects AS r\n"
            "JOIN organizations AS o\n"
            "  ON r.entity_kind = 'organization'\n"
            " AND (r.superseded_id = o.org_id OR r.current_id = o.org_id)\n"
            "WHERE o.org_id = $org_id\n"
            "ORDER BY r.since DESC, r.superseded_id\n"
        ),
    },
    {
        "id": "urn:spicyentities:recipe:person-projected-relationships",
        "filename": "person_projected_relationships.sql",
        "title": "Person standing relationships",
        "notes": [
            "Returns all publishable standing relationships (appointments, committee memberships, lobbying, witness representation) where the person is subject or object.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "people": "people",
            "projected_relationships": "projected-relationships",
        },
        "relationships": [
            "urn:spicyentities:relationship:people-projected-relationships-subject",
            "urn:spicyentities:relationship:people-projected-relationships-object",
        ],
        "parameters": _PERSON_ID_PARAMS,
        "resultDataset": "projected-relationships",
        "sql_text": (
            "-- Standing relationships where $person_id is either subject or object.\n"
            "SELECT r.*\n"
            "FROM projected_relationships AS r\n"
            "JOIN people AS p\n"
            "  ON p.person_id = $person_id\n"
            " AND (\n"
            "   (r.subject_kind = 'person' AND r.subject_entity_id = p.person_id)\n"
            "   OR (r.object_kind = 'person' AND r.object_entity_id = p.person_id)\n"
            " )\n"
            "ORDER BY r.is_current DESC, r.valid_from DESC, r.relationship_key\n"
        ),
    },
    {
        "id": "urn:spicyentities:recipe:person-entity-identifiers",
        "filename": "person_entity_identifiers.sql",
        "title": "Person cross-registry identifiers",
        "notes": [
            "Lists all external registry identifiers (Bioguide, FJC, CourtListener, FEC, LDA, witness keys) held by a person.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "people": "people",
            "entity_identifiers": "entity-identifiers",
        },
        "relationships": [
            "urn:spicyentities:relationship:people-entity-identifiers",
        ],
        "parameters": _PERSON_ID_PARAMS,
        "resultDataset": "entity-identifiers",
        "sql_text": (
            "-- External registry identifiers held by $person_id.\n"
            "SELECT i.*\n"
            "FROM entity_identifiers AS i\n"
            "JOIN people AS p\n"
            "  ON i.entity_kind = 'person'\n"
            " AND i.person_id = p.person_id\n"
            "WHERE p.person_id = $person_id\n"
            "ORDER BY i.is_primary DESC, i.source_system, i.source_identifier\n"
        ),
    },
    {
        "id": "urn:spicyentities:recipe:person-entity-labels",
        "filename": "person_entity_labels.sql",
        "title": "Person canonical, former, and alias labels",
        "notes": [
            "Lists all dated canonical, short, former, and alias labels recorded for a person.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "people": "people",
            "entity_labels": "entity-labels",
        },
        "relationships": [
            "urn:spicyentities:relationship:people-entity-labels",
        ],
        "parameters": _PERSON_ID_PARAMS,
        "resultDataset": "entity-labels",
        "sql_text": (
            "-- Canonical, short, former, and alias names recorded for $person_id.\n"
            "SELECT l.*\n"
            "FROM entity_labels AS l\n"
            "JOIN people AS p\n"
            "  ON l.entity_kind = 'person'\n"
            " AND l.entity_id = p.person_id\n"
            "WHERE p.person_id = $person_id\n"
            "ORDER BY\n"
            "  CASE l.label_kind\n"
            "    WHEN 'canonical' THEN 0\n"
            "    WHEN 'short' THEN 1\n"
            "    WHEN 'dba' THEN 2\n"
            "    WHEN 'former' THEN 3\n"
            "    ELSE 4\n"
            "  END,\n"
            "  l.valid_from NULLS FIRST,\n"
            "  l.tenure,\n"
            "  l.label\n"
        ),
    },
    {
        "id": "urn:spicyentities:recipe:person-crosswalk",
        "filename": "person_crosswalk.sql",
        "title": "Person cross-registry identifier crosswalk",
        "notes": [
            "Returns the projected current-identifier crosswalk row for a person.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "people": "people",
            "person_crosswalk": "person-crosswalk",
        },
        "relationships": [
            "urn:spicyentities:relationship:people-person-crosswalk",
        ],
        "parameters": _PERSON_ID_PARAMS,
        "resultDataset": "person-crosswalk",
        "sql_text": (
            "-- Projected cross-registry identifier crosswalk for $person_id.\n"
            "SELECT x.*\n"
            "FROM person_crosswalk AS x\n"
            "JOIN people AS p\n"
            "  ON x.person_id = p.person_id\n"
            "WHERE p.person_id = $person_id\n"
            "ORDER BY x.person_id\n"
        ),
    },
    {
        "id": "urn:spicyentities:recipe:person-entity-redirects",
        "filename": "person_entity_redirects.sql",
        "title": "Person superseded and incoming entity redirects",
        "notes": [
            "Returns one-hop redirects where the person is either superseded_id or current_id.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "people": "people",
            "entity_redirects": "entity-redirects",
        },
        "relationships": [
            "urn:spicyentities:relationship:people-entity-redirects-superseded",
            "urn:spicyentities:relationship:people-entity-redirects-current",
        ],
        "parameters": _PERSON_ID_PARAMS,
        "resultDataset": "entity-redirects",
        "sql_text": (
            "-- One-hop redirects touching $person_id (either superseded_id or current_id).\n"
            "SELECT r.*\n"
            "FROM entity_redirects AS r\n"
            "JOIN people AS p\n"
            "  ON r.entity_kind = 'person'\n"
            " AND (r.superseded_id = p.person_id OR r.current_id = p.person_id)\n"
            "WHERE p.person_id = $person_id\n"
            "ORDER BY r.since DESC, r.superseded_id\n"
        ),
    },
    {
        "id": "urn:spicyentities:recipe:person-witness-appearances",
        "filename": "person_witness_appearances.sql",
        "title": "Person ratified congressional witness appearances (2-hop)",
        "notes": [
            "Traverses 2 hops from people through entity-identifiers (ct_witness_appearance or lda_lobbyist) to owner-ratified witness-appearance-decisions.",
        ],
        "dialect": "datafusion",
        "inputs": {
            "people": "people",
            "entity_identifiers": "entity-identifiers",
            "witness_appearance_decisions": "witness-appearance-decisions",
        },
        "relationships": [
            "urn:spicyentities:relationship:people-entity-identifiers",
            "urn:spicyentities:relationship:entity-identifiers-witness-appearance-decisions-witness-key",
            "urn:spicyentities:relationship:entity-identifiers-witness-appearance-decisions-lda-lobbyist",
        ],
        "parameters": _PERSON_ID_PARAMS,
        "resultDataset": "witness-appearance-decisions",
        "sql_text": (
            "-- 2-hop traversal: people -> entity_identifiers -> witness_appearance_decisions.\n"
            "SELECT w.*\n"
            "FROM witness_appearance_decisions AS w\n"
            "WHERE EXISTS (\n"
            "  SELECT 1\n"
            "  FROM people AS p\n"
            "  JOIN entity_identifiers AS i\n"
            "    ON i.entity_kind = 'person'\n"
            "   AND i.person_id = p.person_id\n"
            "  WHERE p.person_id = $person_id\n"
            "    AND (\n"
            "      (i.source_system = 'ct_witness_appearance'\n"
            "        AND (i.source_identifier = w.witness_key OR i.source_identifier = w.witness_key_current))\n"
            "      OR (i.source_system = 'lda_lobbyist' AND i.source_identifier = w.lda_lobbyist_id)\n"
            "    )\n"
            ")\n"
            "ORDER BY w.decision, w.decision_event_id\n"
        ),
    },
)

PUBLIC_RECIPE_IDS: frozenset[str] = frozenset(spec["id"] for spec in _PUBLIC_RECIPE_SPECS)

_PUBLIC_DERIVATIONS: tuple[dict[str, str], ...] = (
    # L1 upstream bulk government registries -> L3 canonical entity spine & evidence
    {
        "upstream": "bioguide-members-ref",
        "downstream": "people",
        "label": "Legislator spine ingestion",
        "meaning": "Populate canonical person rows for U.S. Senators and Representatives from Bioguide.",
    },
    {
        "upstream": "bioguide-members-ref",
        "downstream": "entity-identifiers",
        "label": "Bioguide ID index",
        "meaning": "Index official Congressional Bioguide IDs against canonical person_id records.",
    },
    {
        "upstream": "fjc-judges-ref",
        "downstream": "people",
        "label": "Federal judge spine ingestion",
        "meaning": "Populate canonical person rows for Article III federal judges from the FJC directory.",
    },
    {
        "upstream": "fjc-judges-ref",
        "downstream": "entity-identifiers",
        "label": "FJC NID index",
        "meaning": "Index Federal Judicial Center judge NIDs against canonical person_id records.",
    },
    {
        "upstream": "fec-candidates-ref",
        "downstream": "people",
        "label": "Federal candidate ingestion",
        "meaning": "Resolve FEC federal candidate registrations onto publishable people.",
    },
    {
        "upstream": "fec-candidates-ref",
        "downstream": "entity-identifiers",
        "label": "FEC candidate ID index",
        "meaning": "Index FEC candidate_id values against canonical person_id records.",
    },
    {
        "upstream": "federal-agencies",
        "downstream": "organizations",
        "label": "Federal agency spine ingestion",
        "meaning": "Populate canonical organization rows and parent hierarchy for federal agencies from RefSpec.",
    },
    {
        "upstream": "federal-agencies",
        "downstream": "entity-identifiers",
        "label": "Federal agency IDs & codes",
        "meaning": "Index Federal Register slugs and Regulations.gov agency codes against org_id records.",
    },
    {
        "upstream": "federal-agencies",
        "downstream": "entity-lifecycle-events",
        "label": "Agency rename & succession history",
        "meaning": "Record historical federal agency renames, splits, and mergers in lifecycle events.",
    },
    {
        "upstream": "agency-fiscal-codes",
        "downstream": "entity-identifiers",
        "label": "USAspending fiscal code index",
        "meaning": "Attach CGAC, OMB toptier, and subtier fiscal codes to federal agency entities.",
    },
    {
        "upstream": "sam-entities-ref",
        "downstream": "organizations",
        "label": "SAM.gov registrant ingestion",
        "meaning": "Populate canonical organization rows for public SAM.gov federal contractors and grantees.",
    },
    {
        "upstream": "sam-entities-ref",
        "downstream": "entity-identifiers",
        "label": "SAM UEI & CAGE index",
        "meaning": "Index SAM.gov 12-character UEI identifiers against canonical org_id records.",
    },
    {
        "upstream": "sec-issuers-ref",
        "downstream": "organizations",
        "label": "SEC issuer ingestion",
        "meaning": "Populate canonical organization rows for SEC EDGAR registrants and public issuers.",
    },
    {
        "upstream": "sec-issuers-ref",
        "downstream": "entity-identifiers",
        "label": "SEC CIK index",
        "meaning": "Index 10-digit zero-padded SEC CIK identifiers against canonical org_id records.",
    },
    {
        "upstream": "sec-issuers-ref",
        "downstream": "entity-judgements",
        "label": "SEC cross-registry matching",
        "meaning": "Supply SEC EDGAR corporate issuer records for high-precision cross-registry match judgements.",
    },
    {
        "upstream": "irs-exempt-organizations-ref",
        "downstream": "organizations",
        "label": "IRS nonprofit ingestion",
        "meaning": "Populate canonical organization rows for tax-exempt nonprofits from IRS EO BMF.",
    },
    {
        "upstream": "irs-exempt-organizations-ref",
        "downstream": "entity-identifiers",
        "label": "IRS EIN index",
        "meaning": "Index IRS Employer Identification Numbers for publishable tax-exempt organizations.",
    },
    {
        "upstream": "irs-exempt-organizations-ref",
        "downstream": "entity-judgements",
        "label": "IRS EO cross-registry matching",
        "meaning": "Supply IRS EO BMF records as corroborating evidence for organization match judgements.",
    },
    {
        "upstream": "irs527-ein-attributes",
        "downstream": "entity-judgements",
        "label": "IRS 527 EIN corroboration",
        "meaning": "Supply IRS Form 8871 EIN attributes as corroborating evidence in political-committee matching.",
    },
    {
        "upstream": "nppes-providers-ref",
        "downstream": "organizations",
        "label": "Organizational NPI ingestion",
        "meaning": "Populate canonical organization rows for public organizational healthcare providers (no individual clinicians).",
    },
    {
        "upstream": "nppes-providers-ref",
        "downstream": "entity-identifiers",
        "label": "Organizational NPI index",
        "meaning": "Index 10-digit CMS NPI identifiers for publishable healthcare organizations.",
    },
    {
        "upstream": "fec-committees-ref",
        "downstream": "organizations",
        "label": "FEC committee ingestion",
        "meaning": "Populate canonical organization rows for FEC registered political committees (rosters only, no contributions).",
    },
    {
        "upstream": "fec-committees-ref",
        "downstream": "entity-identifiers",
        "label": "FEC committee ID index",
        "meaning": "Index FEC committee_id identifiers against canonical org_id records.",
    },
    {
        "upstream": "lda-registrants-ref",
        "downstream": "organizations",
        "label": "LDA registrant ingestion",
        "meaning": "Populate canonical organization rows for registered Senate LDA lobbying firms.",
    },
    {
        "upstream": "lda-registrants-ref",
        "downstream": "entity-identifiers",
        "label": "LDA registrant ID index",
        "meaning": "Index Senate LDA registrant_id values against canonical org_id records.",
    },
    {
        "upstream": "lda-clients-ref",
        "downstream": "organizations",
        "label": "LDA client ingestion",
        "meaning": "Populate canonical organization rows for Senate LDA lobbying client organizations.",
    },
    {
        "upstream": "lda-clients-ref",
        "downstream": "entity-identifiers",
        "label": "LDA client ID index",
        "meaning": "Index Senate LDA client_id values against canonical org_id records.",
    },
    # L3 canonical entity spine & evidence -> L4 answers & crosswalks
    {
        "upstream": "people",
        "downstream": "person-crosswalk",
        "label": "Person identifier crosswalk",
        "meaning": "Project each publishable person's current external identifiers onto one crosswalk row.",
    },
    {
        "upstream": "entity-identifiers",
        "downstream": "person-crosswalk",
        "label": "Current person identifiers",
        "meaning": "Join active Bioguide, FJC, CourtListener person, SCDB justice, FEC candidate, and NPI identifiers as of the release date.",
    },
    {
        "upstream": "organizations",
        "downstream": "organization-crosswalk",
        "label": "Organization identifier crosswalk",
        "meaning": "Project each publishable organization's current external identifiers onto one crosswalk row.",
    },
    {
        "upstream": "entity-identifiers",
        "downstream": "organization-crosswalk",
        "label": "Current organization identifiers",
        "meaning": "Join active SAM UEI, SEC CIK, EIN, agency code, FEC committee, and LDA identifiers.",
    },
    {
        "upstream": "people",
        "downstream": "entity-resolution",
        "label": "Person ID resolution",
        "meaning": "Map each issued publishable person ID to its current answering entity or successors.",
    },
    {
        "upstream": "organizations",
        "downstream": "entity-resolution",
        "label": "Organization ID resolution",
        "meaning": "Map each issued publishable organization ID to its current answering entity or successors.",
    },
    {
        "upstream": "entity-redirects",
        "downstream": "entity-resolution",
        "label": "One-hop redirects",
        "meaning": "Resolve merged and duplicate publishable IDs in one hop to their current entity.",
    },
    {
        "upstream": "entity-lifecycle-events",
        "downstream": "entity-resolution",
        "label": "Succession history",
        "meaning": "Walk split and succession lifecycle events to compute current_successor_entity_ids.",
    },
    {
        "upstream": "entity-identifiers",
        "downstream": "projected-relationships",
        "label": "Standing relationship projection",
        "meaning": "Resolve standing role, membership, and parent-company endpoints to current publishable entities.",
    },
    {
        "upstream": "entity-judgements",
        "downstream": "projected-relationships",
        "label": "Mention endpoint resolution",
        "meaning": "Apply current positive identity judgements to resolve named relationship endpoints.",
    },
    {
        "upstream": "entity-redirects",
        "downstream": "projected-relationships",
        "label": "Redirect resolution",
        "meaning": "Forward superseded endpoint IDs in one hop to current publishable entities.",
    },
    {
        "upstream": "entity-judgements",
        "downstream": "witness-appearance-decisions",
        "label": "Ratified witness matches",
        "meaning": "Publish only witness-to-lobbyist appearances backed by current owner-ratified positive judgements.",
    },
)

_EPISODE_DERIVATIONS: tuple[dict[str, str], ...] = (
    {
        "upstream": "entity-identifiers",
        "downstream": "relationship-episodes",
        "label": "Episode endpoint resolution",
        "meaning": "Resolve standing relationship episode endpoints to current publishable entities.",
    },
    {
        "upstream": "entity-judgements",
        "downstream": "relationship-episodes",
        "label": "Episode mention resolution",
        "meaning": "Apply current positive identity judgements to resolve named episode endpoints.",
    },
    {
        "upstream": "entity-redirects",
        "downstream": "relationship-episodes",
        "label": "Episode redirect resolution",
        "meaning": "Forward superseded episode endpoint IDs in one hop to current publishable entities.",
    },
    {
        "upstream": "relationship-episodes",
        "downstream": "projected-relationships",
        "label": "Standing relationship rollup",
        "meaning": "Aggregate contiguous relationship episodes per key into projected standing relationships.",
    },
)

_PUBLIC_LOOKUP_KEYS: tuple[dict[str, Any], ...] = (
    {
        "dataset": "entity-resolution",
        "fields": ["current_entity_id"],
        "cardinality": "one-to-many",
        "meaning": "Current answering entity_id; multiple superseded IDs may redirect to one current_entity_id.",
    },
    {
        "dataset": "person-crosswalk",
        "fields": ["bioguide_id"],
        "cardinality": "partial",
        "meaning": "Congressional Bioguide member ID (bioguide, e.g. P000197, S000148) linking members of Congress.",
    },
    {
        "dataset": "person-crosswalk",
        "fields": ["fjc_nid"],
        "cardinality": "partial",
        "meaning": "Federal Judicial Center judge NID identifying federal judges.",
    },
    {
        "dataset": "person-crosswalk",
        "fields": ["courtlistener_person_id"],
        "cardinality": "partial",
        "meaning": "CourtListener numeric person ID identifying Article III and non-Article-III federal judges.",
    },
    {
        "dataset": "person-crosswalk",
        "fields": ["scdb_justice_id"],
        "cardinality": "partial",
        "meaning": "Supreme Court Database (SCDB) current numeric justice ID identifying U.S. Supreme Court justices.",
    },
    {
        "dataset": "person-crosswalk",
        "fields": ["fec_candidate_id"],
        "cardinality": "partial",
        "meaning": "FEC candidate identifier (e.g. P80001571) projected when current at as_of.",
    },
    {
        "dataset": "organization-crosswalk",
        "fields": ["uei"],
        "cardinality": "partial",
        "meaning": "SAM.gov 12-character Unique Entity Identifier (UEI) linking federal contractors and grantees.",
    },
    {
        "dataset": "organization-crosswalk",
        "fields": ["sec_cik"],
        "cardinality": "partial",
        "meaning": "SEC 10-digit zero-padded Central Index Key (CIK) identifying EDGAR filers and public issuers.",
    },
    {
        "dataset": "organization-crosswalk",
        "fields": ["fec_committee_id"],
        "cardinality": "partial",
        "meaning": "FEC committee identifier (e.g. C00000935) linking PACs and campaign committees.",
    },
    {
        "dataset": "organization-crosswalk",
        "fields": ["agency_code"],
        "cardinality": "partial",
        "meaning": "Regulations.gov agency code (e.g. EPA, FDA) linking federal agencies to SpicyGov dockets.",
    },
    {
        "dataset": "organization-crosswalk",
        "fields": ["ein"],
        "cardinality": "one-to-many",
        "meaning": "IRS 9-digit Employer Identification Number (crosswalk attribute only; never a merge key).",
    },
    {
        "dataset": "entity-identifiers",
        "fields": ["source_system", "source_identifier"],
        "cardinality": "one-to-many",
        "meaning": "Universal cross-registry lookup across bioguide, fjc, courtlistener_person, scdb_justice, sam (UEI), sec (CIK), fec_committee, regulations_gov_agency (agency_code), and ct_witness_appearance (witness_key).",
    },
    {
        "dataset": "entity-identifiers",
        "fields": ["person_id"],
        "cardinality": "one-to-many",
        "meaning": "Look up all external identifiers held by one publishable person_id.",
    },
    {
        "dataset": "entity-identifiers",
        "fields": ["org_id"],
        "cardinality": "one-to-many",
        "meaning": "Look up all external identifiers held by one publishable org_id.",
    },
    {
        "dataset": "entity-labels",
        "fields": ["entity_id"],
        "cardinality": "one-to-many",
        "meaning": "Look up canonical, former, DBA, short, and alias names recorded for one entity_id.",
    },
    {
        "dataset": "entity-lifecycle-events",
        "fields": ["entity_id"],
        "cardinality": "one-to-many",
        "meaning": "Look up dated rename, merge, split, and succession events for one entity_id.",
    },
    {
        "dataset": "projected-relationships",
        "fields": ["subject_entity_id"],
        "cardinality": "one-to-many",
        "meaning": "Look up standing relationships where entity_id is the subject.",
    },
    {
        "dataset": "projected-relationships",
        "fields": ["object_entity_id"],
        "cardinality": "one-to-many",
        "meaning": "Look up standing relationships where entity_id is the object.",
    },
    {
        "dataset": "witness-appearance-decisions",
        "fields": ["witness_key"],
        "cardinality": "one-to-many",
        "meaning": "Congressional Tech 16-hex witness appearance key (witness_key) linking ratified hearing witness appearances.",
    },
    {
        "dataset": "witness-appearance-decisions",
        "fields": ["lda_lobbyist_id"],
        "cardinality": "one-to-many",
        "meaning": "Senate OPR LDA lobbyist identifier paired with a ratified witness_key.",
    },
)

_EPISODE_LOOKUP_KEYS: tuple[dict[str, Any], ...] = (
    {
        "dataset": "relationship-episodes",
        "fields": ["subject_entity_id"],
        "cardinality": "one-to-many",
        "meaning": "Look up contiguous standing relationship episodes where entity_id is the subject.",
    },
    {
        "dataset": "relationship-episodes",
        "fields": ["object_entity_id"],
        "cardinality": "one-to-many",
        "meaning": "Look up contiguous standing relationship episodes where entity_id is the object.",
    },
)

_PUBLIC_SEARCH_SOURCE_MAP: Mapping[str, dict[str, Any]] = {
    "organizations": {
        "dataset": "organizations",
        "keyFields": ["org_id"],
        "keyEncoding": "raw",
        "directTextFields": ["canonical_name"],
        "snippetSourceFields": {
            "title": ["canonical_name"],
            "summary": ["canonical_name", "org_kind", "state", "country", "status"],
            "body": ["canonical_name", "org_kind", "state", "country", "status", "org_id"],
        },
        "derivedFieldSources": {
            "entity_kinds": ["org_id"],
            "org_kinds": ["org_kind"],
            "states": ["state"],
            "identifier_schemes": ["org_id"],
            "identifiers": ["org_id"],
        },
    },
    "people": {
        "dataset": "people",
        "keyFields": ["person_id"],
        "keyEncoding": "raw",
        "directTextFields": ["canonical_name"],
        "snippetSourceFields": {
            "title": ["canonical_name"],
            "summary": ["canonical_name", "primary_role", "status"],
            "body": ["canonical_name", "primary_role", "status", "person_id"],
        },
        "derivedFieldSources": {
            "entity_kinds": ["person_id"],
            "org_kinds": ["primary_role"],
            "identifier_schemes": ["person_id"],
            "identifiers": ["person_id"],
        },
    },
    "entity_labels": {
        "dataset": "entity-labels",
        "keyFields": ["entity_id", "label_kind", "label", "tenure"],
        "keyEncoding": "at",
        "directTextFields": ["label"],
        "snippetSourceFields": {
            "title": ["label", "label_kind"],
            "summary": ["label_kind", "entity_kind", "entity_id"],
            "body": ["label", "label_kind", "entity_kind", "entity_id"],
        },
        "derivedFieldSources": {
            "entity_kinds": ["entity_kind"],
            "org_kinds": ["label_kind"],
            "identifiers": ["entity_id"],
        },
    },
    "entity_identifiers": {
        "dataset": "entity-identifiers",
        "keyFields": ["entity_kind", "source_system", "source_identifier"],
        "keyEncoding": "at",
        "directTextFields": ["source_identifier"],
        "snippetSourceFields": {
            "title": ["source_system", "source_identifier"],
            "summary": ["source_system", "source_identifier", "entity_kind", "person_id", "org_id"],
            "body": ["source_system", "source_identifier", "entity_kind", "person_id", "org_id"],
        },
        "derivedFieldSources": {
            "entity_kinds": ["entity_kind"],
            "identifier_schemes": ["source_system"],
            "identifiers": ["source_system", "source_identifier", "person_id", "org_id"],
        },
    },
    "entity_redirects": {
        "dataset": "entity-redirects",
        "keyFields": ["superseded_id"],
        "keyEncoding": "raw",
        "directTextFields": ["superseded_id"],
        "snippetSourceFields": {
            "title": ["superseded_id", "current_id"],
            "summary": ["superseded_id", "current_id", "entity_kind", "reason"],
            "body": ["superseded_id", "current_id", "entity_kind", "reason"],
        },
        "derivedFieldSources": {
            "entity_kinds": ["entity_kind"],
            "identifiers": ["superseded_id", "current_id"],
        },
    },
}

_PUBLIC_READ_PRESETS: tuple[dict[str, Any], ...] = (
    {
        "id": "public-legislators",
        "dataset": "person-crosswalk",
        "title": "Publishable members of Congress with cross-registry IDs",
        "columns": ["person_id", "canonical_name", "bioguide_id", "fec_candidate_id", "identifier_count"],
        "filters": [{"column": "primary_role", "op": "eq", "value": "legislator"}],
        "sort": [
            {"column": "identifier_count", "direction": "desc"},
            {"column": "person_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "federal-agencies",
        "dataset": "organization-crosswalk",
        "title": "Federal agencies with Federal Register and Regulations.gov codes",
        "columns": ["org_id", "canonical_name", "agency_id", "agency_code", "identifier_count"],
        "filters": [{"column": "org_kind", "op": "eq", "value": "federal_agency"}],
        "sort": [
            {"column": "canonical_name", "direction": "asc"},
            {"column": "org_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "sec-registrants",
        "dataset": "organization-crosswalk",
        "title": "SEC EDGAR registrants with CIK, UEI, and EIN crosswalks",
        "columns": ["org_id", "canonical_name", "sec_cik", "uei", "ein", "state", "identifier_count"],
        "filters": [{"column": "org_kind", "op": "eq", "value": "sec_registrant"}],
        "sort": [
            {"column": "identifier_count", "direction": "desc"},
            {"column": "org_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "congressional-committees",
        "dataset": "organizations",
        "title": "Congressional committees in the organization spine",
        "columns": ["org_id", "canonical_name", "parent_org_id", "status"],
        "filters": [{"column": "org_kind", "op": "eq", "value": "congressional_committee"}],
        "sort": [
            {"column": "canonical_name", "direction": "asc"},
            {"column": "org_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "current-standing-relationships",
        "dataset": "projected-relationships",
        "title": "Current standing civic and corporate relationships",
        "columns": [
            "relationship_type",
            "subject_kind",
            "subject_entity_id",
            "object_kind",
            "object_entity_id",
            "role_detail",
            "valid_from",
            "asserted_by",
        ],
        "filters": [{"column": "is_current", "op": "eq", "value": True}],
        "sort": [
            {"column": "valid_from", "direction": "desc"},
            {"column": "relationship_key", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "ratified-witness-decisions",
        "dataset": "witness-appearance-decisions",
        "title": "Owner-ratified congressional witness appearance links",
        "columns": ["decision_event_id", "witness_key", "lda_lobbyist_id", "chamber", "occasion", "rule"],
        "sort": [
            {"column": "witness_key", "direction": "asc"},
            {"column": "decision_event_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "entity-redirects-history",
        "dataset": "entity-redirects",
        "title": "Recent superseded entity ID redirects",
        "columns": ["superseded_id", "entity_kind", "current_id", "reason", "since"],
        "sort": [
            {"column": "since", "direction": "desc"},
            {"column": "superseded_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "positive-match-judgements",
        "dataset": "entity-judgements",
        "title": "Publishable positive identity match judgements",
        "columns": [
            "judgement_id",
            "entity_kind",
            "left_source_system",
            "left_source_identifier",
            "right_source_system",
            "right_source_identifier",
            "evidence_grade",
            "method_version",
        ],
        "sort": [
            {"column": "created_at", "direction": "desc"},
            {"column": "judgement_id", "direction": "asc"},
        ],
        "limit": 25,
    },
)


# ---------------------------------------------------------------------------
# Path, URL, and prefix fail-closed validators
# ---------------------------------------------------------------------------


def _safe_rel_path(value: str, *, label: str = "key", allow_equals: bool = True) -> str:
    if not isinstance(value, str) or not value or value.startswith("/") or "\\" in value:
        raise ValueError(f"Unsafe {label}: {value!r}")
    pattern = _SAFE_PART_WITH_EQ_RE if allow_equals else _SAFE_PART_RE
    parts = value.split("/")
    if any(not part or part in {".", ".."} or not pattern.fullmatch(part) for part in parts):
        raise ValueError(f"Unsafe {label} segment in {value!r}")
    return "/".join(parts)


def validate_sidecar_prefix(prefix: str) -> str:
    """Hard-enforce that ALL sidecar R2 writes stay strictly inside ``ddk-catalogs/spicyentities``."""
    if not isinstance(prefix, str) or not prefix.strip():
        raise ValueError(f"Sidecar prefix must be a non-empty string, got {prefix!r}")
    clean = _safe_rel_path(prefix.strip("/"), label="sidecar_prefix", allow_equals=False)
    if clean != SIDECAR_PREFIX and not clean.startswith(f"{SIDECAR_PREFIX}/"):
        raise ValueError(
            f"Refusing sidecar prefix {clean!r}: ALL SpicyEntities DDK sidecar objects MUST reside "
            f"strictly under {SIDECAR_PREFIX!r} (never ddk-catalogs/spicy-regs/, spicyentities/, or generations/)"
        )
    if clean.lower().endswith(".parquet"):
        raise ValueError(f"Sidecar prefix must not end with .parquet: {clean!r}")
    return clean


def _is_loopback_ip(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    mapped = getattr(ip_obj, "ipv4_mapped", None)
    if mapped is not None:
        return _is_loopback_ip(mapped)
    return bool(ip_obj.is_loopback)


def _is_disallowed_ip(
    ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address,
    *,
    allow_loopback: bool = False,
) -> bool:
    mapped = getattr(ip_obj, "ipv4_mapped", None)
    if mapped is not None:
        return _is_disallowed_ip(mapped, allow_loopback=allow_loopback)
    if ip_obj.is_loopback:
        return not allow_loopback
    return bool(
        not ip_obj.is_global
        or ip_obj.is_private
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    )


def _is_loopback_host(host_clean: str, ip_literal: ipaddress.IPv4Address | ipaddress.IPv6Address | None) -> bool:
    if ip_literal is not None:
        return _is_loopback_ip(ip_literal)
    return host_clean == "localhost" or host_clean.endswith(".localhost")


def _validate_http_url(url: str, *, allow_insecure_http: bool = False, allow_path: bool = True) -> str:
    if not isinstance(url, str) or not url.strip():
        raise ValueError(f"URL must be a non-empty string, got {url!r}")
    raw = url.strip()
    if "?" in raw or "#" in raw:
        raise ValueError(f"URL must not contain query or fragment: {url!r}")
    parts = urlsplit(raw)
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise ValueError(f"URL must not contain credentials: {url!r}")
    if not allow_path and parts.path not in {"", "/"}:
        raise ValueError(f"public_base_url must not contain a path: {url!r}")
    hostname = parts.hostname
    if not parts.netloc or not hostname:
        raise ValueError(f"URL requires host: {url!r}")

    host_clean = hostname.strip("[]").lower()
    try:
        ip_literal: ipaddress.IPv4Address | ipaddress.IPv6Address | None = ipaddress.ip_address(host_clean)
    except ValueError:
        ip_literal = None

    if ip_literal is not None:
        if _is_disallowed_ip(ip_literal, allow_loopback=allow_insecure_http):
            raise ValueError(f"URL resolves to disallowed IP {ip_literal}: {url!r}")
    elif _is_loopback_host(host_clean, None) and not allow_insecure_http:
        raise ValueError(f"Loopback URL requires allow_insecure_http=True: {url!r}")

    scheme = parts.scheme.lower()
    clean = raw.rstrip("/") if not allow_path else raw
    if scheme == "https":
        return clean
    if scheme == "http" and allow_insecure_http and _is_loopback_host(host_clean, ip_literal):
        return clean
    raise ValueError(f"URL must use https (or loopback http with allow_insecure_http=True): {url!r}")


def validate_public_base_url(url: str, *, allow_insecure_http: bool = False) -> str:
    """Validate and normalize the public HTTPS origin (or loopback HTTP in tests)."""
    return _validate_http_url(url, allow_insecure_http=allow_insecure_http, allow_path=False)


def _clean_etag(etag: Any) -> str | None:
    if etag is None:
        return None
    text = str(etag).strip()
    if text.startswith("W/"):
        text = text[2:].strip()
    text = text.strip('"')
    return text or None


def _http_status_from_client_error(exc: Exception) -> int | None:
    resp = getattr(exc, "response", None)
    if not isinstance(resp, Mapping):
        return None
    err = resp.get("Error")
    if isinstance(err, Mapping):
        code = str(err.get("Code", ""))
        if code in {"404", "NoSuchKey", "NotFound"}:
            return 404
        if code in {"409", "412", "PreconditionFailed", "ConditionalRequestConflict"}:
            return 412
    meta = resp.get("ResponseMetadata")
    if isinstance(meta, Mapping) and isinstance(meta.get("HTTPStatusCode"), int):
        status = meta["HTTPStatusCode"]
        return 412 if status == 409 else status
    return None


def _parse_utc_timestamp(value: str, *, label: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise SidecarError(f"{label} must be a non-empty ISO-8601 UTC timestamp, got {value!r}")
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise SidecarError(f"Invalid ISO-8601 timestamp for {label}: {value!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _format_utc_timestamp(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _is_forbidden_table_name(name: str) -> bool:
    low = name.strip().lower()
    if low in FORBIDDEN_SIDECAR_NAMES:
        return True
    if low.replace("-", "_") in FORBIDDEN_SIDECAR_NAMES or low.replace("_", "-") in FORBIDDEN_SIDECAR_NAMES:
        return True
    return any(low.startswith(pref) for pref in pp.FORBIDDEN_TABLE_PREFIXES)


# ---------------------------------------------------------------------------
# Strictly isolated, zero-copy, additive R2 storage adapter + HTTP fetcher
# ---------------------------------------------------------------------------


class SidecarStorageAdapter:
    """DDK ``ObjectStoragePort`` over R2/S3 enforcing zero-copy and strict ``ddk-catalogs/spicyentities/`` isolation.

    Invariants enforced on every write:
    - Hard-refuses any ``.parquet`` PUT (``CATALOG-ZERO-COPY-VIOLATION``).
    - Hard-refuses any key outside ``ddk-catalogs/spicyentities/`` (``CATALOG-WRITE-OUTSIDE-PREFIX``).
    - Non-pointer writes MUST live under ``ddk-catalogs/spicyentities/releases/``, use create-only
      ``IfNoneMatch='*'``, and carry ``Cache-Control: public, max-age=31536000, immutable``.
    - Pointer writes (``current.json``) MUST carry CAS (``if_none_match=True`` or ``if_match=<etag>``)
      and ``Cache-Control: no-store``.
    - Every PUT is followed by ``head_object`` size verification.
    - ``delete_object`` is always refused (strictly additive).
    """

    def __init__(
        self,
        client: Any,
        *,
        bucket: str = DEFAULT_BUCKET,
        sidecar_prefix: str = SIDECAR_PREFIX,
        pointer_key: str | None = None,
    ) -> None:
        for method_name in ("head_object", "get_object", "put_object"):
            if not callable(getattr(client, method_name, None)):
                raise TypeError(f"S3/R2 storage client requires callable {method_name}()")
        resolved_bucket = bucket.strip()
        if not resolved_bucket:
            raise ValueError(f"Invalid bucket: {bucket!r}")
        self.client = client
        self.bucket = resolved_bucket
        self.thread_safe = False
        self.sidecar_prefix = validate_sidecar_prefix(sidecar_prefix)
        self.releases_prefix = f"{self.sidecar_prefix}/releases"
        resolved_pointer = (
            _safe_rel_path(pointer_key, label="pointer_key", allow_equals=False)
            if pointer_key is not None
            else f"{self.sidecar_prefix}/current.json"
        )
        if not resolved_pointer.startswith(f"{self.sidecar_prefix}/") or resolved_pointer.lower().endswith(".parquet"):
            raise ValueError(
                f"pointer_key {resolved_pointer!r} must reside strictly under {self.sidecar_prefix + '/'!r} "
                "and must not be .parquet"
            )
        self.pointer_key = resolved_pointer
        self.put_keys: list[str] = []
        self.put_records: list[dict[str, Any]] = []

    def head_object(self, key: str) -> dict[str, Any]:
        safe_key = _safe_rel_path(key, allow_equals=True)
        try:
            resp = self.client.head_object(Bucket=self.bucket, Key=safe_key)
        except Exception as exc:
            if _http_status_from_client_error(exc) == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object missing: {safe_key}") from exc
            raise
        return {
            "key": safe_key,
            "etag": _clean_etag(resp.get("ETag")),
            "size": resp.get("ContentLength"),
            "contentType": resp.get("ContentType"),
        }

    def get_bytes(
        self,
        key: str,
        *,
        byte_range: tuple[int, int] | None = None,
        if_match: str | None = None,
    ) -> bytes:
        safe_key = _safe_rel_path(key, allow_equals=True)
        kwargs: dict[str, Any] = {"Bucket": self.bucket, "Key": safe_key}
        if byte_range is not None:
            start, end = byte_range
            if (
                not isinstance(start, int)
                or isinstance(start, bool)
                or not isinstance(end, int)
                or isinstance(end, bool)
                or start < 0
                or end < start
            ):
                raise ValueError(f"Invalid byte_range for {safe_key!r}: {byte_range!r}")
            kwargs["Range"] = f"bytes={start}-{end}"
        if if_match is not None:
            kwargs["IfMatch"] = _clean_etag(if_match) or if_match
        try:
            resp = self.client.get_object(**kwargs)
        except Exception as exc:
            status = _http_status_from_client_error(exc)
            if status == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object missing: {safe_key}") from exc
            if status == 412:
                raise CatalogError("CATALOG-UPSTREAM-MUTATED", f"Precondition failed reading {safe_key}") from exc
            raise
        body = resp["Body"]
        try:
            return bytes(body.read())
        finally:
            close = getattr(body, "close", None)
            if callable(close):
                close()

    def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> dict[str, Any]:
        safe_key = _safe_rel_path(key, allow_equals=True)
        if safe_key.lower().endswith(".parquet"):
            raise CatalogError(
                "CATALOG-ZERO-COPY-VIOLATION",
                f"Zero-copy DDK sidecar forbids uploading Parquet objects: {safe_key!r}",
            )
        prefix_slash = f"{self.sidecar_prefix}/"
        if not safe_key.startswith(prefix_slash):
            raise CatalogError(
                "CATALOG-WRITE-OUTSIDE-PREFIX",
                f"DDK sidecar refuses writes outside isolated prefix {prefix_slash!r}: {safe_key!r}",
            )
        if if_match is not None and if_none_match:
            raise ValueError("Cannot specify both if_match and if_none_match")

        clean_if_match = _clean_etag(if_match) if if_match is not None else None
        if safe_key == self.pointer_key:
            if not if_none_match and not clean_if_match:
                raise CatalogError(
                    "CATALOG-REMOTE-CONFLICT",
                    f"CAS precondition (if_none_match=True or if_match) is required when writing {safe_key!r}",
                )
            cache_control = CACHE_CONTROL_POINTER
        else:
            releases_slash = f"{self.releases_prefix}/"
            if not safe_key.startswith(releases_slash):
                raise CatalogError(
                    "CATALOG-WRITE-OUTSIDE-PREFIX",
                    f"Non-pointer sidecar writes must live under {releases_slash!r}: {safe_key!r}",
                )
            if not if_none_match or clean_if_match is not None:
                raise CatalogError(
                    "CATALOG-REMOTE-CONFLICT",
                    f"Immutable release artifact {safe_key!r} requires create-only if_none_match=True",
                )
            cache_control = CACHE_CONTROL_IMMUTABLE

        payload = bytes(data)
        kwargs: dict[str, Any] = {
            "Bucket": self.bucket,
            "Key": safe_key,
            "Body": payload,
            "ContentType": content_type,
            "CacheControl": cache_control,
        }
        if clean_if_match is not None:
            kwargs["IfMatch"] = clean_if_match
        if if_none_match:
            kwargs["IfNoneMatch"] = "*"

        try:
            resp = self.client.put_object(**kwargs)
        except Exception as exc:
            if _http_status_from_client_error(exc) == 412:
                raise CatalogError("CATALOG-REMOTE-CONFLICT", f"CAS precondition failed writing {safe_key}") from exc
            raise

        head = self.head_object(safe_key)
        if head.get("size") != len(payload):
            raise CatalogError(
                "CATALOG-REMOTE-IO",
                f"Uploaded object {safe_key!r} failed HEAD size check ({head.get('size')} != {len(payload)})",
            )

        etag = _clean_etag(resp.get("ETag")) or head.get("etag")
        digest = sha256(payload).hexdigest()
        record = {
            "key": safe_key,
            "etag": etag,
            "sha256": digest,
            "bytes": len(payload),
            "content_type": content_type,
            "cache_control": cache_control,
            "if_match": clean_if_match,
            "if_none_match": if_none_match,
        }
        self.put_keys.append(safe_key)
        self.put_records.append(record)
        return {
            "key": safe_key,
            "etag": etag,
            "sha256": digest,
            "bytes": len(payload),
            "cacheControl": cache_control,
        }

    def delete_object(self, key: str) -> None:
        raise CatalogError(
            "CATALOG-READONLY-DELETE",
            f"DDK sidecar storage is strictly additive; refusing delete of {key!r}",
        )


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        return None


class AnonymousPublicFetcher:
    """No-redirect anonymous HTTPS/HTTP fetcher with explicit ``User-Agent`` propagation."""

    thread_safe = True

    def __init__(
        self,
        public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
        *,
        user_agent: str = SIDECAR_USER_AGENT,
        timeout: float = 30.0,
        allow_insecure_http: bool = False,
    ) -> None:
        self.public_base_url = validate_public_base_url(
            public_base_url,
            allow_insecure_http=allow_insecure_http,
        )
        self.user_agent = (user_agent or "").strip() or SIDECAR_USER_AGENT
        self.timeout = float(timeout)
        self.allow_insecure_http = bool(allow_insecure_http)
        handlers: list[urllib.request.BaseHandler] = [_NoRedirectHandler()]
        if self.allow_insecure_http:
            handlers.insert(0, urllib.request.ProxyHandler({}))
        self._opener = urllib.request.build_opener(*handlers)

    def url_for_key(self, rel_key: str) -> str:
        safe_key = _safe_rel_path(rel_key, allow_equals=True)
        url = f"{self.public_base_url}/{safe_key}"
        if not url.startswith(self.public_base_url + "/"):
            raise CatalogError("CATALOG-REMOTE-IO", f"Key {rel_key!r} escaped public_base_url")
        return url

    def _request_headers(self, *, byte_range: tuple[int, int] | None = None) -> dict[str, str]:
        headers = {
            "User-Agent": self.user_agent,
            "Cache-Control": "no-cache",
            "Accept-Encoding": "identity",
        }
        if byte_range is not None:
            start, end = byte_range
            if (
                not isinstance(start, int)
                or isinstance(start, bool)
                or not isinstance(end, int)
                or isinstance(end, bool)
                or start < 0
                or end < start
            ):
                raise ValueError(f"Invalid byte_range: {byte_range!r}")
            headers["Range"] = f"bytes={start}-{end}"
        return headers

    def fetch_url(
        self,
        url: str,
        *,
        byte_range: tuple[int, int] | None = None,
    ) -> tuple[bytes, str | None]:
        clean_url = _validate_http_url(url, allow_insecure_http=self.allow_insecure_http, allow_path=True)
        req = urllib.request.Request(
            clean_url,
            method="GET",
            headers=self._request_headers(byte_range=byte_range),
        )
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                status = getattr(resp, "status", 200)
                if status in {301, 302, 303, 307, 308}:
                    raise CatalogError("CATALOG-REMOTE-REDIRECT", f"Refusing HTTP {status} redirect for {clean_url}")
                if byte_range is not None and status != 206:
                    raise CatalogError(
                        "CATALOG-REMOTE-INCOMPLETE",
                        f"Expected HTTP 206 Partial Content for range read of {clean_url}, got HTTP {status}",
                    )
                if byte_range is None:
                    body = resp.read()
                else:
                    start, end = byte_range
                    size = end - start + 1
                    content_range = resp.headers.get("Content-Range") or ""
                    body = resp.read(size + 1)
                    if not content_range.startswith(f"bytes {start}-{end}/") or len(body) != size:
                        raise CatalogError(
                            "CATALOG-REMOTE-INCOMPLETE",
                            f"Unexpected HTTP range for {clean_url}: {content_range!r}",
                        )
                etag = _clean_etag(resp.headers.get("ETag"))
                return body, etag
        except urllib.error.HTTPError as exc:
            if exc.code in {301, 302, 303, 307, 308}:
                raise CatalogError("CATALOG-REMOTE-REDIRECT", f"Refusing HTTP {exc.code} redirect for {clean_url}") from exc
            err = CatalogError("CATALOG-REMOTE-IO", f"HTTP {exc.code} fetching {clean_url}")
            setattr(err, "http_status", exc.code)
            raise err from exc
        except urllib.error.URLError as exc:
            raise CatalogError("CATALOG-REMOTE-IO", f"Failed to fetch {clean_url}: {exc.reason}") from exc

    def head_url(self, url: str) -> dict[str, Any]:
        clean_url = _validate_http_url(url, allow_insecure_http=self.allow_insecure_http, allow_path=True)
        req = urllib.request.Request(
            clean_url,
            method="HEAD",
            headers={"User-Agent": self.user_agent, "Accept-Encoding": "identity"},
        )
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                status = getattr(resp, "status", 200)
                if status in {301, 302, 303, 307, 308}:
                    raise CatalogError("CATALOG-REMOTE-REDIRECT", f"Refusing HTTP {status} redirect on HEAD {clean_url}")
                if status not in {200, 206}:
                    err = CatalogError("CATALOG-REMOTE-IO", f"HTTP {status} on HEAD {clean_url}")
                    setattr(err, "http_status", status)
                    raise err
                raw_len = resp.headers.get("Content-Length")
                size = int(raw_len) if raw_len is not None and raw_len.isdigit() else None
                return {
                    "url": clean_url,
                    "status": status,
                    "etag": _clean_etag(resp.headers.get("ETag")),
                    "size": size,
                    "contentType": resp.headers.get("Content-Type"),
                }
        except urllib.error.HTTPError as exc:
            if exc.code in {301, 302, 303, 307, 308}:
                raise CatalogError("CATALOG-REMOTE-REDIRECT", f"Refusing HTTP {exc.code} redirect on HEAD {clean_url}") from exc
            if exc.code == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object missing (HTTP 404): {clean_url}") from exc
            err = CatalogError("CATALOG-REMOTE-IO", f"HTTP {exc.code} on HEAD {clean_url}")
            setattr(err, "http_status", exc.code)
            raise err from exc
        except urllib.error.URLError as exc:
            raise CatalogError("CATALOG-REMOTE-IO", f"Failed HEAD {clean_url}: {exc.reason}") from exc

    def head_key(self, rel_key: str) -> dict[str, Any]:
        safe_key = _safe_rel_path(rel_key, allow_equals=True)
        meta = self.head_url(self.url_for_key(safe_key))
        return {
            "key": safe_key,
            "etag": meta["etag"],
            "size": meta["size"],
            "contentType": meta["contentType"],
        }

    def get_range(self, rel_key: str, start: int, end: int) -> bytes:
        url = self.url_for_key(rel_key)
        try:
            body, _ = self.fetch_url(url, byte_range=(start, end))
        except Exception as exc:
            if getattr(exc, "http_status", None) == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object missing: {rel_key}") from exc
            raise
        return body

    def __call__(self, rel_key: str) -> tuple[bytes, str | None]:
        return self.fetch_url(self.url_for_key(rel_key))


class PublicHttpReadOnlyStorage:
    """Read-only ``ObjectStoragePort`` over anonymous public HTTPS for dry-runs and Range parity checks."""

    thread_safe = True

    def __init__(self, fetcher: AnonymousPublicFetcher) -> None:
        self.fetcher = fetcher

    def head_object(self, key: str) -> dict[str, Any]:
        return self.fetcher.head_key(key)

    def get_bytes(
        self,
        key: str,
        *,
        byte_range: tuple[int, int] | None = None,
        if_match: str | None = None,
    ) -> bytes:
        safe_key = _safe_rel_path(key, allow_equals=True)
        if byte_range is not None:
            if byte_range[1] - byte_range[0] + 1 > MAX_PARQUET_FOOTER_BYTES:
                raise SidecarError(f"Parquet range exceeds {MAX_PARQUET_FOOTER_BYTES}-byte budget for {safe_key}")
            return self.fetcher.get_range(safe_key, byte_range[0], byte_range[1])
        try:
            body, _ = self.fetcher(safe_key)
        except Exception as exc:
            if getattr(exc, "http_status", None) == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object missing: {safe_key}") from exc
            raise
        return body

    def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> dict[str, Any]:
        raise CatalogError(
            "CATALOG-READONLY-DRYRUN",
            f"Read-only dry-run storage forbids writes (refused PUT {key!r})",
        )


# ---------------------------------------------------------------------------
# Pure-Python deterministic Avro OCF encoder/decoder for Iceberg v2 manifests
# ---------------------------------------------------------------------------


def _avro_encode_long(value: int) -> bytes:
    zigzag = (value << 1) ^ (value >> 63)
    if zigzag < 0:
        zigzag &= (1 << 64) - 1
    out = bytearray()
    while (zigzag & ~0x7F) != 0:
        out.append((zigzag & 0x7F) | 0x80)
        zigzag >>= 7
    out.append(zigzag & 0x7F)
    return bytes(out)


def _avro_encode_bytes(data: bytes) -> bytes:
    return _avro_encode_long(len(data)) + data


def _avro_encode_string(text: str) -> bytes:
    return _avro_encode_bytes(text.encode("utf-8"))


def _avro_encode_union(index: int, encoded: bytes = b"") -> bytes:
    return _avro_encode_long(index) + encoded


def _avro_encode_array(encoded_items: Sequence[bytes]) -> bytes:
    if not encoded_items:
        return b"\x00"
    return _avro_encode_long(len(encoded_items)) + b"".join(encoded_items) + b"\x00"


def _avro_encode_map(entries: Mapping[str, bytes]) -> bytes:
    if not entries:
        return b"\x00"
    chunks = [_avro_encode_long(len(entries))]
    for key in sorted(entries):
        chunks.append(_avro_encode_string(key))
        chunks.append(_avro_encode_bytes(entries[key]))
    chunks.append(b"\x00")
    return b"".join(chunks)


def _avro_encode_ocf(
    schema_doc: Mapping[str, Any],
    records_payloads: Sequence[bytes],
    *,
    extra_meta: Mapping[str, str] = (),
) -> bytes:
    schema_bytes = json_dumps(schema_doc, sort_keys=True).encode("utf-8")
    meta: dict[str, bytes] = {
        "avro.codec": b"null",
        "avro.schema": schema_bytes,
    }
    for k, v in dict(extra_meta).items():
        meta[str(k)] = str(v).encode("utf-8")
    records_blob = b"".join(records_payloads)
    sync_marker = sha256(schema_bytes + records_blob).digest()[:16]
    header = b"Obj\x01" + _avro_encode_map(meta) + sync_marker
    if not records_payloads:
        return header
    block = (
        _avro_encode_long(len(records_payloads))
        + _avro_encode_long(len(records_blob))
        + records_blob
        + sync_marker
    )
    return header + block


def _avro_read_long(buf: memoryview, pos: int) -> tuple[int, int]:
    shift = 0
    val = 0
    while True:
        if pos >= len(buf):
            raise SidecarError(f"Truncated Avro varint at offset {pos}")
        if shift > 63:
            raise SidecarError(f"Avro varint overflow at offset {pos}")
        b = buf[pos]
        pos += 1
        if shift == 63 and b > 1:
            raise SidecarError(f"Avro varint overflow at offset {pos - 1}")
        val |= (b & 0x7F) << shift
        if (b & 0x80) == 0:
            break
        shift += 7
    decoded = (val >> 1) ^ -(val & 1)
    return decoded, pos


def _avro_read_bytes(buf: memoryview, pos: int) -> tuple[bytes, int]:
    length, pos = _avro_read_long(buf, pos)
    if length < 0 or pos + length > len(buf):
        raise SidecarError(f"Malformed Avro byte length {length} at offset {pos}")
    return bytes(buf[pos : pos + length]), pos + length


def inspect_avro_ocf_header(data: bytes) -> dict[str, Any]:
    """Validate an Avro Object Container File header, block count, and sync markers."""
    if len(data) < 20 or data[:4] != b"Obj\x01":
        raise SidecarError("Invalid Avro OCF magic header (expected b'Obj\\x01')")
    view = memoryview(data)
    pos = 4
    meta: dict[str, str] = {}
    while True:
        count, pos = _avro_read_long(view, pos)
        if count == 0:
            break
        if count < 0:
            count = -count
            _block_bytes, pos = _avro_read_long(view, pos)
            if _block_bytes < 0 or pos + _block_bytes > len(view):
                raise SidecarError(f"Malformed Avro header metadata block size {_block_bytes} at offset {pos}")
        for _ in range(count):
            k_bytes, pos = _avro_read_bytes(view, pos)
            v_bytes, pos = _avro_read_bytes(view, pos)
            meta[k_bytes.decode("utf-8")] = v_bytes.decode("utf-8")
    if pos + 16 > len(view):
        raise SidecarError("Truncated Avro OCF sync marker")
    sync_marker = bytes(view[pos : pos + 16])
    pos += 16
    schema = json.loads(meta["avro.schema"])
    blocks: list[bytes] = []
    record_count = 0
    while pos < len(view):
        cnt, pos = _avro_read_long(view, pos)
        blen, pos = _avro_read_long(view, pos)
        if cnt < 0 or blen < 0 or pos + blen + 16 > len(view):
            raise SidecarError(f"Malformed Avro OCF block (count={cnt}, bytes={blen}) at offset {pos}")
        block_data = bytes(view[pos : pos + blen])
        pos += blen
        tail_sync = bytes(view[pos : pos + 16])
        pos += 16
        if tail_sync != sync_marker:
            raise SidecarError("Avro OCF block sync marker mismatch")
        record_count += cnt
        blocks.append(block_data)
    return {
        "metadata": meta,
        "schema": schema,
        "record_count": record_count,
        "blocks": blocks,
    }


def _iceberg_kv_int_long_schema(name: str, key_id: int, val_id: int) -> list[Any]:
    return [
        "null",
        {
            "type": "array",
            "logicalType": "map",
            "items": {
                "type": "record",
                "name": name,
                "fields": [
                    {"name": "key", "type": "int", "field-id": key_id},
                    {"name": "value", "type": "long", "field-id": val_id},
                ],
            },
        },
    ]


def _encode_optional_int_long_map(mapping: Mapping[int, int] | None) -> bytes:
    if not mapping:
        return _avro_encode_union(0)
    items = [
        _avro_encode_long(int(k)) + _avro_encode_long(int(v))
        for k, v in sorted(mapping.items())
    ]
    return _avro_encode_union(1, _avro_encode_array(items))


def _encode_optional_long_array(values: Sequence[int] | None) -> bytes:
    if not values:
        return _avro_encode_union(0)
    return _avro_encode_union(1, _avro_encode_array([_avro_encode_long(int(v)) for v in values]))


@dataclass(frozen=True, slots=True)
class ParquetFooterStats:
    """Real Parquet row-group and column metrics extracted zero-copy from a Parquet footer."""

    byte_size: int
    footer_sha256: str
    num_rows: int
    num_row_groups: int
    split_offsets: tuple[int, ...]
    column_sizes: Mapping[int, int]
    value_counts: Mapping[int, int]
    null_value_counts: Mapping[int, int]


def _iceberg_leaf_field_ids(properties: Sequence[Mapping[str, Any]]) -> tuple[int, ...]:
    """Return Parquet leaf-column Iceberg field IDs matching ``ddk.publication.synthesize_iceberg_v2_snapshot``.

    Mirrors ``synthesize_iceberg_v2_snapshot`` and ``odcs_to_iceberg_type`` field-ID allocation:
    each top-level property allocates ``fid``, a ``list`` property additionally allocates
    ``element-id`` (the Parquet primitive leaf field ID), and a ``struct`` property allocates IDs
    for each child property in order.
    """
    next_id = [0]
    leaf_ids: list[int] = []

    def _alloc_id() -> int:
        next_id[0] += 1
        return next_id[0]

    def _visit_type(prop: Mapping[str, Any], current_id: int) -> None:
        logical = str(prop.get("logicalType") or "string").lower()
        if logical == "object":
            for sub in prop.get("properties") or ():
                if not isinstance(sub, Mapping) or "name" not in sub:
                    continue
                sub_id = _alloc_id()
                _visit_type(sub, sub_id)
        elif logical == "array" and isinstance(prop.get("items"), Mapping):
            elem_id = _alloc_id()
            _visit_type(prop["items"], elem_id)
        else:
            leaf_ids.append(current_id)

    for prop in properties:
        fid = _alloc_id()
        _visit_type(prop, fid)
    return tuple(leaf_ids)


def _iceberg_schema_leaf_field_ids(iceberg_schema: Mapping[str, Any]) -> tuple[int, ...]:
    """Extract primitive (leaf) field IDs in depth-first order from an Apache Iceberg v2 schema dict."""
    leaf_ids: list[int] = []

    def _visit(ftype: Any, current_id: int) -> None:
        if isinstance(ftype, Mapping):
            tname = ftype.get("type")
            if tname == "struct":
                for sub in ftype.get("fields") or ():
                    if isinstance(sub, Mapping) and isinstance(sub.get("id"), int):
                        _visit(sub.get("type"), sub["id"])
                return
            if tname == "list" and isinstance(ftype.get("element-id"), int):
                _visit(ftype.get("element"), ftype["element-id"])
                return
            if tname == "map":
                if isinstance(ftype.get("key-id"), int):
                    _visit(ftype.get("key"), ftype["key-id"])
                if isinstance(ftype.get("value-id"), int):
                    _visit(ftype.get("value"), ftype["value-id"])
                return
        leaf_ids.append(current_id)

    for field in iceberg_schema.get("fields") or ():
        if isinstance(field, Mapping) and isinstance(field.get("id"), int):
            _visit(field.get("type"), field["id"])
    return tuple(leaf_ids)


def _disclosed_field_paths(properties: Sequence[Mapping[str, Any]]) -> list[list[dict[str, Any]]]:
    """Build recursive DDK disclosure policy field paths including array element paths (`{'each': True}`)."""
    paths: list[list[dict[str, Any]]] = []

    def _walk(node: Mapping[str, Any], prefix: list[dict[str, Any]]) -> None:
        paths.append(prefix)
        logical = str(node.get("logicalType") or "").lower()
        if logical == "object" and isinstance(node.get("properties"), Sequence):
            for child in node["properties"]:
                if isinstance(child, Mapping) and "name" in child:
                    _walk(child, [*prefix, {"field": str(child["name"])}])
        elif logical == "array" and isinstance(node.get("items"), Mapping):
            _walk(node["items"], [*prefix, {"each": True}])

    for prop in properties:
        if isinstance(prop, Mapping) and "name" in prop:
            _walk(prop, [{"field": str(prop["name"])}])
    return paths


def _read_parquet_footer_stats(
    *,
    local_path: Path | None,
    storage: Any | None,
    remote_key: str,
    expected_size: int,
    num_fields: int | None = None,
    leaf_field_ids: Sequence[int] | None = None,
    strict_column_count: bool = True,
) -> ParquetFooterStats:
    """Extract real Parquet footer SHA-256 and row-group/column statistics without downloading row data."""
    if leaf_field_ids is not None:
        field_ids = tuple(int(fid) for fid in leaf_field_ids)
    elif num_fields is not None:
        field_ids = tuple(range(1, int(num_fields) + 1))
    else:
        raise ValueError("Either leaf_field_ids or num_fields is required")
    if local_path is not None and local_path.is_file():
        size = local_path.stat().st_size
        if size != expected_size:
            raise SidecarError(f"Local Parquet {local_path} size {size} != manifest {expected_size}")
        with local_path.open("rb") as fh:
            header = fh.read(4)
            fh.seek(size - 8)
            trailer = fh.read(8)
            flen = int.from_bytes(trailer[:4], "little")
            if header != b"PAR1" or trailer[4:] != b"PAR1" or not 0 < flen <= size - 12:
                raise SidecarError(f"Invalid Parquet magic/footer in {local_path}")
            fh.seek(size - 8 - flen)
            footer = fh.read(flen)
        pf = pq.ParquetFile(local_path)
    elif storage is not None:
        head = storage.head_object(remote_key)
        size = head.get("size")
        if size is not None and int(size) != expected_size:
            raise SidecarError(f"Remote Parquet {remote_key!r} HEAD size {size} != manifest {expected_size}")
        header = storage.get_bytes(remote_key, byte_range=(0, 3))
        trailer = storage.get_bytes(remote_key, byte_range=(expected_size - 8, expected_size - 1))
        flen = int.from_bytes(trailer[:4], "little")
        if header != b"PAR1" or trailer[4:] != b"PAR1" or not 0 < flen <= expected_size - 12:
            raise SidecarError(f"Invalid remote Parquet magic/footer for {remote_key!r}")
        footer = storage.get_bytes(remote_key, byte_range=(expected_size - 8 - flen, expected_size - 9))
        pf = pq.ParquetFile(pa.BufferReader(header + footer + trailer))
    else:
        raise SidecarError(f"Neither local_path nor storage available to inspect Parquet footer for {remote_key!r}")

    footer_sha = sha256(footer).hexdigest()
    meta = pf.metadata
    schema_matches_leaf_ids = meta.num_columns == len(field_ids)
    if strict_column_count and not schema_matches_leaf_ids:
        raise SidecarError(
            f"Parquet schema for {remote_key!r} has {meta.num_columns} leaf column(s), "
            f"expected {len(field_ids)} matching Iceberg schema leaf field IDs"
        )
    split_offsets: list[int] = []
    col_sizes: dict[int, int] = {}
    val_counts: dict[int, int] = {}
    null_counts: dict[int, int] = {}
    for rg_idx in range(meta.num_row_groups):
        rg = meta.row_group(rg_idx)
        if strict_column_count and rg.num_columns != len(field_ids):
            raise SidecarError(
                f"Parquet row group {rg_idx} for {remote_key!r} has {rg.num_columns} leaf column(s), "
                f"expected {len(field_ids)} matching Iceberg schema leaf field IDs"
            )
        if rg.num_columns > 0:
            c0 = rg.column(0)
            offset = c0.dictionary_page_offset if c0.has_dictionary_page and c0.dictionary_page_offset else c0.data_page_offset
            if isinstance(offset, int) and offset > 0:
                split_offsets.append(offset)
        if schema_matches_leaf_ids and rg.num_columns == len(field_ids):
            for c_idx in range(rg.num_columns):
                fid = field_ids[c_idx]
                col = rg.column(c_idx)
                col_sizes[fid] = col_sizes.get(fid, 0) + int(col.total_compressed_size)
                val_counts[fid] = val_counts.get(fid, 0) + int(col.num_values)
                if col.is_stats_set and col.statistics is not None and col.statistics.has_null_count:
                    null_counts[fid] = null_counts.get(fid, 0) + int(col.statistics.null_count)

    return ParquetFooterStats(
        byte_size=expected_size,
        footer_sha256=footer_sha,
        num_rows=int(meta.num_rows),
        num_row_groups=int(meta.num_row_groups),
        split_offsets=tuple(split_offsets),
        column_sizes=col_sizes,
        value_counts=val_counts,
        null_value_counts=null_counts,
    )


def _build_iceberg_name_mapping(iceberg_schema: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Build an Apache Iceberg v2 Name Mapping (``schema.name-mapping.default``) from a table schema.

    Zero-copy public Parquet files do not embed Parquet ``field_id`` metadata; Iceberg engines
    (including DuckDB ``iceberg_scan()``) require ``schema.name-mapping.default`` in table
    properties to resolve un-ID'd Parquet columns and list elements to their Iceberg field IDs.
    """
    if not isinstance(iceberg_schema, Mapping):
        raise SidecarError("Iceberg schema must be a mapping when building name mapping")
    top_fields = iceberg_schema.get("fields")
    if not isinstance(top_fields, Sequence) or isinstance(top_fields, (str, bytes)):
        raise SidecarError("Iceberg schema is missing a valid 'fields' sequence")

    seen_ids: set[int] = set()

    def _require_field_id(val: Any, *, label: str) -> int:
        if type(val) is not int or val <= 0:
            raise SidecarError(f"Invalid Iceberg field ID for {label}: {val!r}")
        if val in seen_ids:
            raise SidecarError(f"Duplicate Iceberg field ID {val} for {label}")
        seen_ids.add(val)
        return val

    def _require_name(val: Any, *, label: str) -> str:
        if not isinstance(val, str) or not val.strip():
            raise SidecarError(f"Invalid Iceberg field name for {label}: {val!r}")
        return val

    def _entry_for_type(field_id: int, names: list[str], ftype: Any, *, path: str) -> dict[str, Any]:
        entry: dict[str, Any] = {"field-id": field_id, "names": names}
        if isinstance(ftype, Mapping):
            tname = ftype.get("type")
            if tname == "struct":
                raw_sub = ftype.get("fields")
                if not isinstance(raw_sub, Sequence) or isinstance(raw_sub, (str, bytes)):
                    raise SidecarError(f"Iceberg struct {path} is missing a valid 'fields' sequence")
                sub_fields: list[dict[str, Any]] = []
                for idx, sub in enumerate(raw_sub):
                    if not isinstance(sub, Mapping):
                        raise SidecarError(f"Iceberg struct {path}.fields[{idx}] must be a mapping")
                    sub_name = _require_name(sub.get("name"), label=f"{path}.fields[{idx}].name")
                    sub_id = _require_field_id(sub.get("id"), label=f"{path}.{sub_name}")
                    sub_fields.append(
                        _entry_for_type(sub_id, [sub_name], sub.get("type"), path=f"{path}.{sub_name}")
                    )
                if sub_fields:
                    entry["fields"] = sub_fields
            elif tname == "list":
                elem_id = _require_field_id(ftype.get("element-id"), label=f"{path}.element-id")
                if "element" not in ftype:
                    raise SidecarError(f"Iceberg list {path} is missing 'element' type")
                entry["fields"] = [
                    _entry_for_type(elem_id, ["element"], ftype["element"], path=f"{path}.element")
                ]
            elif tname == "map":
                key_id = _require_field_id(ftype.get("key-id"), label=f"{path}.key-id")
                val_id = _require_field_id(ftype.get("value-id"), label=f"{path}.value-id")
                if "key" not in ftype or "value" not in ftype:
                    raise SidecarError(f"Iceberg map {path} is missing 'key' or 'value' type")
                entry["fields"] = [
                    _entry_for_type(key_id, ["key"], ftype["key"], path=f"{path}.key"),
                    _entry_for_type(val_id, ["value"], ftype["value"], path=f"{path}.value"),
                ]
            else:
                raise SidecarError(f"Unsupported Iceberg complex type {tname!r} at {path}")
        elif not isinstance(ftype, str) or not ftype.strip():
            raise SidecarError(f"Invalid Iceberg field type {ftype!r} at {path}")
        return entry

    result: list[dict[str, Any]] = []
    for idx, field in enumerate(top_fields):
        if not isinstance(field, Mapping):
            raise SidecarError(f"Iceberg schema fields[{idx}] must be a mapping")
        fname = _require_name(field.get("name"), label=f"fields[{idx}].name")
        fid = _require_field_id(field.get("id"), label=fname)
        result.append(_entry_for_type(fid, [fname], field.get("type"), path=fname))
    return result


def _unwrap_nullable_avro_type(avro_type: Any) -> tuple[bool, Any]:
    """Return ``(is_default_null_union, inner_type)`` for an Avro field type.

    Per the Avro specification, a nullable union with ``"default": null`` must place ``"null"``
    first (``["null", T]``). Reversed or malformed unions return ``(False, None)``.
    """
    if isinstance(avro_type, list):
        if len(avro_type) == 2 and avro_type[0] == "null" and avro_type[1] != "null":
            return True, avro_type[1]
        return False, None
    return False, avro_type


def _validate_iceberg_manifest_avro_schema(avro_schema: Any, *, table_name: str) -> list[str]:
    """Validate Iceberg v2 ``manifest_entry`` Avro schema requirements needed by Iceberg engines."""
    violations: list[str] = []
    if not isinstance(avro_schema, Mapping) or avro_schema.get("type") != "record":
        return [f"Iceberg Avro manifest for {table_name!r} has invalid top-level Avro record schema"]
    top_fields = {
        str(f.get("name")): f
        for f in (avro_schema.get("fields") or ())
        if isinstance(f, Mapping) and f.get("name")
    }
    data_file_field = top_fields.get("data_file")
    if not isinstance(data_file_field, Mapping) or data_file_field.get("field-id") != 2:
        return [f"Iceberg Avro manifest for {table_name!r} is missing data_file (field-id 2)"]
    df_nullable, df_type = _unwrap_nullable_avro_type(data_file_field.get("type"))
    if df_nullable or not isinstance(df_type, Mapping) or df_type.get("type") != "record":
        return [f"Iceberg Avro manifest for {table_name!r} data_file must be a non-null Avro record"]
    df_fields = {
        str(f.get("name")): f
        for f in (df_type.get("fields") or ())
        if isinstance(f, Mapping) and f.get("name")
    }
    split_field = df_fields.get("split_offsets")
    if not isinstance(split_field, Mapping) or split_field.get("field-id") != 132:
        violations.append(
            f"Iceberg Avro manifest for {table_name!r} is missing data_file.split_offsets (field-id 132)"
        )
    else:
        if "default" not in split_field or split_field.get("default") is not None:
            violations.append(
                f"Iceberg Avro manifest for {table_name!r} data_file.split_offsets (132) must have default null"
            )
        is_nullable, split_arr = _unwrap_nullable_avro_type(split_field.get("type"))
        if (
            not is_nullable
            or not isinstance(split_arr, Mapping)
            or split_arr.get("type") != "array"
            or split_arr.get("element-id") != 133
            or split_arr.get("items") != "long"
        ):
            violations.append(
                f"Iceberg Avro manifest for {table_name!r} data_file.split_offsets (132) "
                "must declare nullable array<long> with element-id 133"
            )
    return violations


def _validate_iceberg_manifest_list_avro_schema(avro_schema: Any, *, table_name: str) -> list[str]:
    """Validate Iceberg v2 ``manifest_file`` Avro schema including optional ``partitions`` (507/508)."""
    violations: list[str] = []
    if not isinstance(avro_schema, Mapping) or avro_schema.get("type") != "record":
        return [f"Iceberg Avro manifest_list for {table_name!r} has invalid top-level Avro record schema"]
    fields = {
        str(f.get("name")): f
        for f in (avro_schema.get("fields") or ())
        if isinstance(f, Mapping) and f.get("name")
    }
    partitions_field = fields.get("partitions")
    if not isinstance(partitions_field, Mapping) or partitions_field.get("field-id") != 507:
        return [
            f"Iceberg Avro manifest_list for {table_name!r} is missing optional partitions field (field-id 507)"
        ]
    if "default" not in partitions_field or partitions_field.get("default") is not None:
        violations.append(
            f"Iceberg Avro manifest_list for {table_name!r} partitions (field-id 507) must have default null"
        )
    is_nullable, part_arr = _unwrap_nullable_avro_type(partitions_field.get("type"))
    if (
        not is_nullable
        or not isinstance(part_arr, Mapping)
        or part_arr.get("type") != "array"
        or part_arr.get("element-id") != 508
    ):
        violations.append(
            f"Iceberg Avro manifest_list for {table_name!r} partitions (field-id 507) "
            "must declare nullable array with element-id 508"
        )
        return violations
    items_rec = part_arr.get("items")
    if not isinstance(items_rec, Mapping) or items_rec.get("type") != "record":
        violations.append(
            f"Iceberg Avro manifest_list for {table_name!r} partitions element-id 508 must be a field_summary record"
        )
        return violations
    summary_fields = {
        str(f.get("name")): f
        for f in (items_rec.get("fields") or ())
        if isinstance(f, Mapping) and f.get("name")
    }
    expected_summary_specs = (
        ("contains_null", 509, False, "boolean"),
        ("contains_nan", 518, True, "boolean"),
        ("lower_bound", 510, True, "bytes"),
        ("upper_bound", 511, True, "bytes"),
    )
    for fname, fid, expect_nullable, expect_prim in expected_summary_specs:
        fspec = summary_fields.get(fname)
        if not isinstance(fspec, Mapping) or fspec.get("field-id") != fid:
            violations.append(
                f"Iceberg Avro manifest_list for {table_name!r} partitions.r508 missing {fname} (field-id {fid})"
            )
            continue
        f_nullable, f_inner = _unwrap_nullable_avro_type(fspec.get("type"))
        if f_nullable != expect_nullable or f_inner != expect_prim:
            violations.append(
                f"Iceberg Avro manifest_list for {table_name!r} partitions.r508.{fname} (field-id {fid}) "
                f"has invalid type {fspec.get('type')!r}"
            )
        if expect_nullable and ("default" not in fspec or fspec.get("default") is not None):
            violations.append(
                f"Iceberg Avro manifest_list for {table_name!r} partitions.r508.{fname} (field-id {fid}) "
                "must have default null"
            )
    return violations


def _json_contains_bool(obj: Any) -> bool:
    if type(obj) is bool:
        return True
    if isinstance(obj, Mapping):
        return any(_json_contains_bool(v) for v in obj.values())
    if isinstance(obj, list):
        return any(_json_contains_bool(item) for item in obj)
    return False


def _validate_iceberg_name_mapping(
    meta_doc: Mapping[str, Any],
    expected_schema: Mapping[str, Any],
    *,
    table_name: str,
) -> list[str]:
    """Validate ``properties['schema.name-mapping.default']`` in Iceberg v2 ``metadata.json``."""
    props = meta_doc.get("properties")
    if not isinstance(props, Mapping):
        return [f"Iceberg table metadata.json for {table_name!r} is missing properties['schema.name-mapping.default']"]
    raw_mapping = props.get("schema.name-mapping.default")
    if not isinstance(raw_mapping, str) or not raw_mapping.strip():
        return [f"Iceberg table metadata.json for {table_name!r} is missing properties['schema.name-mapping.default']"]
    try:
        parsed_mapping = json.loads(raw_mapping)
    except ValueError as exc:
        return [f"Iceberg table metadata.json for {table_name!r} has invalid schema.name-mapping.default JSON: {exc}"]
    if _json_contains_bool(parsed_mapping):
        return [
            f"Iceberg table metadata.json for {table_name!r} schema.name-mapping.default must not contain boolean values"
        ]
    try:
        expected_mapping = _build_iceberg_name_mapping(expected_schema)
    except SidecarError as exc:
        return [f"Iceberg table metadata.json for {table_name!r} has invalid schema for name mapping: {exc}"]
    if parsed_mapping != expected_mapping:
        return [
            f"Iceberg table metadata.json for {table_name!r} schema.name-mapping.default disagrees with schemas[0]"
        ]
    return []


def build_iceberg_v2_manifest_and_list(
    *,
    iceberg_schema: Mapping[str, Any],
    snapshot_id: int,
    data_file_url: str,
    file_size_in_bytes: int,
    record_count: int,
    manifest_url: str,
    footer_stats: ParquetFooterStats | None = None,
) -> tuple[bytes, bytes]:
    """Build deterministic Iceberg v2 Avro OCF data manifest and manifest-list files.

    Both files follow the Apache Iceberg v2 specification and point zero-copy at ``data_file_url``.
    """
    manifest_schema = {
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            {"name": "snapshot_id", "type": ["null", "long"], "default": None, "field-id": 1},
            {"name": "sequence_number", "type": ["null", "long"], "default": None, "field-id": 3},
            {"name": "file_sequence_number", "type": ["null", "long"], "default": None, "field-id": 4},
            {
                "name": "data_file",
                "type": {
                    "type": "record",
                    "name": "r2",
                    "fields": [
                        {"name": "content", "type": "int", "field-id": 134},
                        {"name": "file_path", "type": "string", "field-id": 100},
                        {"name": "file_format", "type": "string", "field-id": 101},
                        {"name": "partition", "type": {"type": "record", "name": "r102", "fields": []}, "field-id": 102},
                        {"name": "record_count", "type": "long", "field-id": 103},
                        {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
                        {
                            "name": "column_sizes",
                            "type": _iceberg_kv_int_long_schema("k117_v118", 117, 118),
                            "default": None,
                            "field-id": 108,
                        },
                        {
                            "name": "value_counts",
                            "type": _iceberg_kv_int_long_schema("k119_v120", 119, 120),
                            "default": None,
                            "field-id": 109,
                        },
                        {
                            "name": "null_value_counts",
                            "type": _iceberg_kv_int_long_schema("k121_v122", 121, 122),
                            "default": None,
                            "field-id": 110,
                        },
                        {
                            "name": "split_offsets",
                            "type": ["null", {"type": "array", "element-id": 133, "items": "long"}],
                            "default": None,
                            "field-id": 132,
                        },
                    ],
                },
                "field-id": 2,
            },
        ],
    }

    data_file_encoded = b"".join(
        [
            _avro_encode_long(0),  # content = DATA (0)
            _avro_encode_string(data_file_url),
            _avro_encode_string("PARQUET"),
            # partition: empty record (0 bytes)
            _avro_encode_long(record_count),
            _avro_encode_long(file_size_in_bytes),
            _encode_optional_int_long_map(footer_stats.column_sizes if footer_stats else None),
            _encode_optional_int_long_map(footer_stats.value_counts if footer_stats else None),
            _encode_optional_int_long_map(footer_stats.null_value_counts if footer_stats else None),
            _encode_optional_long_array(footer_stats.split_offsets if footer_stats else None),
        ]
    )
    manifest_entry_encoded = b"".join(
        [
            _avro_encode_long(1),  # status = ADDED (1)
            _avro_encode_union(1, _avro_encode_long(snapshot_id)),
            _avro_encode_union(1, _avro_encode_long(1)),  # sequence_number
            _avro_encode_union(1, _avro_encode_long(1)),  # file_sequence_number
            data_file_encoded,
        ]
    )
    manifest_bytes = _avro_encode_ocf(
        manifest_schema,
        [manifest_entry_encoded],
        extra_meta={
            "schema": json_dumps(iceberg_schema, sort_keys=True),
            "schema-id": "0",
            "partition-spec": "[]",
            "partition-spec-id": "0",
            "format-version": "2",
            "content": "data",
        },
    )

    manifest_list_schema = {
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string", "field-id": 500},
            {"name": "manifest_length", "type": "long", "field-id": 501},
            {"name": "partition_spec_id", "type": "int", "field-id": 502},
            {"name": "content", "type": "int", "field-id": 517},
            {"name": "sequence_number", "type": "long", "field-id": 515},
            {"name": "min_sequence_number", "type": "long", "field-id": 516},
            {"name": "added_snapshot_id", "type": "long", "field-id": 503},
            {"name": "added_files_count", "type": "int", "field-id": 504},
            {"name": "existing_files_count", "type": "int", "field-id": 505},
            {"name": "deleted_files_count", "type": "int", "field-id": 506},
            {"name": "added_rows_count", "type": "long", "field-id": 512},
            {"name": "existing_rows_count", "type": "long", "field-id": 513},
            {"name": "deleted_rows_count", "type": "long", "field-id": 514},
            {
                "name": "partitions",
                "type": [
                    "null",
                    {
                        "type": "array",
                        "element-id": 508,
                        "items": {
                            "type": "record",
                            "name": "r508",
                            "fields": [
                                {"name": "contains_null", "type": "boolean", "field-id": 509},
                                {"name": "contains_nan", "type": ["null", "boolean"], "default": None, "field-id": 518},
                                {"name": "lower_bound", "type": ["null", "bytes"], "default": None, "field-id": 510},
                                {"name": "upper_bound", "type": ["null", "bytes"], "default": None, "field-id": 511},
                            ],
                        },
                    },
                ],
                "default": None,
                "field-id": 507,
            },
        ],
    }
    manifest_list_record = b"".join(
        [
            _avro_encode_string(manifest_url),
            _avro_encode_long(len(manifest_bytes)),
            _avro_encode_long(0),  # partition_spec_id
            _avro_encode_long(0),  # content = DATA (0)
            _avro_encode_long(1),  # sequence_number
            _avro_encode_long(1),  # min_sequence_number
            _avro_encode_long(snapshot_id),
            _avro_encode_long(1),  # added_files_count
            _avro_encode_long(0),  # existing_files_count
            _avro_encode_long(0),  # deleted_files_count
            _avro_encode_long(record_count),  # added_rows_count
            _avro_encode_long(0),  # existing_rows_count
            _avro_encode_long(0),  # deleted_rows_count
            _avro_encode_union(1, _avro_encode_array(())),  # partitions = [] for unpartitioned spec-id 0
        ]
    )
    manifest_list_bytes = _avro_encode_ocf(
        manifest_list_schema,
        [manifest_list_record],
        extra_meta={
            "snapshot-id": str(snapshot_id),
            "sequence-number": "1",
            "format-version": "2",
        },
    )
    return manifest_bytes, manifest_list_bytes


def decode_iceberg_manifest_list(manifest_list_bytes: bytes) -> list[dict[str, Any]]:
    """Decode ``manifest_file`` entries (including optional ``partitions`` summaries) from an Avro manifest list."""
    parsed = inspect_avro_ocf_header(manifest_list_bytes)
    field_names = {
        str(f.get("name"))
        for f in (parsed["schema"].get("fields") or ())
        if isinstance(f, Mapping) and f.get("name")
    }
    has_partitions = "partitions" in field_names
    out: list[dict[str, Any]] = []
    for block in parsed["blocks"]:
        view = memoryview(block)
        pos = 0
        while pos < len(view):
            mp_bytes, pos = _avro_read_bytes(view, pos)
            mlen, pos = _avro_read_long(view, pos)
            pspec_id, pos = _avro_read_long(view, pos)
            content, pos = _avro_read_long(view, pos)
            seq_num, pos = _avro_read_long(view, pos)
            min_seq_num, pos = _avro_read_long(view, pos)
            added_snap_id, pos = _avro_read_long(view, pos)
            added_files, pos = _avro_read_long(view, pos)
            existing_files, pos = _avro_read_long(view, pos)
            deleted_files, pos = _avro_read_long(view, pos)
            added_rows, pos = _avro_read_long(view, pos)
            existing_rows, pos = _avro_read_long(view, pos)
            deleted_rows, pos = _avro_read_long(view, pos)
            partitions: list[dict[str, Any]] | None = None
            if has_partitions:
                u, pos = _avro_read_long(view, pos)
                if u == 1:
                    partitions = []
                    while True:
                        cnt, pos = _avro_read_long(view, pos)
                        if cnt == 0:
                            break
                        block_byte_size: int | None = None
                        if cnt < 0:
                            cnt = -cnt
                            block_byte_size, pos = _avro_read_long(view, pos)
                            if block_byte_size < 0 or pos + block_byte_size > len(view):
                                raise SidecarError(
                                    f"Malformed Avro array block byte size {block_byte_size} at offset {pos}"
                                )
                        block_start_pos = pos
                        for _i in range(cnt):
                            if pos >= len(view):
                                raise SidecarError("Truncated Avro partitions.r508 record")
                            raw_null = view[pos]
                            if raw_null not in (0, 1):
                                raise SidecarError(
                                    f"Invalid Avro boolean byte {raw_null} for partitions.r508.contains_null"
                                )
                            contains_null = bool(raw_null)
                            pos += 1
                            u_nan, pos = _avro_read_long(view, pos)
                            contains_nan: bool | None = None
                            if u_nan == 1:
                                if pos >= len(view):
                                    raise SidecarError("Truncated Avro partitions.r508.contains_nan")
                                raw_nan = view[pos]
                                if raw_nan not in (0, 1):
                                    raise SidecarError(
                                        f"Invalid Avro boolean byte {raw_nan} for partitions.r508.contains_nan"
                                    )
                                contains_nan = bool(raw_nan)
                                pos += 1
                            elif u_nan != 0:
                                raise SidecarError(
                                    f"Invalid Avro union branch {u_nan} for partitions.r508.contains_nan"
                                )
                            u_lo, pos = _avro_read_long(view, pos)
                            lower_bound: bytes | None = None
                            if u_lo == 1:
                                lower_bound, pos = _avro_read_bytes(view, pos)
                            elif u_lo != 0:
                                raise SidecarError(
                                    f"Invalid Avro union branch {u_lo} for partitions.r508.lower_bound"
                                )
                            u_hi, pos = _avro_read_long(view, pos)
                            upper_bound: bytes | None = None
                            if u_hi == 1:
                                upper_bound, pos = _avro_read_bytes(view, pos)
                            elif u_hi != 0:
                                raise SidecarError(
                                    f"Invalid Avro union branch {u_hi} for partitions.r508.upper_bound"
                                )
                            partitions.append(
                                {
                                    "contains_null": contains_null,
                                    "contains_nan": contains_nan,
                                    "lower_bound": lower_bound,
                                    "upper_bound": upper_bound,
                                }
                            )
                        if block_byte_size is not None and (pos - block_start_pos) != block_byte_size:
                            raise SidecarError(
                                f"Avro array block consumed {pos - block_start_pos} bytes, declared {block_byte_size}"
                            )
                elif u != 0:
                    raise SidecarError(f"Invalid Avro union branch {u} for manifest_list.partitions")
            out.append(
                {
                    "manifest_path": mp_bytes.decode("utf-8"),
                    "manifest_length": mlen,
                    "partition_spec_id": pspec_id,
                    "content": content,
                    "sequence_number": seq_num,
                    "min_sequence_number": min_seq_num,
                    "added_snapshot_id": added_snap_id,
                    "added_files_count": added_files,
                    "existing_files_count": existing_files,
                    "deleted_files_count": deleted_files,
                    "added_rows_count": added_rows,
                    "existing_rows_count": existing_rows,
                    "deleted_rows_count": deleted_rows,
                    "partitions": partitions,
                }
            )
    if len(out) != parsed["record_count"]:
        raise SidecarError(
            f"Decoded {len(out)} Avro manifest_list record(s), OCF header declared {parsed['record_count']}"
        )
    return out


def decode_iceberg_manifest_data_files(manifest_bytes: bytes) -> list[dict[str, Any]]:
    """Decode `file_path`, `file_format`, `record_count`, and `file_size_in_bytes` from our Avro manifest."""
    parsed = inspect_avro_ocf_header(manifest_bytes)
    out: list[dict[str, Any]] = []
    for block in parsed["blocks"]:
        view = memoryview(block)
        pos = 0
        while pos < len(view):
            status, pos = _avro_read_long(view, pos)
            # snapshot_id union
            u, pos = _avro_read_long(view, pos)
            snap_id = None
            if u == 1:
                snap_id, pos = _avro_read_long(view, pos)
            # sequence_number union
            u, pos = _avro_read_long(view, pos)
            if u == 1:
                _, pos = _avro_read_long(view, pos)
            # file_sequence_number union
            u, pos = _avro_read_long(view, pos)
            if u == 1:
                _, pos = _avro_read_long(view, pos)
            content, pos = _avro_read_long(view, pos)
            fp_bytes, pos = _avro_read_bytes(view, pos)
            fmt_bytes, pos = _avro_read_bytes(view, pos)
            rec_count, pos = _avro_read_long(view, pos)
            fsize, pos = _avro_read_long(view, pos)
            # Decode optional maps (column_sizes, value_counts, null_value_counts) + split_offsets
            decoded_maps: list[dict[int, int] | None] = []
            for _ in range(3):
                u, pos = _avro_read_long(view, pos)
                if u == 1:
                    entries_map: dict[int, int] = {}
                    while True:
                        cnt, pos = _avro_read_long(view, pos)
                        if cnt == 0:
                            break
                        if cnt < 0:
                            cnt = -cnt
                            _, pos = _avro_read_long(view, pos)
                        for _i in range(cnt):
                            k_id, pos = _avro_read_long(view, pos)
                            v_val, pos = _avro_read_long(view, pos)
                            entries_map[int(k_id)] = int(v_val)
                    decoded_maps.append(entries_map)
                else:
                    decoded_maps.append(None)
            u, pos = _avro_read_long(view, pos)
            if u == 1:
                while True:
                    cnt, pos = _avro_read_long(view, pos)
                    if cnt == 0:
                        break
                    if cnt < 0:
                        cnt = -cnt
                        _, pos = _avro_read_long(view, pos)
                    for _i in range(cnt):
                        _, pos = _avro_read_long(view, pos)
            out.append(
                {
                    "status": status,
                    "snapshot_id": snap_id,
                    "content": content,
                    "file_path": fp_bytes.decode("utf-8"),
                    "file_format": fmt_bytes.decode("utf-8"),
                    "record_count": rec_count,
                    "file_size_in_bytes": fsize,
                    "column_sizes": decoded_maps[0],
                    "value_counts": decoded_maps[1],
                    "null_value_counts": decoded_maps[2],
                }
            )
    return out


# ---------------------------------------------------------------------------
# Fail-closed publication manifest validation & ODCS v3.2.0 contract assembly
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ValidatedPublicTable:
    """One validated immutable public Parquet table from ``publication.v1.json``."""

    table_name: str
    meta: PublicTableMeta
    remote_key: str
    url: str
    sha256: str
    size: int
    rows: int
    row_groups: int
    sort_key: tuple[str, ...]
    local_path: Path | None = None


@dataclass(frozen=True, slots=True)
class ValidatedPublication:
    """Fail-closed validated ``publication.v1.json`` payload restricted to the public tables."""

    release_id: str
    lock_sha256: str
    published_at: str
    base_url: str
    prefix: str
    public_base_url: str
    privacy_audit: Mapping[str, Any]
    tables: Mapping[str, ValidatedPublicTable]
    raw_manifest: Mapping[str, Any]


def validate_publication_manifest(
    manifest: Mapping[str, Any],
    *,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    public_dir: Path | None = None,
    allow_insecure_http: bool = False,
) -> ValidatedPublication:
    """Fail-closed validation of ``publication.v1.json`` ensuring strictly publishable-only 12 tables."""
    clean_origin = validate_public_base_url(public_base_url, allow_insecure_http=allow_insecure_http)
    if not isinstance(manifest, Mapping):
        raise SidecarError("publication.v1.json must be a JSON object")
    if manifest.get("schemaVersion") != pp.SCHEMA_VERSION:
        raise SidecarError(
            f"Unsupported publication schemaVersion {manifest.get('schemaVersion')!r}; expected {pp.SCHEMA_VERSION!r}"
        )

    audit = manifest.get("privacyAudit")
    if not isinstance(audit, Mapping) or audit.get("passed") is not True:
        raise SidecarError(
            "Fail-closed privacy refusal: publication.v1.json is missing privacyAudit.passed == true"
        )

    release_id = manifest.get("releaseId")
    lock_sha256 = manifest.get("lockSha256")
    published_at = manifest.get("publishedAt")
    if not isinstance(release_id, str) or not release_id.strip():
        raise SidecarError("publication.v1.json missing valid releaseId")
    if not isinstance(lock_sha256, str) or not _HEX64_RE.fullmatch(lock_sha256):
        raise SidecarError(f"publication.v1.json has invalid lockSha256: {lock_sha256!r}")
    eff_published_at = _format_utc_timestamp(_parse_utc_timestamp(str(published_at or ""), label="publishedAt"))

    raw_tables = manifest.get("tables")
    if not isinstance(raw_tables, Mapping) or not raw_tables:
        raise SidecarError("publication.v1.json missing non-empty tables mapping")

    # Fail-closed check for forbidden or non-allowlisted tables
    for name in sorted(raw_tables):
        if _is_forbidden_table_name(name):
            raise SidecarError(
                f"Fail-closed privacy refusal: forbidden internal/quarantine table {name!r} in publication manifest"
            )
        if name not in {s.name for s in pp.publication_tables(release_id)}:
            raise SidecarError(
                f"Fail-closed privacy refusal: non-allowlisted table {name!r} in publication manifest"
            )

    missing_tables = sorted({s.name for s in pp.publication_tables(release_id)} - set(raw_tables))
    if missing_tables:
        raise SidecarError(
            f"publication.v1.json is missing required public table(s): {', '.join(missing_tables)}"
        )

    required_url_prefix = f"{clean_origin}/spicyentities/releases/"
    validated_tables: dict[str, ValidatedPublicTable] = {}
    resolved_public_dir = Path(public_dir).resolve(strict=True) if public_dir is not None else None

    for spec in pp.publication_tables(release_id):
        name = spec.name
        entry = raw_tables[name]
        if not isinstance(entry, Mapping):
            raise SidecarError(f"Table entry {name!r} must be a JSON object")
        if entry.get("audience") != "publishable":
            raise SidecarError(
                f"Fail-closed privacy refusal: table {name!r} has audience={entry.get('audience')!r}, "
                "expected 'publishable'"
            )
        t_sha = entry.get("sha256")
        if not isinstance(t_sha, str) or not _HEX64_RE.fullmatch(t_sha):
            raise SidecarError(f"Table {name!r} has invalid sha256: {t_sha!r}")
        t_bytes = entry.get("bytes")
        t_rows = entry.get("rows")
        if isinstance(t_bytes, bool) or not isinstance(t_bytes, int) or t_bytes <= 0:
            raise SidecarError(f"Table {name!r} has invalid byte size: {t_bytes!r}")
        if isinstance(t_rows, bool) or not isinstance(t_rows, int) or t_rows < 0:
            raise SidecarError(f"Table {name!r} has invalid row count: {t_rows!r}")

        raw_url = str(entry.get("url") or "").strip()
        clean_url = _validate_http_url(raw_url, allow_insecure_http=allow_insecure_http, allow_path=True)
        if not clean_url.startswith(required_url_prefix):
            raise SidecarError(
                f"Fail-closed URL refusal: table {name!r} URL {clean_url!r} must start with {required_url_prefix!r}"
            )
        if not clean_url.endswith(f"/{name}.parquet"):
            raise SidecarError(
                f"Table {name!r} URL {clean_url!r} must end with '/{name}.parquet'"
            )
        remote_key = _safe_rel_path(clean_url[len(clean_origin) + 1 :], label=f"{name}.remote_key", allow_equals=False)
        if not remote_key.startswith("spicyentities/releases/"):
            raise SidecarError(f"Table {name!r} remote_key {remote_key!r} must stay under 'spicyentities/releases/'")

        local_path: Path | None = None
        if resolved_public_dir is not None:
            rel_path = entry.get("path")
            if isinstance(rel_path, str) and rel_path.strip():
                cand = (resolved_public_dir / _safe_rel_path(rel_path, label=f"{name}.path", allow_equals=False)).resolve()
                try:
                    cand.relative_to(resolved_public_dir)
                except ValueError as exc:
                    raise SidecarError(f"Local table path escapes public_dir: {rel_path!r}") from exc
                if cand.is_file():
                    local_path = cand

        validated_tables[name] = ValidatedPublicTable(
            table_name=name,
            meta=PUBLIC_TABLE_META[name],
            remote_key=remote_key,
            url=clean_url,
            sha256=t_sha,
            size=t_bytes,
            rows=t_rows,
            row_groups=int(entry.get("rowGroups") or 1),
            sort_key=tuple(str(k) for k in (entry.get("sortKey") or spec.sort_keys)),
            local_path=local_path,
        )

    # Optional additive `searchEntities` pack (ss-dtum): validate fail-closed when present
    # while keeping backward compatibility with pre-ss-dtum publication.v1.json manifests.
    search_entities = manifest.get("searchEntities")
    if search_entities is not None:
        if not isinstance(search_entities, Mapping):
            raise SidecarError("publication.v1.json searchEntities must be a JSON object")
        if search_entities.get("audience") != "publishable":
            raise SidecarError(
                f"Fail-closed privacy refusal: searchEntities has audience={search_entities.get('audience')!r}, "
                "expected 'publishable'"
            )
        se_sha = search_entities.get("sha256")
        if not isinstance(se_sha, str) or not _HEX64_RE.fullmatch(se_sha):
            raise SidecarError(f"searchEntities has invalid sha256: {se_sha!r}")
        se_bytes = search_entities.get("bytes")
        se_rows = search_entities.get("rows")
        if isinstance(se_bytes, bool) or not isinstance(se_bytes, int) or se_bytes <= 0:
            raise SidecarError(f"searchEntities has invalid byte size: {se_bytes!r}")
        if isinstance(se_rows, bool) or not isinstance(se_rows, int) or se_rows < 0:
            raise SidecarError(f"searchEntities has invalid row count: {se_rows!r}")
        se_url = _validate_http_url(
            str(search_entities.get("url") or "").strip(),
            allow_insecure_http=allow_insecure_http,
            allow_path=True,
        )
        if not se_url.startswith(required_url_prefix):
            raise SidecarError(
                f"Fail-closed URL refusal: searchEntities URL {se_url!r} must start with {required_url_prefix!r}"
            )
        expected_suffix = f"/{pp.SEARCH_ENTITIES_DIR}/part-{se_sha[:12]}.parquet"
        if not se_url.endswith(expected_suffix):
            raise SidecarError(
                f"searchEntities URL {se_url!r} must end with {expected_suffix!r}"
            )
        try:
            se_remote_key = _safe_rel_path(
                se_url[len(clean_origin) + 1 :],
                label="searchEntities.remote_key",
                allow_equals=False,
            )
        except ValueError as exc:
            raise SidecarError(f"Fail-closed URL refusal: {exc}") from exc
        if not se_remote_key.startswith("spicyentities/releases/"):
            raise SidecarError(
                f"searchEntities remote_key {se_remote_key!r} must stay under 'spicyentities/releases/'"
            )
        if "path" in search_entities:
            raw_se_path = search_entities.get("path")
            try:
                se_rel_path = _safe_rel_path(
                    raw_se_path if isinstance(raw_se_path, str) else "",
                    label="searchEntities.path",
                    allow_equals=False,
                )
            except ValueError as exc:
                raise SidecarError(f"Invalid searchEntities.path: {exc}") from exc
            if not se_rel_path.startswith("releases/") or not se_rel_path.endswith(expected_suffix):
                raise SidecarError(
                    f"searchEntities.path {se_rel_path!r} must stay under 'releases/' and end with {expected_suffix!r}"
                )
        raw_sources = search_entities.get("sources")
        if raw_sources is not None:
            if not isinstance(raw_sources, list) or not raw_sources or not all(isinstance(s, str) for s in raw_sources):
                raise SidecarError("searchEntities.sources must be a non-empty list of source IDs")
            for src in raw_sources:
                if _is_forbidden_table_name(src) or src not in pp.SEARCH_ENTITIES_SOURCES:
                    raise SidecarError(
                        f"Fail-closed privacy refusal: disallowed searchEntities source {src!r}"
                    )
        if "keyEncoding" in search_entities:
            raw_enc = search_entities.get("keyEncoding")
            allowed_encs = (
                dict(pp.SEARCH_ENTITIES_KEY_ENCODING),
                dict(pp.LEGACY_SEARCH_ENTITIES_KEY_ENCODING),
            )
            if not isinstance(raw_enc, Mapping) or dict(raw_enc) not in allowed_encs:
                raise SidecarError(
                    f"searchEntities.keyEncoding must be one of {allowed_encs!r}, got {raw_enc!r}"
                )
            if raw_sources is not None and set(raw_enc) != set(raw_sources):
                raise SidecarError(
                    f"searchEntities.keyEncoding keys {sorted(raw_enc)} != searchEntities.sources {sorted(raw_sources)}"
                )
        if "datasetManifest" in search_entities:
            dm = search_entities.get("datasetManifest")
            if not isinstance(dm, Mapping):
                raise SidecarError("searchEntities.datasetManifest must be a JSON object")
            dm_sha = dm.get("sha256")
            if not isinstance(dm_sha, str) or not _HEX64_RE.fullmatch(dm_sha):
                raise SidecarError(f"searchEntities.datasetManifest has invalid sha256: {dm_sha!r}")
            dm_bytes = dm.get("bytes")
            if isinstance(dm_bytes, bool) or not isinstance(dm_bytes, int) or dm_bytes <= 0:
                raise SidecarError(f"searchEntities.datasetManifest has invalid byte size: {dm_bytes!r}")
            expected_dm_suffix = f"/{pp.SEARCH_ENTITIES_DIR}/{pp.SEARCH_ENTITIES_DATASET_FILENAME}"
            raw_dm_path = dm.get("path")
            try:
                dm_rel_path = _safe_rel_path(
                    raw_dm_path if isinstance(raw_dm_path, str) else "",
                    label="searchEntities.datasetManifest.path",
                    allow_equals=False,
                )
            except ValueError as exc:
                raise SidecarError(f"Invalid searchEntities.datasetManifest.path: {exc}") from exc
            if not dm_rel_path.startswith("releases/") or not dm_rel_path.endswith(expected_dm_suffix):
                raise SidecarError(
                    f"searchEntities.datasetManifest.path {dm_rel_path!r} must stay under 'releases/' "
                    f"and end with {expected_dm_suffix!r}"
                )
            if "url" in dm:
                dm_url = _validate_http_url(
                    str(dm.get("url") or "").strip(),
                    allow_insecure_http=allow_insecure_http,
                    allow_path=True,
                )
                if not dm_url.startswith(required_url_prefix) or not dm_url.endswith(expected_dm_suffix):
                    raise SidecarError(
                        f"Fail-closed URL refusal: searchEntities.datasetManifest.url {dm_url!r} must start with "
                        f"{required_url_prefix!r} and end with {expected_dm_suffix!r}"
                    )
                try:
                    dm_remote_key = _safe_rel_path(
                        dm_url[len(clean_origin) + 1 :],
                        label="searchEntities.datasetManifest.remote_key",
                        allow_equals=False,
                    )
                except ValueError as exc:
                    raise SidecarError(f"Fail-closed URL refusal: {exc}") from exc
                if not dm_remote_key.startswith("spicyentities/releases/"):
                    raise SidecarError(
                        f"searchEntities.datasetManifest remote_key {dm_remote_key!r} must stay under 'spicyentities/releases/'"
                    )

    coverage_ledger = manifest.get("coverageLedger")
    if coverage_ledger is not None:
        if not isinstance(coverage_ledger, Mapping):
            raise SidecarError("publication.v1.json coverageLedger must be a JSON object")
        cl_sha = coverage_ledger.get("sha256")
        if not isinstance(cl_sha, str) or not _HEX64_RE.fullmatch(cl_sha):
            raise SidecarError(f"coverageLedger has invalid sha256: {cl_sha!r}")
        cl_bytes = coverage_ledger.get("bytes")
        if isinstance(cl_bytes, bool) or not isinstance(cl_bytes, int) or cl_bytes <= 0:
            raise SidecarError(f"coverageLedger has invalid byte size: {cl_bytes!r}")
        expected_cl_suffix = f"/{pp.COVERAGE_LEDGER_FILENAME}"
        try:
            cl_rel_path = _safe_rel_path(
                coverage_ledger.get("path") if isinstance(coverage_ledger.get("path"), str) else "",
                label="coverageLedger.path",
                allow_equals=False,
            )
        except ValueError as exc:
            raise SidecarError(f"Invalid coverageLedger.path: {exc}") from exc
        if not cl_rel_path.startswith("releases/") or not cl_rel_path.endswith(expected_cl_suffix):
            raise SidecarError(
                f"coverageLedger.path {cl_rel_path!r} must stay under 'releases/' and end with {expected_cl_suffix!r}"
            )
        if "url" in coverage_ledger:
            cl_url = _validate_http_url(
                str(coverage_ledger.get("url") or "").strip(),
                allow_insecure_http=allow_insecure_http,
                allow_path=True,
            )
            if not cl_url.startswith(required_url_prefix) or not cl_url.endswith(expected_cl_suffix):
                raise SidecarError(
                    f"Fail-closed URL refusal: coverageLedger.url {cl_url!r} must start with "
                    f"{required_url_prefix!r} and end with {expected_cl_suffix!r}"
                )
            try:
                cl_remote_key = _safe_rel_path(
                    cl_url[len(clean_origin) + 1 :],
                    label="coverageLedger.remote_key",
                    allow_equals=False,
                )
            except ValueError as exc:
                raise SidecarError(f"Fail-closed URL refusal: {exc}") from exc
            if not cl_remote_key.startswith("spicyentities/releases/"):
                raise SidecarError(
                    f"coverageLedger remote_key {cl_remote_key!r} must stay under 'spicyentities/releases/'"
                )

    return ValidatedPublication(
        release_id=release_id.strip(),
        lock_sha256=lock_sha256,
        published_at=eff_published_at,
        base_url=str(manifest.get("baseUrl") or f"{clean_origin}/spicyentities").rstrip("/"),
        prefix=str(manifest.get("prefix") or "").strip("/"),
        public_base_url=clean_origin,
        privacy_audit=dict(audit),
        tables=validated_tables,
        raw_manifest=dict(manifest),
    )


def _load_datamap_definitions(datamap_dir: Path) -> dict[str, dict[str, Any]]:
    defs_dir = datamap_dir / "definitions"
    out: dict[str, dict[str, Any]] = {}
    if not defs_dir.is_dir():
        return out
    for path in sorted(defs_dir.glob("*.json")):
        out[path.name] = json.loads(path.read_text(encoding="utf-8"))
    return out


_PUBLIC_SUPPLEMENTAL_CONCEPTS: Mapping[tuple[str, str], tuple[str, str, str]] = {
    (
        "witness_appearance_decisions",
        "lda_lobbyist_id",
    ): (
        "urn:ddk:lobbying:concept:lda-lobbyist-id",
        "identifier",
        "Senate Lobbying Disclosure Act identifier for a registered individual lobbyist.",
    ),
    (
        "witness_appearance_decisions",
        "meeting_event_id",
    ): (
        "urn:ddk:legislative:concept:event-id",
        "identifier",
        "Congress.gov identifier for a congressional meeting or hearing.",
    ),
    (
        "witness_appearance_decisions",
        "house_event_id",
    ): (
        "urn:ddk:legislative:concept:event-id",
        "identifier",
        "Congress.gov identifier for a congressional meeting or hearing.",
    ),
    (
        "organization_crosswalk",
        "agency_id",
    ): (
        "urn:ddk:regulatory:concept:federal-register-agency",
        "identifier",
        "Agency slug as represented by the Federal Register's agency registry.",
    ),
    (
        "federal_agencies",
        "agency_id",
    ): (
        "urn:ddk:regulatory:concept:federal-register-agency",
        "identifier",
        "Agency slug as represented by the Federal Register's agency registry.",
    ),
}


def _convert_property_for_public_odcs(
    prop: Mapping[str, Any],
    definitions_by_filename: Mapping[str, Mapping[str, Any]],
    *,
    table_name: str = "",
) -> dict[str, Any]:
    """Convert a SpicyEntities SQL-typed ODCS property into a self-contained DDK Arrow-profile property."""
    out = deepcopy(dict(prop))
    logical = out.get("logicalType")
    if logical == "string":
        out["physicalType"] = "utf8"
    elif logical == "integer":
        out["physicalType"] = "int64"
    elif logical == "number":
        out["physicalType"] = "float64"
    elif logical == "boolean":
        out["physicalType"] = "bool"
    elif logical == "date":
        out["physicalType"] = "date32"
    elif logical == "timestamp":
        out["physicalType"] = "timestamp<microsecond,UTC>"
    elif logical == "array":
        raw_items = out.get("items")
        if isinstance(raw_items, Mapping):
            converted_items = _convert_property_for_public_odcs(
                raw_items,
                definitions_by_filename,
                table_name="",
            )
            out["items"] = converted_items
            item_phys = converted_items.get("physicalType")
            if isinstance(item_phys, str) and item_phys.strip():
                out["physicalType"] = f"list<{item_phys.strip()}>"
            else:
                out["physicalType"] = "list"
        else:
            out["physicalType"] = "list"

    # Resolve local ../definitions/<file>.json references into inline DDK concept customProperties
    custom_props: list[dict[str, Any]] = [
        deepcopy(cp) for cp in (out.get("customProperties") or ()) if isinstance(cp, Mapping)
    ]
    existing_ddk_props = {
        cp.get("property") for cp in custom_props if cp.get("vendor") == "ddk" and isinstance(cp.get("property"), str)
    }
    raw_auth = out.get("authoritativeDefinitions") or ()
    for item in raw_auth:
        if not isinstance(item, Mapping):
            continue
        url_val = str(item.get("url") or "").strip()
        if item.get("type") == "definition" and url_val.startswith("../definitions/"):
            fname = url_val.removeprefix("../definitions/")
            def_doc = definitions_by_filename.get(fname)
            if def_doc is not None:
                if "conceptDescription" not in existing_ddk_props and isinstance(def_doc.get("description"), str):
                    custom_props.append(
                        {"vendor": "ddk", "property": "conceptDescription", "value": def_doc["description"].strip()}
                    )
                    existing_ddk_props.add("conceptDescription")
                for cp in def_doc.get("customProperties") or ():
                    if isinstance(cp, Mapping) and cp.get("vendor") == "ddk":
                        pname = cp.get("property")
                        if isinstance(pname, str) and pname not in existing_ddk_props:
                            custom_props.append(deepcopy(dict(cp)))
                            existing_ddk_props.add(pname)
    supplemental = _PUBLIC_SUPPLEMENTAL_CONCEPTS.get((table_name, str(out.get("name") or "")))
    if supplemental is not None and "concept" not in existing_ddk_props:
        c_iri, c_kind, c_desc = supplemental
        custom_props.append({"vendor": "ddk", "property": "concept", "value": c_iri})
        custom_props.append({"vendor": "ddk", "property": "conceptKind", "value": c_kind})
        custom_props.append({"vendor": "ddk", "property": "conceptDescription", "value": c_desc})
        existing_ddk_props.update({"concept", "conceptKind", "conceptDescription"})
    # Strip local relative authoritativeDefinitions (concept links are re-attached cleanly during staging)
    out.pop("authoritativeDefinitions", None)
    if custom_props:
        out["customProperties"] = custom_props
    else:
        out.pop("customProperties", None)
    return out


def load_public_odcs_contracts(
    *,
    release_id: str = "",
    datamap_dir: Path = REPO_ROOT / "datamap",
    version: str = DEFAULT_VERSION,
) -> dict[str, dict[str, Any]]:
    """Build clean ODCS ``v3.2.0`` contracts for the hosted public tables and 13 public L1 upstream registries."""
    source_path = datamap_dir / "source" / "registries.odcs.json"
    linked_path = datamap_dir / "linked" / "linked.odcs.json"
    answers_path = datamap_dir / "answers" / "answers.odcs.json"
    if not source_path.is_file() or not linked_path.is_file() or not answers_path.is_file():
        raise SidecarError(f"Missing SpicyEntities ODCS contracts under {datamap_dir}")

    source_doc = json.loads(source_path.read_text(encoding="utf-8"))
    linked_doc = json.loads(linked_path.read_text(encoding="utf-8"))
    answers_doc = json.loads(answers_path.read_text(encoding="utf-8"))
    raw_schemas: dict[str, Mapping[str, Any]] = {}
    for doc in (source_doc, linked_doc, answers_doc):
        for s_obj in doc.get("schema") or ():
            if isinstance(s_obj, Mapping) and isinstance(s_obj.get("name"), str):
                raw_schemas[s_obj["name"]] = s_obj

    definitions = _load_datamap_definitions(datamap_dir)
    contracts: dict[str, dict[str, Any]] = {}

    # Keep the immutable schemas of earlier public files. Never infer columns from
    # whatever happens to be in an input file, which would bypass parity checks.
    revision = pp.seed_revision(release_id)
    introduced = {
        ("person_crosswalk", "icpsr_id"): 52,
        ("projected_relationships", "date_precision"): 54,
        ("projected_relationships", "episode_evidence"): 54,
        ("entity_identifiers", "audience"): 68,
        ("projected_relationships", "observation_span_mismatch"): 68,
        ("person_crosswalk", "fec_candidate_ids"): 68,
        ("person_crosswalk", "has_multiple_fec_candidates"): 68,
        ("person_crosswalk", "icpsr_ids"): 68,
        ("organization_crosswalk", "regulations_gov_agency_codes"): 68,
    }
    ordered_names = [*(spec.name for spec in pp.publication_tables(release_id)), *PUBLIC_L1_SOURCE_META.keys()]
    for table_name in ordered_names:
        if table_name not in raw_schemas:
            raise SidecarError(f"Public table {table_name!r} missing from {datamap_dir} ODCS contracts")
        meta = ALL_PUBLIC_CATALOG_META[table_name]
        raw_schema = raw_schemas[table_name]
        converted_props = [
            _convert_property_for_public_odcs(prop, definitions, table_name=table_name)
            for prop in (raw_schema.get("properties") or ())
            if isinstance(prop, Mapping)
            and (revision is None or introduced.get((table_name, prop["name"]), 0) <= revision)
        ]
        tags = [
            "ddk-domain:spicyentities",
            "audience:publishable",
            f"layer:{meta.layer}",
        ]
        if not meta.hosted_parquet:
            tags.append("custody:upstream-reference")
        if table_name in LINKING_TABLES:
            tags.append(LINKING_TAG)
        schema_obj: dict[str, Any] = {
            "id": table_name,
            "name": table_name,
            "businessName": meta.title,
            "logicalType": "object",
            "physicalType": "table",
            "dataGranularityDescription": meta.row_meaning,
            "description": meta.purpose,
            "customProperties": [
                {
                    "vendor": "spicyentities",
                    "property": "technicalNotes",
                    "value": f"{meta.technical_notes} {STATUTORY_BOUNDARIES_DISCLOSURE}",
                }
            ],
            "tags": tags,
            "properties": converted_props,
        }
        contracts[table_name] = {
            "apiVersion": "v3.2.0",
            "kind": "DataContract",
            "id": f"urn:spicyentities:contract:{meta.alias}",
            "version": version,
            "name": meta.title,
            "status": "active",
            "domain": "spicyentities",
            "description": {
                "purpose": meta.purpose,
                "usage": meta.usage,
                "limitations": meta.limitations,
            },
            "tags": tags,
            "schema": [schema_obj],
        }
    return contracts


def _synthesize_concept_definitions(
    contracts: Mapping[str, Mapping[str, Any]],
    reserved_aliases: set[str],
) -> list[dict[str, Any]]:
    """Synthesize standalone DDK ``kind: definition`` artifacts from ODCS ``ddk.concept`` annotations."""
    by_iri: dict[str, dict[str, Any]] = {}
    for contract in contracts.values():
        schema_obj = (contract.get("schema") or [{}])[0]
        for prop in schema_obj.get("properties") or ():
            if not isinstance(prop, Mapping):
                continue
            cp_concept: str | None = None
            cp_kind: str | None = None
            cp_desc: str | None = None
            cp_exact: list[str] = []
            cp_close: list[str] = []
            for cp in prop.get("customProperties") or ():
                if not isinstance(cp, Mapping) or cp.get("vendor") != "ddk":
                    continue
                pname = cp.get("property")
                val = cp.get("value")
                if pname == "concept" and isinstance(val, str) and val.strip():
                    cp_concept = val.strip()
                elif pname == "conceptKind" and val in {"identifier", "attribute"}:
                    cp_kind = val
                elif pname == "conceptDescription" and isinstance(val, str) and val.strip():
                    cp_desc = val.strip()
                elif pname in {"exactMatch", "closeMatch"}:
                    vals = [val] if isinstance(val, str) else list(val) if isinstance(val, Sequence) else []
                    cleaned = [v.strip() for v in vals if isinstance(v, str) and v.strip()]
                    if pname == "exactMatch":
                        cp_exact.extend(cleaned)
                    else:
                        cp_close.extend(cleaned)
            if cp_concept is not None:
                bucket = by_iri.setdefault(
                    cp_concept,
                    {"kinds": [], "descriptions": [], "exact": set(), "close": set()},
                )
                if cp_kind is not None:
                    bucket["kinds"].append(cp_kind)
                if cp_desc is not None:
                    bucket["descriptions"].append(cp_desc)
                bucket["exact"].update(cp_exact)
                bucket["close"].update(cp_close)

    used_aliases = set(reserved_aliases) | {"product"}
    synthesized: list[dict[str, Any]] = []
    for concept_iri in sorted(by_iri):
        info = by_iri[concept_iri]
        tail = re.sub(r"[^a-z0-9-]+", "-", concept_iri.rsplit(":", 1)[-1].lower()).strip("-") or "concept"
        alias = f"concept-{tail}"
        suffix = 2
        while alias in used_aliases:
            alias = f"concept-{tail}-{suffix}"
            suffix += 1
        used_aliases.add(alias)
        concept_kind = info["kinds"][0] if info["kinds"] else "attribute"
        custom_props: list[dict[str, Any]] = [
            {"vendor": "ddk", "property": "concept", "value": concept_iri},
            {"vendor": "ddk", "property": "conceptKind", "value": concept_kind},
        ]
        extra_ids: set[str] = {concept_iri}
        if info["exact"]:
            sorted_exact = sorted(info["exact"])
            custom_props.append({"vendor": "ddk", "property": "exactMatch", "value": sorted_exact})
            extra_ids.update(sorted_exact)
        if info["close"]:
            sorted_close = sorted(info["close"])
            custom_props.append({"vendor": "ddk", "property": "closeMatch", "value": sorted_close})
            extra_ids.update(sorted_close)
        def_doc: dict[str, Any] = {
            **({"description": info["descriptions"][0]} if info["descriptions"] else {}),
            "customProperties": custom_props,
        }
        synthesized.append(
            {
                "alias": alias,
                "concept": concept_iri,
                "conceptKind": concept_kind,
                "document": def_doc,
                "extra_ids": sorted(extra_ids),
            }
        )
    return synthesized


def _attach_concept_links(contract_doc: dict[str, Any], concept_alias_by_iri: Mapping[str, str]) -> None:
    """Attach relative ``../definitions/<alias>.json`` definition links to properties carrying ``ddk.concept``."""
    for schema_obj in contract_doc.get("schema") or ():
        if not isinstance(schema_obj, dict):
            continue
        for prop in schema_obj.get("properties") or ():
            if not isinstance(prop, dict):
                continue
            concept_iri = next(
                (
                    cp.get("value").strip()
                    for cp in (prop.get("customProperties") or ())
                    if isinstance(cp, Mapping)
                    and cp.get("vendor") == "ddk"
                    and cp.get("property") == "concept"
                    and isinstance(cp.get("value"), str)
                    and cp.get("value").strip()
                ),
                None,
            )
            if concept_iri and concept_iri in concept_alias_by_iri:
                alias = concept_alias_by_iri[concept_iri]
                prop["authoritativeDefinitions"] = [
                    {"type": "definition", "url": f"../definitions/{alias}.json"}
                ]


def _build_public_discovery_extension(
    *,
    publication: ValidatedPublication,
    contracts: Mapping[str, Mapping[str, Any]],
    contract_sha256_by_table: Mapping[str, str],
    observed_at: str,
    version: str,
) -> dict[str, Any]:
    """Build ``urn:ddk:publisher:discovery`` (schemaVersion 1) strictly filtered to the public tables."""
    pub_manifest_url = f"{publication.base_url.rstrip('/')}/publication.v1.json"
    evidence = [
        {
            "label": f"SpicyEntities public publication manifest ({publication.release_id})",
            "url": pub_manifest_url,
            "sourceVersion": publication.release_id,
        }
    ]
    coverage = {
        "population": (
            "Publishable U.S. civic people (legislators, federal judges, owner-ratified congressional "
            "witnesses) and organizations (federal agencies, congressional committees, courts, SAM.gov "
            "registrants, SEC filers, FEC political committees, lobbying firms, schools, and banks)."
        ),
        "inclusion": (
            f"Strictly audience='publishable' records from certified release {publication.release_id} "
            f"(lock SHA-256 {publication.lock_sha256[:16]}), audited fail-closed before publication."
        ),
        "exclusions": STATUTORY_BOUNDARIES_DISCLOSURE,
    }

    def _dataset_target(table_name: str) -> dict[str, Any]:
        meta = ALL_PUBLIC_CATALOG_META[table_name]
        contract = contracts[table_name]
        return {
            "kind": "dataset",
            "datasetId": meta.catalog_id,
            "definition": {
                "contractId": str(contract["id"]),
                "version": str(contract.get("version") or version),
                "object": table_name,
                "sourceSha256": contract_sha256_by_table[table_name],
            },
        }

    upstream_coverage = {
        "population": (
            "Public U.S. federal bulk registry feeds ingested as upstream L1 inputs into the "
            "SpicyEntities entity spine."
        ),
        "inclusion": (
            f"Metadata and ODCS schema declarations for the 13 non-sensitive public federal "
            f"registries feeding certified release {publication.release_id}; rows remain hosted "
            f"by each upstream federal publisher rather than re-hosted as Parquet."
        ),
        "exclusions": STATUTORY_BOUNDARIES_DISCLOSURE,
    }

    def _dataset_terms(table_name: str, meta: PublicTableMeta) -> list[dict[str, str]]:
        if meta.hosted_parquet:
            return [
                {
                    "label": (
                        "Derived civic entity crosswalk combining U.S. federal public-domain works "
                        "(17 U.S.C. § 105) and CC0 1.0 registries (ROR, Wikidata, congress-legislators); "
                        "subject to statutory restrictions in cautions (52 U.S.C. § 30111(a)(4), 5 U.S.C. § 13107)"
                    ),
                    "scope": "derivedView",
                    "url": "https://creativecommons.org/publicdomain/zero/1.0/",
                }
            ]
        if table_name == "bioguide_members_ref":
            return [
                {
                    "label": (
                        "U.S. federal government work (17 U.S.C. § 105) combined with CC0 1.0 "
                        "community enrichment (unitedstates/congress-legislators)"
                    ),
                    "scope": "data",
                    "url": "https://creativecommons.org/publicdomain/zero/1.0/",
                }
            ]
        if table_name in {"fec_candidates_ref", "fec_committees_ref"}:
            return [
                {
                    "label": (
                        "U.S. federal government work (17 U.S.C. § 105); subject to statutory "
                        "restrictions under 52 U.S.C. § 30111(a)(4) (see cautions)"
                    ),
                    "scope": "data",
                    "url": "https://www.law.cornell.edu/uscode/text/52/30111",
                }
            ]
        return [
            {
                "label": (
                    "U.S. federal government work (public domain under 17 U.S.C. § 105); "
                    "check statutory restrictions and scope notes in cautions"
                ),
                "scope": "data",
                "url": "https://www.law.cornell.edu/uscode/text/17/105",
            }
        ]

    records: list[dict[str, Any]] = []
    for tname in [*(spec.name for spec in pp.publication_tables(publication.release_id)), *PUBLIC_L1_SOURCE_META.keys()]:
        meta = ALL_PUBLIC_CATALOG_META[tname]
        record: dict[str, Any] = {
            "target": _dataset_target(tname),
            "coverage": coverage if meta.hosted_parquet else upstream_coverage,
            "dates": [{"kind": "dataUpdated", "value": observed_at}],
            "publishers": [
                {
                    "name": meta.publisher_name,
                }
            ],
            "terms": _dataset_terms(tname, meta),
            "cautions": [
                {
                    "summary": meta.caution_summary,
                    "evidence": evidence,
                }
            ],
            "unknowns": [
                {
                    "fact": "External registry completeness",
                    "reason": (
                        "Records reflect the pinned public release snapshot rather than a live "
                        "upstream query; unacquired external registries and internal_evidence_only "
                        "records are absent."
                        if meta.hosted_parquet
                        else (
                            "Upstream bulk registry rows are not re-hosted in SpicyEntities; "
                            "inspect the linked L3/L4 tables for live queryable publishable records."
                        )
                    ),
                }
            ],
        }
        if meta.hosted_parquet:
            record["citation"] = {
                "text": (
                    f"SpicyEntities civic entity catalog ({meta.title}), release "
                    f"{publication.release_id} (lock SHA-256 {publication.lock_sha256[:16]})."
                ),
                "originalIdentifier": meta.catalog_id,
            }
        records.append(record)

    reviewed_on = observed_at[:10]
    guides = [
        {
            "id": "urn:spicyentities:guide:public-crosswalks",
            "title": "Resolve civic people and organizations across federal registries",
            "question": "How do I map an external identifier (Bioguide, UEI, SEC CIK, FEC committee, or agency code) to a canonical SpicyEntities entity?",
            "summary": (
                "Start with person-crosswalk or organization-crosswalk for direct current identifier "
                "columns, or query entity-identifiers by (source_system, source_identifier) for full "
                "multi-valued and historical coverage. Check entity-resolution and entity-redirects "
                "to confirm whether an issued ID is current, redirected, or split."
            ),
            "author": {"name": "SpicyEntities"},
            "reviewedOn": reviewed_on,
            "reviewTrigger": "Review when public schemas, crosswalk columns, or privacy boundaries change.",
            "coverage": coverage,
            "links": [
                {"label": "People spine", "purpose": PUBLIC_TABLE_META["people"].purpose, "target": _dataset_target("people")},
                {"label": "Organizations spine", "purpose": PUBLIC_TABLE_META["organizations"].purpose, "target": _dataset_target("organizations")},
                {"label": "Person crosswalk", "purpose": PUBLIC_TABLE_META["person_crosswalk"].purpose, "target": _dataset_target("person_crosswalk")},
                {"label": "Organization crosswalk", "purpose": PUBLIC_TABLE_META["organization_crosswalk"].purpose, "target": _dataset_target("organization_crosswalk")},
                {"label": "Entity identifiers index", "purpose": PUBLIC_TABLE_META["entity_identifiers"].purpose, "target": _dataset_target("entity_identifiers")},
                {"label": "Entity resolution map", "purpose": PUBLIC_TABLE_META["entity_resolution"].purpose, "target": _dataset_target("entity_resolution")},
                {"label": "Entity redirects", "purpose": PUBLIC_TABLE_META["entity_redirects"].purpose, "target": _dataset_target("entity_redirects")},
            ],
            "evidence": evidence,
        },
        {
            "id": "urn:spicyentities:guide:public-relationships-and-evidence",
            "title": "Trace standing relationships, match judgements, and statutory boundaries",
            "question": "What standing civic or corporate relationships are published, what evidence backs cross-registry matches, and what is excluded by statute?",
            "summary": (
                "Use projected-relationships for publishable standing roles, committee memberships, "
                "campaign committees, lobbying representation, and SAM corporate parents. Inspect "
                "entity-judgements for RefSpec E1–E5 match provenance, entity-lifecycle-events and "
                "entity-labels for historical renames and splits, and witness-appearance-decisions "
                "for owner-ratified hearing witness links. Contribution and financial-disclosure edges "
                "are excluded by statute."
            ),
            "author": {"name": "SpicyEntities"},
            "reviewedOn": reviewed_on,
            "reviewTrigger": "Review when relationship audience rules or statutory exclusions change.",
            "coverage": coverage,
            "links": [
                {"label": "Projected standing relationships", "purpose": PUBLIC_TABLE_META["projected_relationships"].purpose, "target": _dataset_target("projected_relationships")},
                {"label": "Positive match judgements", "purpose": PUBLIC_TABLE_META["entity_judgements"].purpose, "target": _dataset_target("entity_judgements")},
                {"label": "Lifecycle events", "purpose": PUBLIC_TABLE_META["entity_lifecycle_events"].purpose, "target": _dataset_target("entity_lifecycle_events")},
                {"label": "Entity names and labels", "purpose": PUBLIC_TABLE_META["entity_labels"].purpose, "target": _dataset_target("entity_labels")},
                {"label": "Ratified witness decisions", "purpose": PUBLIC_TABLE_META["witness_appearance_decisions"].purpose, "target": _dataset_target("witness_appearance_decisions")},
            ],
            "evidence": evidence,
        },
    ]

    return {
        "schemaVersion": 1,
        "records": records,
        "guides": guides,
    }


def _build_odps_product(
    *,
    publication: ValidatedPublication,
    contracts: Mapping[str, Mapping[str, Any]],
    sidecar_prefix: str,
    observed_at: str,
    version: str,
) -> dict[str, Any]:
    output_ports = [
        {
            "name": PUBLIC_TABLE_META[spec.name].alias,
            "version": str(contracts[spec.name].get("version") or version),
            "contractId": str(contracts[spec.name]["id"]),
        }
        for spec in pp.publication_tables(publication.release_id)
    ]
    return {
        "apiVersion": "v1.1.0",
        "kind": "DataProduct",
        "id": DEFAULT_PRODUCT_ID,
        "name": "SpicyEntities",
        "version": version,
        "status": "active",
        "domain": "spicyentities",
        "description": {
            "purpose": (
                "Zero-copy public DDK catalog and Iceberg v2 metadata sidecar over publishable-only "
                "SpicyEntities civic people, organizations, cross-registry identifiers, positive "
                "match judgements, and standing relationships."
            ),
            "usage": (
                f"Discover the public tables, ODCS v3.2.0 contracts, lookup keys, starter read "
                f"presets, and immutable ZSTD Parquet URLs from "
                f"{publication.public_base_url}/{sidecar_prefix}/current.json."
            ),
            "limitations": STATUTORY_BOUNDARIES_DISCLOSURE,
        },
        "outputPorts": output_ports,
        "customProperties": [
            {"property": "zeroCopySidecar", "value": True},
            {"property": "sidecarPrefix", "value": sidecar_prefix},
            {"property": "sourceReleaseId", "value": publication.release_id},
            {"property": "sourceLockSha256", "value": publication.lock_sha256},
            {"property": "publicationManifestUrl", "value": f"{publication.base_url}/publication.v1.json"},
            {"property": "observedAt", "value": observed_at},
            {"property": "audienceScope", "value": "publishable"},
        ],
    }


def _build_upstream_odps_product(
    *,
    publication: ValidatedPublication,
    contracts: Mapping[str, Mapping[str, Any]],
    observed_at: str,
    version: str,
) -> dict[str, Any]:
    output_ports = [
        {
            "name": meta.alias,
            "version": str(contracts[tname].get("version") or version),
            "contractId": str(contracts[tname]["id"]),
        }
        for tname, meta in PUBLIC_L1_SOURCE_META.items()
    ]
    return {
        "apiVersion": "v1.1.0",
        "kind": "DataProduct",
        "id": UPSTREAM_PRODUCT_ID,
        "name": "Upstream Federal Registries",
        "version": version,
        "status": "active",
        "type": "source-aligned",
        "domain": "spicyentities",
        "description": {
            "purpose": (
                "Schema and provenance declarations for the 13 non-sensitive public U.S. federal "
                "bulk registries ingested into SpicyEntities L3 entity resolution."
            ),
            "usage": (
                "Trace upstream authority registries into SpicyEntities people, organizations, "
                "entity-identifiers, and entity-judgements. Rows remain hosted by each federal "
                "publisher rather than re-hosted as Parquet."
            ),
            "limitations": f"{_UPSTREAM_L1_NOT_REHOSTED}{STATUTORY_BOUNDARIES_DISCLOSURE}",
        },
        "outputPorts": output_ports,
        "customProperties": [
            {"property": "metadataOnlyProvenance", "value": True},
            {"property": "sourceReleaseId", "value": publication.release_id},
            {"property": "observedAt", "value": observed_at},
            {"property": "audienceScope", "value": "publishable"},
        ],
    }


# ---------------------------------------------------------------------------
# Sidecar bundle assembly, fail-closed auditing, dry-run, publish, and verify
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class IcebergAvroArtifact:
    """One immutable Iceberg v2 Avro artifact (manifest or manifest-list) belonging to a table snapshot."""

    table_name: str
    kind: str  # "manifest" or "manifest_list"
    rel_key: str
    remote_key: str
    url: str
    data: bytes
    sha256: str


@dataclass(frozen=True)
class SidecarBundle:
    """Assembled, audited zero-copy DDK sidecar bundle ready for dry-run, verification, or R2 publish."""

    bundle: dp.ExternalGenerationBundle
    publication: ValidatedPublication
    iceberg_avro_artifacts: tuple[IcebergAvroArtifact, ...]
    footer_stats_by_table: Mapping[str, ParquetFooterStats]
    sidecar_prefix: str
    observed_at: str


def make_sidecar_destination(
    *,
    bucket: str = DEFAULT_BUCKET,
    sidecar_prefix: str = SIDECAR_PREFIX,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    allow_insecure_http: bool = False,
) -> dp.RemoteDestination:
    """Build the DDK ``RemoteDestination`` strictly scoped to ``ddk-catalogs/spicyentities/``."""
    clean_prefix = validate_sidecar_prefix(sidecar_prefix)
    clean_base = validate_public_base_url(public_base_url, allow_insecure_http=allow_insecure_http)
    clean_bucket = bucket.strip()
    if not clean_bucket:
        raise ValueError(f"Invalid bucket: {bucket!r}")
    return dp.RemoteDestination(
        owned_prefix=f"s3://{clean_bucket}",
        release_prefix=f"{clean_prefix}/releases",
        pointer_key=f"{clean_prefix}/current.json",
        properties={"public_base_url": clean_base, "bucket": clean_bucket},
    )


def _canonical_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def audit_sidecar_bundle(sidecar: SidecarBundle) -> dict[str, Any]:
    """Fail-closed privacy, allowlist, zero-copy URL, and prefix isolation audit of a built sidecar bundle."""
    violations: list[str] = []
    clean_origin = sidecar.publication.public_base_url
    required_parquet_prefix = f"{clean_origin}/spicyentities/releases/"
    required_sidecar_prefix = f"{sidecar.sidecar_prefix}/"

    # 1. Publication manifest privacy audit
    if sidecar.publication.privacy_audit.get("passed") is not True:
        violations.append("publication.v1.json privacyAudit.passed is not True")

    # 2. Inspect compiled catalog.ddk.json
    cat_doc = json.loads((sidecar.bundle.catalog_dir / "catalog.ddk.json").read_bytes())
    if cat_doc.get("audience") != "public":
        violations.append(f"catalog.ddk.json audience is {cat_doc.get('audience')!r}, expected 'public'")

    hosted = {spec.name for spec in pp.publication_tables(sidecar.publication.release_id)}
    catalog_tables = hosted | ALLOWED_PUBLIC_L1_TABLE_NAMES
    allowed_catalog_aliases = {ALL_PUBLIC_CATALOG_META[t].alias for t in catalog_tables}
    hosted_aliases = {PUBLIC_TABLE_META[t].alias for t in hosted}
    cat_aliases: set[str] = set()
    for ds in cat_doc.get("datasets") or ():
        alias = str(ds.get("alias") or "")
        obj_name = str((ds.get("definition") or {}).get("object") or "")
        cat_aliases.add(alias)
        if _is_forbidden_table_name(alias) or _is_forbidden_table_name(obj_name):
            violations.append(f"Forbidden internal dataset in catalog.ddk.json: alias={alias!r}, object={obj_name!r}")
        if alias not in allowed_catalog_aliases or obj_name not in catalog_tables:
            violations.append(f"Non-allowlisted dataset in catalog.ddk.json: alias={alias!r}, object={obj_name!r}")
    if cat_aliases != allowed_catalog_aliases:
        violations.append(
            f"catalog.ddk.json dataset aliases {sorted(cat_aliases)} != expected public catalog aliases {sorted(allowed_catalog_aliases)}"
        )

    version_datasets = {str(v.get("dataset") or "") for v in (cat_doc.get("versions") or ())}
    if version_datasets != hosted_aliases:
        violations.append(
            f"catalog.ddk.json versions datasets {sorted(version_datasets)} != strictly hosted public aliases {sorted(hosted_aliases)}"
        )

    for rep in cat_doc.get("representations") or ():
        loc = str(rep.get("location") or "")
        if not loc.startswith(required_parquet_prefix):
            violations.append(
                f"Representation {rep.get('id')!r} location {loc!r} must start with {required_parquet_prefix!r}"
            )

    # Verify urn:ddk:publisher:discovery targets ONLY the 25 allowlisted public datasets (12 hosted + 13 L1 upstream)
    asm_ext = (cat_doc.get("extensions") or {}).get("urn:ddk:catalog:assembly") or {}
    allowed_ds_ids = {ALL_PUBLIC_CATALOG_META[t].catalog_id for t in catalog_tables}
    found_discovery = False
    for pe in asm_ext.get("projectExtensions") or ():
        exts = pe.get("extensions") if isinstance(pe, Mapping) else None
        if isinstance(exts, Mapping) and DISCOVERY_EXT in exts:
            found_discovery = True
            disc = exts[DISCOVERY_EXT]
            rec_ids: set[str] = set()
            for rec in disc.get("records") or ():
                tgt = rec.get("target") or {}
                ds_id = str(tgt.get("datasetId") or "")
                obj_name = str((tgt.get("definition") or {}).get("object") or "")
                rec_ids.add(ds_id)
                if ds_id not in allowed_ds_ids or _is_forbidden_table_name(obj_name):
                    violations.append(f"Forbidden dataset in urn:ddk:publisher:discovery record: {ds_id!r} ({obj_name!r})")
            if rec_ids != allowed_ds_ids:
                violations.append("urn:ddk:publisher:discovery records do not match exact public catalog datasets")
            for guide in disc.get("guides") or ():
                for lnk in guide.get("links") or ():
                    tgt = lnk.get("target") or {}
                    if tgt.get("kind") == "dataset" and tgt.get("datasetId") not in allowed_ds_ids:
                        violations.append(f"Forbidden dataset link in discovery guide: {tgt.get('datasetId')!r}")
    if not found_discovery:
        violations.append("catalog.ddk.json is missing urn:ddk:publisher:discovery project extension")

    # Verify urn:ddk:search:source-map strictly maps allowlisted public tables with Wave 2C / Juice encoding
    search_map = (cat_doc.get("extensions") or {}).get(SEARCH_SOURCE_MAP_EXT)
    dataset_defs = asm_ext.get("datasetDefinitions") or {}
    if not isinstance(search_map, Mapping) or set(search_map) != set(pp.SEARCH_ENTITIES_SOURCES):
        violations.append(
            f"catalog.ddk.json {SEARCH_SOURCE_MAP_EXT} must map exact public search sources "
            f"{sorted(pp.SEARCH_ENTITIES_SOURCES)}"
        )
    else:
        for sid, target in search_map.items():
            if not isinstance(target, Mapping):
                violations.append(f"{SEARCH_SOURCE_MAP_EXT}.{sid} must be an object")
                continue
            ds_alias = str(target.get("dataset") or "")
            if ds_alias not in hosted_aliases or _is_forbidden_table_name(ds_alias):
                violations.append(f"{SEARCH_SOURCE_MAP_EXT}.{sid} references non-hosted dataset {ds_alias!r}")
            ds_schema = dataset_defs.get(ds_alias) if isinstance(dataset_defs, Mapping) else None
            ds_cols = {
                str(p.get("name") or "")
                for p in ((ds_schema or {}).get("properties") or ())
                if isinstance(p, Mapping) and p.get("name")
            }
            snips = target.get("snippetSourceFields")
            if not isinstance(snips, Mapping) or not snips.get("title") or not snips.get("summary") or not snips.get("body"):
                violations.append(
                    f"{SEARCH_SOURCE_MAP_EXT}.{sid} must declare snippetSourceFields for title, summary, and body"
                )
            elif ds_cols:
                for field_name, cols in snips.items():
                    if not isinstance(cols, list) or not cols or any(c not in ds_cols for c in cols):
                        violations.append(
                            f"{SEARCH_SOURCE_MAP_EXT}.{sid}.snippetSourceFields.{field_name} references undisclosed column(s)"
                        )
            derived = target.get("derivedFieldSources")
            if not isinstance(derived, Mapping) or not derived:
                violations.append(f"{SEARCH_SOURCE_MAP_EXT}.{sid} must declare derivedFieldSources")
            elif ds_cols:
                for field_name, cols in derived.items():
                    if not isinstance(cols, list) or not cols or any(c not in ds_cols for c in cols):
                        violations.append(
                            f"{SEARCH_SOURCE_MAP_EXT}.{sid}.derivedFieldSources.{field_name} references undisclosed column(s)"
                        )
        for sid, expected_enc in pp.SEARCH_ENTITIES_KEY_ENCODING.items():
            if search_map.get(sid, {}).get("keyEncoding") != expected_enc:
                violations.append(
                    f"{SEARCH_SOURCE_MAP_EXT}.{sid} must declare keyEncoding={expected_enc!r}"
                )

    # Verify public recipes reference strictly hosted public datasets and disclosed relationships
    cat_recipes = cat_doc.get("recipes") or ()
    seen_recipe_ids = {str(r.get("id") or "") for r in cat_recipes if isinstance(r, Mapping)}
    if seen_recipe_ids != set(PUBLIC_RECIPE_IDS):
        violations.append(
            f"catalog.ddk.json recipes {sorted(seen_recipe_ids)} != expected {sorted(PUBLIC_RECIPE_IDS)}"
        )
    cat_rel_ids = {str(r.get("id") or "") for r in (cat_doc.get("relationships") or ()) if isinstance(r, Mapping)}
    for recipe in cat_recipes:
        if not isinstance(recipe, Mapping):
            continue
        rid = str(recipe.get("id") or "")
        for inp_name, inp_ref in (recipe.get("inputs") or {}).items():
            if not isinstance(inp_ref, str) or inp_ref not in hosted_aliases or _is_forbidden_table_name(inp_ref):
                violations.append(f"Recipe {rid!r} input {inp_name!r} references non-hosted dataset {inp_ref!r}")
        for rel_id in recipe.get("relationships") or ():
            if rel_id not in cat_rel_ids:
                violations.append(f"Recipe {rid!r} references undisclosed relationship {rel_id!r}")
        res_ds = recipe.get("resultDataset")
        if res_ds is not None and (res_ds not in hosted_aliases or _is_forbidden_table_name(str(res_ds))):
            violations.append(f"Recipe {rid!r} resultDataset references non-hosted dataset {res_ds!r}")

    # 3. Inspect pointer (current.json) and release.manifest.json
    pointer_doc = json.loads(sidecar.bundle.plan.pointer_bytes)
    manifest_doc = json.loads(sidecar.bundle.plan.manifest_bytes)
    if pointer_doc.get("schema_version") != "ddk-remote-pointer-v1":
        violations.append(f"Pointer schema_version is {pointer_doc.get('schema_version')!r}, expected 'ddk-remote-pointer-v1'")

    logical_names = {t.get("table_name") for t in (manifest_doc.get("logical_tables") or ())}
    if logical_names != set(hosted):
        violations.append(f"release.manifest.json logical_tables {sorted(logical_names)} != public tables")
    for lt in manifest_doc.get("logical_tables") or ():
        tname = str(lt.get("table_name") or "")
        if _is_forbidden_table_name(tname):
            violations.append(f"Forbidden table in release.manifest.json logical_tables: {tname!r}")
        for member in lt.get("members") or ():
            murl = str(member.get("url") or "")
            if not murl.startswith(required_parquet_prefix):
                violations.append(f"Logical table {tname!r} member URL {murl!r} outside {required_parquet_prefix!r}")

    for label, snaps in (
        ("current.json", pointer_doc.get("iceberg_snapshots") or ()),
        ("release.manifest.json", manifest_doc.get("iceberg_snapshots") or ()),
    ):
        snap_names = {s.get("table_name") for s in snaps}
        if snap_names != set(hosted):
            violations.append(f"{label} iceberg_snapshots {sorted(snap_names)} != public tables")
        for snap in snaps:
            tname = str(snap.get("table_name") or "")
            if _is_forbidden_table_name(tname):
                violations.append(f"Forbidden table in {label} iceberg_snapshots: {tname!r}")
            rkey = str(snap.get("remote_key") or "")
            if not rkey.startswith(required_sidecar_prefix):
                violations.append(f"Iceberg snapshot remote_key {rkey!r} outside {required_sidecar_prefix!r}")

    # 4. Inspect EVERY Iceberg v2 metadata.json name mapping and Avro manifest/manifest-list artifact
    iceberg_meta_by_table: dict[str, dict[str, Any]] = {}
    for snap in sidecar.bundle.iceberg_snapshots:
        if snap.metadata_bytes is not None:
            iceberg_meta_by_table[snap.table_name] = json.loads(snap.metadata_bytes)

    manifest_art_by_table: dict[str, IcebergAvroArtifact] = {
        art.table_name: art for art in sidecar.iceberg_avro_artifacts if art.kind == "manifest"
    }
    avro_tables_seen: dict[str, set[str]] = {}
    for art in sidecar.iceberg_avro_artifacts:
        if not art.remote_key.startswith(required_sidecar_prefix):
            violations.append(f"Avro artifact remote_key {art.remote_key!r} outside {required_sidecar_prefix!r}")
        if art.remote_key.lower().endswith(".parquet"):
            violations.append(f"Zero-copy violation: Avro artifact ends with .parquet: {art.remote_key!r}")
        if _is_forbidden_table_name(art.table_name) or art.table_name not in hosted:
            violations.append(f"Forbidden table in Avro artifact: {art.table_name!r}")
        avro_tables_seen.setdefault(art.table_name, set()).add(art.kind)
        ocf_info = inspect_avro_ocf_header(art.data)
        if art.kind == "manifest_list":
            violations.extend(
                _validate_iceberg_manifest_list_avro_schema(ocf_info["schema"], table_name=art.table_name)
            )
            ml_entries = decode_iceberg_manifest_list(art.data)
            if len(ml_entries) != 1:
                violations.append(
                    f"Iceberg manifest_list for {art.table_name!r} has {len(ml_entries)} manifest entries, expected 1"
                )
            else:
                if ml_entries[0]["partition_spec_id"] != 0 or ml_entries[0]["partitions"] != []:
                    violations.append(
                        f"Iceberg manifest_list for {art.table_name!r} must declare partition_spec_id=0 and partitions=[]"
                    )
                expected_man = manifest_art_by_table.get(art.table_name)
                if expected_man is not None:
                    if ml_entries[0]["manifest_path"] != expected_man.url:
                        violations.append(
                            f"Iceberg manifest_list for {art.table_name!r} manifest_path "
                            f"{ml_entries[0]['manifest_path']!r} != {expected_man.url!r}"
                        )
                    if ml_entries[0]["manifest_length"] != len(expected_man.data):
                        violations.append(
                            f"Iceberg manifest_list for {art.table_name!r} manifest_length "
                            f"{ml_entries[0]['manifest_length']} != {len(expected_man.data)}"
                        )
        elif art.kind == "manifest":
            violations.extend(
                _validate_iceberg_manifest_avro_schema(ocf_info["schema"], table_name=art.table_name)
            )
            meta_doc = iceberg_meta_by_table.get(art.table_name)
            meta_schemas = meta_doc.get("schemas") if isinstance(meta_doc, Mapping) else None
            expected_iceberg_schema: Mapping[str, Any] | None = None
            valid_leaf_ids: set[int] = set()
            if not isinstance(meta_schemas, Sequence) or not meta_schemas or not isinstance(meta_schemas[0], Mapping):
                violations.append(
                    f"Iceberg table metadata.json schema missing for {art.table_name!r}; cannot verify Avro manifest"
                )
            else:
                expected_iceberg_schema = meta_schemas[0]
                valid_leaf_ids = set(_iceberg_schema_leaf_field_ids(expected_iceberg_schema))
                if not valid_leaf_ids:
                    violations.append(
                        f"Iceberg table metadata.json schema for {art.table_name!r} has no primitive leaf field IDs"
                    )
                assert meta_doc is not None
                violations.extend(
                    _validate_iceberg_name_mapping(meta_doc, expected_iceberg_schema, table_name=art.table_name)
                )
            manifest_schema_raw = ocf_info["metadata"].get("schema")
            if not isinstance(manifest_schema_raw, str) or not manifest_schema_raw.strip():
                violations.append(
                    f"Iceberg Avro manifest for {art.table_name!r} is missing required OCF 'schema' metadata"
                )
            else:
                try:
                    manifest_iceberg_schema = json.loads(manifest_schema_raw)
                except ValueError as exc:
                    violations.append(
                        f"Iceberg Avro manifest for {art.table_name!r} has invalid OCF 'schema' JSON: {exc}"
                    )
                else:
                    if expected_iceberg_schema is not None and manifest_iceberg_schema != expected_iceberg_schema:
                        violations.append(
                            f"Iceberg Avro manifest schema for {art.table_name!r} disagrees with table metadata.json schema"
                        )
            entries = decode_iceberg_manifest_data_files(art.data)
            if len(entries) != 1:
                violations.append(f"Iceberg manifest for {art.table_name!r} has {len(entries)} data files, expected 1")
            for df in entries:
                fp = str(df.get("file_path") or "")
                if not fp.startswith(required_parquet_prefix):
                    violations.append(
                        f"Iceberg data_file URL {fp!r} for {art.table_name!r} outside {required_parquet_prefix!r}"
                    )
                if df.get("file_format") != "PARQUET":
                    violations.append(f"Iceberg data_file format for {art.table_name!r} is {df.get('file_format')!r}")
                for metric_name in ("column_sizes", "value_counts", "null_value_counts"):
                    metric_map = df.get(metric_name)
                    if isinstance(metric_map, Mapping):
                        bad_fids = sorted(set(metric_map) - valid_leaf_ids)
                        if bad_fids:
                            violations.append(
                                f"Iceberg Avro manifest {metric_name} for {art.table_name!r} contains "
                                f"non-leaf/unknown field ID(s): {bad_fids}"
                            )
    for tname in hosted:
        if avro_tables_seen.get(tname) != {"manifest", "manifest_list"}:
            violations.append(f"Table {tname!r} missing Iceberg Avro manifest or manifest_list")

    # 5. Verify EVERY planned R2 upload key is strictly inside ddk-catalogs/spicyentities/ and zero .parquet
    for art in sidecar.bundle.plan.publish_command.get("catalog_artifacts") or ():
        rkey = str(art.get("remote_key") or "")
        if not rkey.startswith(f"{sidecar.sidecar_prefix}/releases/"):
            violations.append(f"Planned catalog artifact {rkey!r} outside {sidecar.sidecar_prefix}/releases/")
        if rkey.lower().endswith(".parquet"):
            violations.append(f"Zero-copy violation: planned catalog artifact is .parquet: {rkey!r}")
    ptr_key = str((sidecar.bundle.plan.publish_command.get("destination") or {}).get("pointer_key") or "")
    if ptr_key != f"{sidecar.sidecar_prefix}/current.json":
        violations.append(f"Pointer key {ptr_key!r} != expected {sidecar.sidecar_prefix + '/current.json'!r}")

    if violations:
        raise SidecarError("Sidecar fail-closed privacy/safety audit failed:\n- " + "\n- ".join(violations))

    return {
        "passed": True,
        "audience": "public",
        "tables": len(hosted),
        "icebergSnapshots": len(sidecar.bundle.iceberg_snapshots),
        "icebergAvroArtifacts": len(sidecar.iceberg_avro_artifacts),
        "sidecarPrefix": sidecar.sidecar_prefix,
        "sourceReleaseId": sidecar.publication.release_id,
    }


def load_publication_manifest(
    *,
    publication_manifest: Path | None = None,
    public_dir: Path | None = None,
    publication_url: str = DEFAULT_PUBLICATION_URL,
    fetcher: AnonymousPublicFetcher | None = None,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    user_agent: str = SIDECAR_USER_AGENT,
    allow_insecure_http: bool = False,
    verify_local_export: bool = True,
) -> ValidatedPublication:
    """Load and fail-closed validate ``publication.v1.json`` from local path, export dir, or HTTPS URL."""
    eff_public_dir = public_dir
    if publication_manifest is not None:
        mpath = Path(publication_manifest).resolve(strict=True)
        raw = json.loads(mpath.read_text(encoding="utf-8"))
        if eff_public_dir is None and (mpath.parent / str(raw.get("prefix") or "")).is_dir():
            eff_public_dir = mpath.parent
    elif public_dir is not None:
        pdir = Path(public_dir).resolve(strict=True)
        if verify_local_export:
            verified = pp.verify_export_dir(pdir)
            raw = verified["manifest"]
        else:
            raw = json.loads((pdir / "publication.v1.json").read_text(encoding="utf-8"))
    else:
        active_fetcher = fetcher or AnonymousPublicFetcher(
            public_base_url,
            user_agent=user_agent,
            allow_insecure_http=allow_insecure_http,
        )
        body, _ = active_fetcher.fetch_url(publication_url)
        raw = json.loads(body)

    return validate_publication_manifest(
        raw,
        public_base_url=public_base_url,
        public_dir=eff_public_dir,
        allow_insecure_http=allow_insecure_http,
    )


def _resolve_docspec_binary(docspec: Path | str | None = None) -> Path | None:
    """Resolve an optional native DocSpec executable for zero-row SQL recipe gating."""
    candidates: list[Path] = []
    if docspec is not None:
        p = Path(docspec).expanduser()
        if not p.is_file() or not os.access(p, os.X_OK):
            raise SidecarError(f"Requested DocSpec binary is not executable: {p}")
        return p.resolve()
    for env_var in ("DDK_DOCSPEC_BINARY", "SPICYENTITIES_DOCSPEC_BIN"):
        raw = os.environ.get(env_var)
        if raw and raw.strip():
            candidates.append(Path(raw.strip()).expanduser())
    which = shutil.which("docspec")
    if which:
        candidates.append(Path(which))
    try:
        from spicyentities.build import DOCSPEC_FALLBACK

        candidates.append(Path(DOCSPEC_FALLBACK))
    except Exception:
        pass
    for cand in candidates:
        if cand.is_file() and os.access(cand, os.X_OK):
            return cand.resolve()
    return None


def _validate_peer_imports(
    peer_imports: Mapping[str, Mapping[str, Any]] | None,
) -> dict[str, dict[str, str]]:
    """Fail-closed validation of optional cross-catalog public DDK imports (`ss-k8lf`)."""
    if not peer_imports:
        return {}
    clean: dict[str, dict[str, str]] = {}
    for alias, decl in sorted(peer_imports.items()):
        if not isinstance(alias, str) or not re.fullmatch(r"[a-z][a-z0-9-]*", alias):
            raise SidecarError(f"Invalid peer import alias: {alias!r}")
        if not isinstance(decl, Mapping):
            raise SidecarError(f"Peer import {alias!r} must be a mapping")
        peer_id = str(decl.get("id") or "").strip()
        audience = str(decl.get("audience") or "").strip()
        lock_sha = str(decl.get("lockSha256") or "").strip()
        if not peer_id:
            raise SidecarError(f"Peer import {alias!r} requires a non-empty id")
        if audience != "public":
            raise SidecarError(
                f"Fail-closed privacy refusal: public sidecar peer import {alias!r} must have audience='public', got {audience!r}"
            )
        if not _HEX64_RE.fullmatch(lock_sha):
            raise SidecarError(f"Peer import {alias!r} requires a 64-hex lockSha256, got {lock_sha!r}")
        clean[alias] = {"id": peer_id, "audience": "public", "lockSha256": lock_sha}
    return clean


def build_sidecar_bundle(
    publication: ValidatedPublication,
    *,
    output_dir: Path | str,
    bundle_dir: Path | str | None = None,
    bucket: str = DEFAULT_BUCKET,
    sidecar_prefix: str = SIDECAR_PREFIX,
    dataset: str = DEFAULT_DATASET,
    catalog_id: str = DEFAULT_CATALOG_ID,
    project_id: str = DEFAULT_PROJECT_ID,
    authority: str = DEFAULT_AUTHORITY_ID,
    purpose: str = DEFAULT_PURPOSE,
    version: str = DEFAULT_VERSION,
    datamap_dir: Path = REPO_ROOT / "datamap",
    expected_prior_release_id: Any = _SENTINEL,
    expected_pointer: dp.ExpectedPointer | None = None,
    storage: Any | None = None,
    pointer_storage: Any | None = None,
    verify_schema_parity: bool = True,
    observed_at: str | None = None,
    user_agent: str = SIDECAR_USER_AGENT,
    allow_insecure_http: bool = False,
    docspec: Path | str | None = None,
    require_docspec_recipe_gate: bool = False,
    peer_imports: Mapping[str, Mapping[str, Any]] | None = None,
    peer_catalogs: Mapping[str, Any] | None = None,
) -> SidecarBundle:
    """Build and fail-closed audit a zero-copy DDK remote catalog sidecar bundle over the public tables."""
    clean_prefix = validate_sidecar_prefix(sidecar_prefix)
    clean_base = validate_public_base_url(publication.public_base_url, allow_insecure_http=allow_insecure_http)
    clean_peer_imports = _validate_peer_imports(peer_imports)
    resolved_docspec = _resolve_docspec_binary(docspec)
    if require_docspec_recipe_gate and resolved_docspec is None:
        raise SidecarError(
            "DocSpec binary is required for recipe SQL gating (pass --docspec or set DDK_DOCSPEC_BINARY)."
        )
    eff_observed_at = (
        _format_utc_timestamp(_parse_utc_timestamp(observed_at, label="observed_at"))
        if observed_at is not None
        else publication.published_at
    )
    destination = make_sidecar_destination(
        bucket=bucket,
        sidecar_prefix=clean_prefix,
        public_base_url=clean_base,
        allow_insecure_http=allow_insecure_http,
    )

    contracts = load_public_odcs_contracts(datamap_dir=datamap_dir, version=version, release_id=publication.release_id)
    eff_storage = storage
    if eff_storage is None and any(t.local_path is None for t in publication.tables.values()):
        eff_storage = PublicHttpReadOnlyStorage(
            AnonymousPublicFetcher(clean_base, user_agent=user_agent, allow_insecure_http=allow_insecure_http)
        )

    # 1. Verify Parquet schema parity + extract real Parquet footer SHA-256 and row-group stats
    parity_reports: list[dict[str, Any]] = []
    footer_stats_by_table: dict[str, ParquetFooterStats] = {}
    external_tables: list[dp.ExternalTableSpec] = []

    for spec in pp.publication_tables(publication.release_id):
        tname = spec.name
        ptbl = publication.tables[tname]
        meta = ptbl.meta
        contract = contracts[tname]
        schema_obj = contract["schema"][0]
        leaf_field_ids = _iceberg_leaf_field_ids(schema_obj["properties"])

        fstats: ParquetFooterStats | None = None
        if ptbl.local_path is not None or eff_storage is not None:
            fstats = _read_parquet_footer_stats(
                local_path=ptbl.local_path,
                storage=eff_storage,
                remote_key=ptbl.remote_key,
                expected_size=ptbl.size,
                leaf_field_ids=leaf_field_ids,
                strict_column_count=verify_schema_parity,
            )
            if fstats.num_rows != ptbl.rows:
                raise SidecarError(
                    f"Parquet footer row count {fstats.num_rows} != publication.v1.json rows {ptbl.rows} for {tname!r}"
                )
            footer_stats_by_table[tname] = fstats

        if verify_schema_parity:
            if ptbl.local_path is not None:
                parity = dp.verify_parquet_schema_parity(
                    ptbl.local_path,
                    schema_obj,
                    table_name=tname,
                    profile=None,
                    expected_size=ptbl.size,
                    expected_footer_sha256=fstats.footer_sha256 if fstats else None,
                    normalize_arrow_encodings=False,
                    check_column_order=True,
                )
            elif eff_storage is not None:
                parity = dp.verify_parquet_schema_parity(
                    ptbl.remote_key,
                    schema_obj,
                    table_name=tname,
                    profile=None,
                    storage=eff_storage,
                    remote_key=ptbl.remote_key,
                    expected_size=ptbl.size,
                    expected_footer_sha256=fstats.footer_sha256 if fstats else None,
                    normalize_arrow_encodings=False,
                    check_column_order=True,
                )
            else:
                parity = dp.verify_parquet_schema_parity(
                    ptbl.url,
                    schema_obj,
                    table_name=tname,
                    profile=None,
                    expected_size=ptbl.size,
                    expected_footer_sha256=fstats.footer_sha256 if fstats else None,
                    allow_insecure_http=allow_insecure_http,
                    user_agent=user_agent,
                    normalize_arrow_encodings=False,
                    check_column_order=True,
                )
            parity_reports.append({"remote_key": ptbl.remote_key, **parity})

        member_spec = dp.ExternalParquetObjectSpec(
            table_name=tname,
            remote_key=ptbl.remote_key,
            sha256=ptbl.sha256,
            size=ptbl.size,
            rows=ptbl.rows,
            url=ptbl.url,
            footer_sha256=fstats.footer_sha256 if fstats else None,
            output_name=tname,
            allow_insecure_http=allow_insecure_http,
        )
        external_tables.append(
            dp.ExternalTableSpec(
                table_name=tname,
                contract=contract,
                members=(member_spec,),
                partition_keys=(),
                contract_object=tname,
                catalog_id=meta.catalog_id,
                title=meta.title,
                description=meta.purpose,
                default_integer="long",
                schema_profile=None,
                normalize_arrow_encodings=False,
                check_column_order=True,
                source_mode="pinned",
                role=meta.role,
                origin=meta.origin,
                layer=meta.layer,
                row_meaning=str(schema_obj["dataGranularityDescription"]),
            )
        )

    # 2. Synthesize shared DDK concept definitions + stage contract JSON bytes to obtain exact sourceSha256
    ordered_catalog_names = [*(s.name for s in pp.publication_tables(publication.release_id)), *PUBLIC_L1_SOURCE_META.keys()]
    catalog_tables = set(ordered_catalog_names)
    active_relationships = (
        (*_PUBLIC_RELATIONSHIPS, *_EPISODE_RELATIONSHIPS)
        if "relationship_episodes" in catalog_tables
        else _PUBLIC_RELATIONSHIPS
    )
    active_derivations = (
        (*_PUBLIC_DERIVATIONS, *_EPISODE_DERIVATIONS)
        if "relationship_episodes" in catalog_tables
        else _PUBLIC_DERIVATIONS
    )
    active_lookup_keys = (
        (*_PUBLIC_LOOKUP_KEYS, *_EPISODE_LOOKUP_KEYS)
        if "relationship_episodes" in catalog_tables
        else _PUBLIC_LOOKUP_KEYS
    )
    reserved_aliases = {ALL_PUBLIC_CATALOG_META[n].alias for n in ordered_catalog_names} | {"upstream-registries"}
    synthesized_concepts = _synthesize_concept_definitions(contracts, reserved_aliases)
    concept_alias_by_iri = {c["concept"]: c["alias"] for c in synthesized_concepts}

    staged_contract_bytes: dict[str, bytes] = {}
    staged_contract_sha256: dict[str, str] = {}
    for tname in ordered_catalog_names:
        c_copy = deepcopy(contracts[tname])
        _attach_concept_links(c_copy, concept_alias_by_iri)
        c_bytes = (json_dumps(c_copy) + "\n").encode("utf-8")
        staged_contract_bytes[tname] = c_bytes
        staged_contract_sha256[tname] = sha256(c_bytes).hexdigest()

    # 3. Build urn:ddk:publisher:discovery (12 hosted + 13 upstream L1) and ODPS products
    discovery_ext = _build_public_discovery_extension(
        publication=publication,
        contracts=contracts,
        contract_sha256_by_table=staged_contract_sha256,
        observed_at=eff_observed_at,
        version=version,
    )
    product_doc = _build_odps_product(
        publication=publication,
        contracts=contracts,
        sidecar_prefix=clean_prefix,
        observed_at=eff_observed_at,
        version=version,
    )
    upstream_product_doc = _build_upstream_odps_product(
        publication=publication,
        contracts=contracts,
        observed_at=eff_observed_at,
        version=version,
    )

    # 4. Compute deterministic release_id seed_hex committing to every release-shaping input
    seed_payload = {
        "dataset": dataset,
        "catalog_id": catalog_id,
        "project_id": project_id,
        "version": version,
        "authority": authority,
        "purpose": purpose,
        "observed_at": eff_observed_at,
        "audience": DEFAULT_AUDIENCE,
        "source_release_id": publication.release_id,
        "source_lock_sha256": publication.lock_sha256,
        "iceberg_format_revision": ICEBERG_METADATA_FORMAT_REVISION,
        "sidecar_prefix": clean_prefix,
        "public_base_url": clean_base,
        "bucket": bucket,
        "relationships": list(active_relationships),
        "recipes": [
            {
                "id": spec["id"],
                "title": spec["title"],
                "inputs": dict(spec["inputs"]),
                "relationships": list(spec["relationships"]),
                "parameters": deepcopy(spec["parameters"]),
                "resultDataset": spec["resultDataset"],
                "sql_sha256": sha256(spec["sql_text"].encode("utf-8")).hexdigest(),
            }
            for spec in _PUBLIC_RECIPE_SPECS
        ],
        **({"peer_imports": clean_peer_imports} if clean_peer_imports else {}),
        "derivations": list(active_derivations),
        "read_presets": list(_PUBLIC_READ_PRESETS),
        "lookup_keys": list(active_lookup_keys),
        "search_source_map": deepcopy(dict(_PUBLIC_SEARCH_SOURCE_MAP)),
        "discovery": discovery_ext,
        "product": product_doc,
        "upstream_product": upstream_product_doc,
        "concepts": [{"alias": c["alias"], "document": c["document"]} for c in synthesized_concepts],
        "upstream_l1_contracts": [
            {
                "table_name": tname,
                "contract_sha256": staged_contract_sha256[tname],
            }
            for tname in PUBLIC_L1_SOURCE_META
        ],
        "tables": [
            {
                "table_name": spec.name,
                "contract_sha256": staged_contract_sha256[spec.name],
                "remote_key": publication.tables[spec.name].remote_key,
                "url": publication.tables[spec.name].url,
                "sha256": publication.tables[spec.name].sha256,
                "size": publication.tables[spec.name].size,
                "rows": publication.tables[spec.name].rows,
                "footer_sha256": (
                    footer_stats_by_table[spec.name].footer_sha256
                    if spec.name in footer_stats_by_table
                    else None
                ),
            }
            for spec in pp.publication_tables(publication.release_id)
        ],
    }
    seed_hex = sha256(_canonical_json_bytes(seed_payload)).hexdigest()
    eff_operation = f"external-{seed_hex[:16]}"
    ts_ms = int(_parse_utc_timestamp(eff_observed_at, label="observed_at").timestamp() * 1000)

    # 5. Synthesize Iceberg v2 .metadata.json + deterministic Avro OCF manifest & manifest-list per table
    iceberg_specs: list[dp.IcebergTableSnapshotSpec] = []
    iceberg_by_table: dict[str, dp.IcebergTableSnapshotSpec] = {}
    avro_artifacts: list[IcebergAvroArtifact] = []

    for ext_table in external_tables:
        tname = ext_table.table_name
        ptbl = publication.tables[tname]
        schema_obj = contracts[tname]["schema"][0]

        rel_meta_key = f"iceberg/{tname}/metadata/{seed_hex[:16]}.metadata.json"
        rel_manifest_key = f"iceberg/{tname}/metadata/manifest-{seed_hex[:16]}.avro"
        rel_list_key = f"iceberg/{tname}/metadata/snap-{seed_hex[:16]}.avro"

        table_loc = f"{clean_base}/{destination.release_prefix}/{seed_hex}/iceberg/{tname}"
        meta_loc = f"{clean_base}/{destination.release_prefix}/{seed_hex}/{rel_meta_key}"
        manifest_loc = f"{clean_base}/{destination.release_prefix}/{seed_hex}/{rel_manifest_key}"
        manifest_list_loc = f"{clean_base}/{destination.release_prefix}/{seed_hex}/{rel_list_key}"

        table_uuid = str(uuid5(NAMESPACE_URL, f"{catalog_id}:{tname}"))
        snapshot_seed = {
            "table": tname,
            "members": [{"remote_key": ptbl.remote_key, "sha256": ptbl.sha256, "size": ptbl.size, "rows": ptbl.rows}],
        }
        snapshot_id = int.from_bytes(sha256(_canonical_json_bytes(snapshot_seed)).digest()[:8], "big") & ((1 << 63) - 1)
        if snapshot_id == 0:
            snapshot_id = 1

        snap = dp.synthesize_iceberg_v2_snapshot(
            table_name=tname,
            properties=schema_obj["properties"],
            table_location=table_loc,
            metadata_location=meta_loc,
            table_uuid=table_uuid,
            snapshot_id=snapshot_id,
            timestamp_ms=ts_ms,
            manifest_list=manifest_list_loc,
            partition_keys=(),
            summary={
                "operation": "append",
                "total-records": str(ptbl.rows),
                "total-data-files": "1",
                "total-files-size": str(ptbl.size),
                "ddk.external-custody": "immutable-zero-copy",
                "spicyentities.audience": "publishable",
                "spicyentities.source-release": publication.release_id,
            },
            remote_rel_key=rel_meta_key,
            include_bytes=True,
            default_integer="long",
        )
        assert snap.metadata_bytes is not None
        iceberg_meta_doc = json.loads(snap.metadata_bytes)
        iceberg_props = dict(iceberg_meta_doc.get("properties") or {})
        iceberg_props["schema.name-mapping.default"] = json_dumps(
            _build_iceberg_name_mapping(iceberg_meta_doc["schemas"][0]),
            sort_keys=True,
        )
        iceberg_meta_doc["properties"] = iceberg_props
        meta_bytes_with_mapping = (json_dumps(iceberg_meta_doc, sort_keys=True) + "\n").encode("utf-8")
        snap = dp.IcebergTableSnapshotSpec.from_metadata(
            meta_bytes_with_mapping,
            metadata_location=meta_loc,
            table_name=tname,
            include_bytes=True,
            remote_rel_key=rel_meta_key,
        )
        iceberg_specs.append(snap)
        iceberg_by_table[tname] = snap

        manifest_bytes, manifest_list_bytes = build_iceberg_v2_manifest_and_list(
            iceberg_schema=iceberg_meta_doc["schemas"][0],
            snapshot_id=snapshot_id,
            data_file_url=ptbl.url,
            file_size_in_bytes=ptbl.size,
            record_count=ptbl.rows,
            manifest_url=manifest_loc,
            footer_stats=footer_stats_by_table.get(tname),
        )
        avro_artifacts.append(
            IcebergAvroArtifact(
                table_name=tname,
                kind="manifest",
                rel_key=rel_manifest_key,
                remote_key=f"{destination.release_prefix}/{seed_hex}/{rel_manifest_key}",
                url=manifest_loc,
                data=manifest_bytes,
                sha256=sha256(manifest_bytes).hexdigest(),
            )
        )
        avro_artifacts.append(
            IcebergAvroArtifact(
                table_name=tname,
                kind="manifest_list",
                rel_key=rel_list_key,
                remote_key=f"{destination.release_prefix}/{seed_hex}/{rel_list_key}",
                url=manifest_list_loc,
                data=manifest_list_bytes,
                sha256=sha256(manifest_list_bytes).hexdigest(),
            )
        )

    # 6. Assemble verified public DDK catalog via ddk.catalog.assemble_catalog
    cat_dir = Path(output_dir).resolve()
    cat_dir.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="spicyentities-ddk-sidecar-") as tmp_dir:
        stage = Path(tmp_dir)
        (stage / "contracts").mkdir(parents=True, exist_ok=True)
        artifacts_cfg: dict[str, Any] = {}
        catalog_ports: list[dict[str, Any]] = []
        dataset_ids_by_alias: dict[str, str] = {}
        disclosed_defs: dict[str, list[list[dict[str, Any]]]] = {}
        extra_aliases: set[str] = set()
        extra_ids: set[str] = set()

        if synthesized_concepts:
            (stage / "definitions").mkdir(parents=True, exist_ok=True)
            for c_spec in synthesized_concepts:
                def_rel = f"definitions/{c_spec['alias']}.json"
                (stage / def_rel).write_text(json_dumps(c_spec["document"]) + "\n", encoding="utf-8")
                artifacts_cfg[c_spec["alias"]] = {"kind": "definition", "path": def_rel}
                extra_aliases.add(c_spec["alias"])
                extra_ids.update(c_spec["extra_ids"])

        for tname in ordered_catalog_names:
            meta = ALL_PUBLIC_CATALOG_META[tname]
            alias = meta.alias
            contract_rel = f"contracts/{alias}.odcs.json"
            (stage / contract_rel).write_bytes(staged_contract_bytes[tname])
            artifacts_cfg[alias] = {
                "kind": "dataset",
                "path": contract_rel,
                "object": tname,
                "catalogId": meta.catalog_id,
                "role": meta.role,
                "origin": meta.origin,
            }
            catalog_ports.append(
                {
                    "product": "product" if meta.hosted_parquet else "upstream-registries",
                    "direction": "output",
                    "port": alias,
                    "version": version,
                    "dataset": alias,
                }
            )
            dataset_ids_by_alias[alias] = meta.catalog_id
            extra_aliases.update((alias, tname))
            extra_ids.add(str(contracts[tname]["id"]))
            disclosed_defs[meta.catalog_id] = _disclosed_field_paths(contracts[tname]["schema"][0]["properties"])

        (stage / "product.odps.json").write_text(json_dumps(product_doc) + "\n", encoding="utf-8")
        artifacts_cfg["product"] = {"kind": "product", "path": "product.odps.json"}
        (stage / "upstream-registries.odps.json").write_text(
            json_dumps(upstream_product_doc) + "\n", encoding="utf-8"
        )
        artifacts_cfg["upstream-registries"] = {"kind": "product", "path": "upstream-registries.odps.json"}
        extra_aliases.add("upstream-registries")

        (stage / "recipes").mkdir(parents=True, exist_ok=True)
        staged_recipes: list[dict[str, Any]] = []
        disclosed_recipe_ids: list[str] = []
        for rspec in _PUBLIC_RECIPE_SPECS:
            sql_rel = f"recipes/{rspec['filename']}"
            (stage / sql_rel).write_text(rspec["sql_text"], encoding="utf-8")
            staged_recipes.append(
                {
                    "id": rspec["id"],
                    "title": rspec["title"],
                    "notes": list(rspec["notes"]),
                    "sql": sql_rel,
                    "dialect": rspec["dialect"],
                    "inputs": dict(rspec["inputs"]),
                    "relationships": list(rspec["relationships"]),
                    "parameters": deepcopy(rspec["parameters"]),
                    "resultDataset": rspec["resultDataset"],
                }
            )
            disclosed_recipe_ids.append(str(rspec["id"]))
            extra_ids.add(str(rspec["id"]))

        project_extensions = {
            LOOKUP_KEYS_EXT: list(active_lookup_keys),
            SEARCH_SOURCE_MAP_EXT: deepcopy(dict(_PUBLIC_SEARCH_SOURCE_MAP)),
            DERIVATIONS_EXT: list(active_derivations),
            READ_PRESETS_EXT: list(_PUBLIC_READ_PRESETS),
            DISCOVERY_EXT: discovery_ext,
        }
        catalog_cfg: dict[str, Any] = {
            "id": catalog_id,
            "ports": catalog_ports,
            "relationships": list(active_relationships),
            "recipes": staged_recipes,
        }
        if clean_peer_imports:
            catalog_cfg["imports"] = deepcopy(clean_peer_imports)
            for decl in clean_peer_imports.values():
                extra_ids.add(decl["id"])

        project_doc = {
            "specVersion": "0.1",
            "kind": "project",
            "id": project_id,
            "version": version,
            "extensions": project_extensions,
            "artifacts": artifacts_cfg,
            "imports": {},
            "requiredChecks": ["core.documents", "core.references", "core.datasets", "core.policies"],
            "catalog": catalog_cfg,
        }
        project_path = stage / "project.ddk.json"
        project_path.write_text(json_dumps(project_doc) + "\n", encoding="utf-8")

        meta_rec = {"uri": f"urn:ddk:external-metadata:{seed_hex}"}
        meta_versions: list[dict[str, Any]] = []
        meta_representations: list[dict[str, Any]] = []
        version_ids: list[str] = []
        rep_ids: list[str] = []
        granted_locations: list[str] = []

        for spec in pp.publication_tables(publication.release_id):
            tname = spec.name
            ptbl = publication.tables[tname]
            alias = ptbl.meta.alias
            ver_id = f"urn:ddk:version:external:{alias}:{ptbl.sha256[:16]}"
            rep_id = f"urn:ddk:rep:external:{alias}:{ptbl.sha256[:16]}"
            version_ids.append(ver_id)
            rep_ids.append(rep_id)
            granted_locations.append(ptbl.url)

            ref_val: dict[str, Any] = {
                "location": ptbl.url,
                "sha256": ptbl.sha256,
                "remoteKey": ptbl.remote_key,
            }
            if tname in footer_stats_by_table:
                ref_val["footerSha256"] = footer_stats_by_table[tname].footer_sha256

            meta_versions.append(
                {
                    "id": ver_id,
                    "dataset": alias,
                    "reference": {
                        "scheme": "urn:ddk:version:external-parquet-sha256",
                        "authority": authority,
                        "value": ref_val,
                    },
                    "retention": "present",
                    "scope": f"External immutable publishable Parquet release for {tname} ({publication.release_id})",
                    "record": meta_rec,
                    "sources": [],
                }
            )
            rep_entry: dict[str, Any] = {
                "id": rep_id,
                "version": ver_id,
                "kind": "table",
                "availability": "available",
                "location": ptbl.url,
                "mediaType": "application/vnd.apache.parquet",
                "byteSize": ptbl.size,
                "rowCount": ptbl.rows,
                "record": meta_rec,
                "icebergSnapshot": iceberg_by_table[tname].to_catalog_dict(),
            }
            if tname in footer_stats_by_table:
                rep_entry["footerSha256"] = footer_stats_by_table[tname].footer_sha256
            meta_representations.append(rep_entry)

        ext_release_id = f"urn:ddk:release:external:{seed_hex[:24]}"
        metadata_doc = {
            "versions": meta_versions,
            "representations": meta_representations,
            "releases": [
                {
                    "id": ext_release_id,
                    "reference": {
                        "scheme": "urn:ddk:external-release",
                        "authority": authority,
                        "value": publication.release_id,
                    },
                    "members": sorted(version_ids),
                    "membership": "complete",
                    "record": meta_rec,
                }
            ],
            "selections": [
                {
                    "authority": authority,
                    "purpose": purpose,
                    "release": ext_release_id,
                    "observedAt": eff_observed_at,
                    "record": meta_rec,
                }
            ],
        }
        meta_path = stage / "metadata.json"
        meta_path.write_text(json_dumps(metadata_doc) + "\n", encoding="utf-8")

        for rel in active_relationships:
            extra_ids.add(str(rel["id"]))

        policy_doc = {
            "identifiers": sorted(
                {
                    catalog_id,
                    project_id,
                    DEFAULT_PRODUCT_ID,
                    UPSTREAM_PRODUCT_ID,
                    authority,
                    ext_release_id,
                    *dataset_ids_by_alias.values(),
                    *version_ids,
                    *rep_ids,
                    *extra_ids,
                }
            ),
            "aliases": sorted(extra_aliases),
            "locations": sorted(set(granted_locations)),
            "nativeReferences": sorted({*version_ids, ext_release_id}),
            "definitionFields": disclosed_defs,
            "recipes": sorted(disclosed_recipe_ids),
            "descriptions": True,
            "projectExtensions": [
                {
                    "project": {"id": project_id, "version": version},
                    "extensions": sorted(project_extensions),
                }
            ],
        }
        policy_path = stage / "disclosure.policy.json"
        policy_path.write_text(json_dumps(policy_doc) + "\n", encoding="utf-8")

        assemble_kwargs: dict[str, Any] = {
            "metadata": meta_path,
            "metadata_adapter": "local",
            "exports": ("dcat", "graph"),
            "output": cat_dir,
            "current_selection": (authority, purpose),
            "audience": DEFAULT_AUDIENCE,
            "disclosure_policy": policy_path,
            "permitted_roots": (stage,),
        }
        if resolved_docspec is not None:
            assemble_kwargs["docspec"] = resolved_docspec
            assemble_kwargs["required_groups"] = ("catalog.recipes",)
        if peer_catalogs:
            assemble_kwargs["peer_catalogs"] = peer_catalogs
        assembled = assemble_catalog(project_path, **assemble_kwargs)
        if assembled.report.get("decision") != "passed":
            raise SidecarError(f"DDK public catalog assembly failed: {json_dumps(assembled.report)}")

    # 7. Bind Iceberg snapshots to catalog.lock.json, freeze release, and build ddk-remote-pointer-v1 plan
    orig_lock_bytes = (cat_dir / "catalog.lock.json").read_bytes()
    bound_lock_bytes = dp.bind_iceberg_snapshots_to_lock(orig_lock_bytes, iceberg_specs)
    (cat_dir / "catalog.lock.json").write_bytes(bound_lock_bytes)

    frozen_release = export_frozen_catalog_release(cat_dir)

    completed_outputs: dict[str, dict[str, Any]] = {}
    logical_tables: list[dp.LogicalTableSpec] = []
    for spec in pp.publication_tables(publication.release_id):
        tname = spec.name
        ptbl = publication.tables[tname]
        completed_outputs[tname] = {
            "sha256": ptbl.sha256,
            "size": ptbl.size,
            "rows": ptbl.rows,
        }
        member_spec = dp.LogicalTableMemberSpec(
            output_name=tname,
            partition_values={},
            remote_rel_key=ptbl.remote_key,
            content_type="application/vnd.apache.parquet",
            external_url=ptbl.url,
            preserve_remote_key=True,
            footer_sha256=footer_stats_by_table[tname].footer_sha256 if tname in footer_stats_by_table else None,
            allow_insecure_http=allow_insecure_http,
        )
        logical_tables.append(
            dp.LogicalTableSpec(
                table_name=tname,
                partition_keys=(),
                members=(member_spec,),
                iceberg_snapshot=iceberg_by_table[tname],
                source_mode="pinned",
            )
        )

    has_explicit_exp_ptr = (expected_pointer is not None) or (expected_prior_release_id is not _SENTINEL)
    if expected_pointer is not None:
        eff_expected_pointer = expected_pointer
    elif expected_prior_release_id in (_SENTINEL, None):
        eff_expected_pointer = dp.ExpectedPointer.absent()
    else:
        ptr_storage = pointer_storage if pointer_storage is not None else eff_storage
        if ptr_storage is not None:
            raw_ptr = ptr_storage.get_bytes(destination.pointer_key)
            head_ptr = ptr_storage.head_object(destination.pointer_key)
            etag = head_ptr.get("etag")
            if not etag:
                raise SidecarError(f"Live pointer {destination.pointer_key!r} is missing ETag required for CAS")
            eff_expected_pointer = dp.ExpectedPointer.present(etag, sha256(raw_ptr).hexdigest(), len(raw_ptr))
        else:
            eff_expected_pointer = dp.ExpectedPointer.absent()

    job_inputs = {
        "dataset": dataset,
        "operation": eff_operation,
        "expected_epoch": 1,
        "expected_selection_revision": 1,
        "job_request_digest": seed_hex,
        "policy_id": "urn:ddk:policy:external-generation-bridge:1",
        "candidate": {"manifest": {"digest": seed_hex}},
        "accepted_qualification": {"status": "passed", "mode": "external-generation-bridge"},
        "completed_outputs": completed_outputs,
    }
    plan = dp.build_remote_publication_plan(
        job_inputs=job_inputs,
        catalog_release=frozen_release,
        logical_tables=logical_tables,
        destination=destination,
        operation=eff_operation,
        expected_pointer=eff_expected_pointer,
        release_id=seed_hex,
        compact_pointer=True,
    )

    if bundle_dir is not None:
        bdir = Path(bundle_dir).resolve()
        bdir.mkdir(parents=True, exist_ok=True)
        (bdir / "current.json").write_bytes(plan.pointer_bytes)
        (bdir / "release.manifest.json").write_bytes(plan.manifest_bytes)
        for snap in iceberg_specs:
            if snap.metadata_bytes is not None and snap.remote_rel_key:
                snap_path = bdir / snap.remote_rel_key
                snap_path.parent.mkdir(parents=True, exist_ok=True)
                snap_path.write_bytes(snap.metadata_bytes)
        for art in avro_artifacts:
            art_path = bdir / art.rel_key
            art_path.parent.mkdir(parents=True, exist_ok=True)
            art_path.write_bytes(art.data)

    ext_bundle = dp.ExternalGenerationBundle(
        release_id=plan.release_id,
        dataset=dataset,
        operation=eff_operation,
        destination=destination,
        catalog_dir=cat_dir,
        catalog_release=frozen_release,
        plan=plan,
        tables=tuple(external_tables),
        iceberg_snapshots=tuple(iceberg_specs),
        schema_parity=tuple(parity_reports),
        lock_sha256=frozen_release.lock_sha256,
        catalog_sha256=frozen_release.catalog_sha256,
        expected_prior_release_id=... if expected_prior_release_id is _SENTINEL else expected_prior_release_id,
        has_explicit_expected_pointer=has_explicit_exp_ptr,
    )
    sidecar = SidecarBundle(
        bundle=ext_bundle,
        publication=publication,
        iceberg_avro_artifacts=tuple(avro_artifacts),
        footer_stats_by_table=footer_stats_by_table,
        sidecar_prefix=clean_prefix,
        observed_at=eff_observed_at,
    )
    audit_sidecar_bundle(sidecar)
    return sidecar


def _resolve_origin_pointer_state(
    pointer_key: str,
    *,
    storage: Any,
) -> tuple[str | None, dp.ExpectedPointer]:
    """Read live pointer release_id and strong CAS ExpectedPointer strictly from origin storage (never CDN)."""
    try:
        head_ptr = storage.head_object(pointer_key)
        raw_ptr = storage.get_bytes(pointer_key)
    except Exception as exc:
        if getattr(exc, "code", None) == "CATALOG-OBJECT-MISSING":
            return None, dp.ExpectedPointer.absent()
        raise
    doc = json.loads(raw_ptr)
    if not isinstance(doc, Mapping) or not isinstance(doc.get("release_id"), str):
        raise SidecarError(f"Existing live pointer {pointer_key!r} is missing valid release_id")
    etag = head_ptr.get("etag")
    if not etag:
        raise SidecarError(f"Live pointer {pointer_key!r} is missing ETag required for CAS")
    return doc["release_id"], dp.ExpectedPointer.present(etag, sha256(raw_ptr).hexdigest(), len(raw_ptr))


def _resolve_live_prior_release_id(
    pointer_key: str,
    *,
    storage: Any | None = None,
    fetcher: AnonymousPublicFetcher | None = None,
) -> str | None:
    raw: bytes | None = None
    if storage is not None:
        try:
            raw = storage.get_bytes(pointer_key)
        except Exception as exc:
            if getattr(exc, "code", None) == "CATALOG-OBJECT-MISSING":
                return None
            raise
    elif fetcher is not None:
        try:
            raw, _ = fetcher(pointer_key)
        except Exception as exc:
            if getattr(exc, "http_status", None) == 404 or getattr(exc, "code", None) == "CATALOG-OBJECT-MISSING":
                return None
            raise
    if raw is None:
        return None
    doc = json.loads(raw)
    if not isinstance(doc, Mapping) or not isinstance(doc.get("release_id"), str):
        raise SidecarError(f"Existing live pointer {pointer_key!r} is missing valid release_id")
    return doc["release_id"]


def _upload_iceberg_avro_artifacts(
    sidecar: SidecarBundle,
    storage: SidecarStorageAdapter | Any,
) -> tuple[list[str], list[str]]:
    """Upload immutable Iceberg v2 Avro manifest & manifest-list artifacts idempotently before cutover."""
    uploaded: list[str] = []
    reused: list[str] = []
    for art in sidecar.iceberg_avro_artifacts:
        try:
            existing = storage.head_object(art.remote_key)
        except Exception as exc:
            if getattr(exc, "code", None) != "CATALOG-OBJECT-MISSING":
                raise
            existing = None
        if existing is not None:
            existing_bytes = storage.get_bytes(art.remote_key)
            if sha256(existing_bytes).hexdigest() == art.sha256:
                reused.append(art.remote_key)
                continue
            raise CatalogError(
                "CATALOG-REMOTE-CONFLICT",
                f"Existing immutable Iceberg Avro artifact {art.remote_key!r} differs from staged bytes",
            )
        storage.put_bytes(
            art.remote_key,
            art.data,
            content_type="application/avro",
            if_none_match=True,
        )
        uploaded.append(art.remote_key)
    return uploaded, reused


def dry_run_sidecar(
    *,
    publication_manifest: Path | None = None,
    public_dir: Path | None = None,
    publication_url: str = DEFAULT_PUBLICATION_URL,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    sidecar_prefix: str = SIDECAR_PREFIX,
    bucket: str = DEFAULT_BUCKET,
    storage: Any | None = None,
    fetcher: AnonymousPublicFetcher | None = None,
    output_dir: Path | str | None = None,
    bundle_dir: Path | str | None = None,
    expected_prior_release_id: Any = "auto",
    observed_at: str | None = None,
    user_agent: str = SIDECAR_USER_AGENT,
    allow_insecure_http: bool = False,
    docspec: Path | str | None = None,
    require_docspec_recipe_gate: bool = False,
) -> dict[str, Any]:
    """Run a zero-write dry run verifying privacy, schema parity, Iceberg metadata, and upload plan."""
    active_fetcher = fetcher or AnonymousPublicFetcher(
        public_base_url,
        user_agent=user_agent,
        allow_insecure_http=allow_insecure_http,
    )
    active_storage = storage if storage is not None else PublicHttpReadOnlyStorage(active_fetcher)
    publication = load_publication_manifest(
        publication_manifest=publication_manifest,
        public_dir=public_dir,
        publication_url=publication_url,
        fetcher=active_fetcher,
        public_base_url=public_base_url,
        user_agent=user_agent,
        allow_insecure_http=allow_insecure_http,
    )
    pointer_key = f"{validate_sidecar_prefix(sidecar_prefix)}/current.json"
    if expected_prior_release_id == "auto":
        eff_prior = _resolve_live_prior_release_id(pointer_key, storage=active_storage, fetcher=active_fetcher)
    elif expected_prior_release_id == "none":
        eff_prior = None
    else:
        eff_prior = expected_prior_release_id

    with tempfile.TemporaryDirectory(prefix="spicyentities-ddk-dryrun-") as tmp_dir:
        cat_out = Path(output_dir) if output_dir is not None else Path(tmp_dir) / "catalog"
        sidecar = build_sidecar_bundle(
            publication,
            output_dir=cat_out,
            bundle_dir=bundle_dir,
            bucket=bucket,
            sidecar_prefix=sidecar_prefix,
            expected_prior_release_id=eff_prior,
            storage=active_storage,
            pointer_storage=storage if storage is not None else active_storage,
            verify_schema_parity=True,
            observed_at=observed_at,
            user_agent=user_agent,
            allow_insecure_http=allow_insecure_http,
            docspec=docspec,
            require_docspec_recipe_gate=require_docspec_recipe_gate,
        )
        dry_receipt = dp.dry_run_remote_publication(
            sidecar.bundle,
            storage=active_storage,
            expected_prior_release_id=eff_prior,
            verify_schema_parity=False,
            allow_insecure_http=allow_insecure_http,
        )

    return {
        **dry_receipt,
        "dry_run": True,
        "source_release_id": publication.release_id,
        "source_lock_sha256": publication.lock_sha256,
        "tables": len(publication.tables),
        "iceberg_snapshots": len(sidecar.bundle.iceberg_snapshots),
        "iceberg_avro_artifacts": len(sidecar.iceberg_avro_artifacts),
        "planned_avro_keys": [a.remote_key for a in sidecar.iceberg_avro_artifacts],
        "schema_parity_passed": len(sidecar.bundle.schema_parity),
        "lock_sha256": sidecar.bundle.lock_sha256,
        "catalog_sha256": sidecar.bundle.catalog_sha256,
        "observed_at": sidecar.observed_at,
    }


def publish_sidecar(
    *,
    storage: SidecarStorageAdapter | Any,
    publication_manifest: Path | None = None,
    public_dir: Path | None = None,
    publication_url: str = DEFAULT_PUBLICATION_URL,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    sidecar_prefix: str = SIDECAR_PREFIX,
    bucket: str = DEFAULT_BUCKET,
    fetcher: AnonymousPublicFetcher | None = None,
    output_dir: Path | str | None = None,
    bundle_dir: Path | str | None = None,
    expected_prior_release_id: Any = "auto",
    observed_at: str | None = None,
    user_agent: str = SIDECAR_USER_AGENT,
    allow_insecure_http: bool = False,
    docspec: Path | str | None = None,
    require_docspec_recipe_gate: bool = False,
) -> dict[str, Any]:
    """Publish zero-copy DDK sidecar + Iceberg v2 metadata atomically under ``ddk-catalogs/spicyentities/``."""
    clean_prefix = validate_sidecar_prefix(sidecar_prefix)
    active_fetcher = fetcher or AnonymousPublicFetcher(
        public_base_url,
        user_agent=user_agent,
        allow_insecure_http=allow_insecure_http,
    )
    publication = load_publication_manifest(
        publication_manifest=publication_manifest,
        public_dir=public_dir,
        publication_url=publication_url,
        fetcher=active_fetcher,
        public_base_url=public_base_url,
        user_agent=user_agent,
        allow_insecure_http=allow_insecure_http,
    )
    pointer_key = f"{clean_prefix}/current.json"
    if expected_prior_release_id == "auto":
        eff_prior, origin_expected_pointer = _resolve_origin_pointer_state(pointer_key, storage=storage)
    elif expected_prior_release_id == "none" or expected_prior_release_id is None:
        eff_prior = None
        live_prior, origin_expected_pointer = _resolve_origin_pointer_state(pointer_key, storage=storage)
        if origin_expected_pointer.kind != "absent":
            raise CatalogError(
                "CATALOG-REMOTE-CONFLICT",
                f"CAS precondition failed: {pointer_key!r} already exists (release_id={live_prior!r}) "
                "while expected_prior_release_id is None",
            )
    else:
        eff_prior = expected_prior_release_id
        live_prior, origin_expected_pointer = _resolve_origin_pointer_state(pointer_key, storage=storage)
        if origin_expected_pointer.kind == "absent":
            raise CatalogError(
                "CATALOG-REMOTE-CONFLICT",
                f"CAS precondition failed: {pointer_key!r} is absent while expected_prior_release_id={eff_prior!r}",
            )
        if live_prior != eff_prior:
            raise CatalogError(
                "CATALOG-REMOTE-CONFLICT",
                f"CAS precondition failed: live release_id {live_prior!r} differs from expected {eff_prior!r}",
            )

    read_storage = (
        storage
        if all(t.local_path is None for t in publication.tables.values())
        and _storage_has_key(storage, publication.tables["people"].remote_key)
        else PublicHttpReadOnlyStorage(active_fetcher)
    )

    with tempfile.TemporaryDirectory(prefix="spicyentities-ddk-publish-") as tmp_dir:
        cat_out = Path(output_dir) if output_dir is not None else Path(tmp_dir) / "catalog"
        sidecar = build_sidecar_bundle(
            publication,
            output_dir=cat_out,
            bundle_dir=bundle_dir,
            bucket=bucket,
            sidecar_prefix=clean_prefix,
            expected_prior_release_id=eff_prior,
            expected_pointer=origin_expected_pointer,
            storage=read_storage,
            pointer_storage=storage,
            verify_schema_parity=True,
            observed_at=observed_at,
            user_agent=user_agent,
            allow_insecure_http=allow_insecure_http,
            docspec=docspec,
            require_docspec_recipe_gate=require_docspec_recipe_gate,
        )
        # 1. Upload immutable Iceberg v2 Avro manifest + manifest_list objects FIRST (strictly under releases/<id>/)
        avro_uploaded, avro_reused = _upload_iceberg_avro_artifacts(sidecar, storage)

        # 2. Upload immutable catalog + Iceberg metadata.json artifacts, run pre-cutover readback,
        #    atomically PUT current.json (Cache-Control: no-store + CAS), and verify live readback!
        pub_receipt = dp.publish_and_verify_remote_publication(
            sidecar.bundle,
            storage=storage,
            anonymous_fetch=active_fetcher,
            expected_prior_release_id=eff_prior,
            verify_schema_parity=False,
            verify_member_bytes=False,
            allow_insecure_http=allow_insecure_http,
            user_agent=active_fetcher.user_agent,
        )

        # 3. Independently verify live manifest_list & manifest Avro objects over anonymous fetch
        avro_verified = 0
        for art in sidecar.iceberg_avro_artifacts:
            raw_bytes, _ = active_fetcher(art.remote_key)
            if sha256(raw_bytes).hexdigest() != art.sha256:
                raise SidecarError(f"Live readback SHA-256 mismatch for Iceberg Avro artifact {art.remote_key!r}")
            inspect_avro_ocf_header(raw_bytes)
            avro_verified += 1

    return {
        **pub_receipt,
        "pointer_sha256": sidecar.bundle.plan.pointer_sha256,
        "lock_sha256": sidecar.bundle.lock_sha256,
        "catalog_sha256": sidecar.bundle.catalog_sha256,
        "source_release_id": publication.release_id,
        "source_lock_sha256": publication.lock_sha256,
        "tables": len(publication.tables),
        "iceberg_snapshots": len(sidecar.bundle.iceberg_snapshots),
        "iceberg_avro_uploaded": avro_uploaded,
        "iceberg_avro_reused": avro_reused,
        "iceberg_avro_verified": avro_verified,
        "observed_at": sidecar.observed_at,
    }


def _storage_has_key(storage: Any, key: str) -> bool:
    try:
        storage.head_object(key)
        return True
    except Exception:
        return False


def verify_local_bundle(bundle_dir: Path | str, *, public_base_url: str = DEFAULT_PUBLIC_BASE_URL) -> dict[str, Any]:
    """Verify a locally materialized sidecar bundle directory fail-closed."""
    root = Path(bundle_dir).resolve(strict=True)
    pointer_path = root / "current.json"
    manifest_path = root / "release.manifest.json"
    cat_path = root / "catalog" / "catalog.ddk.json"
    lock_path = root / "catalog" / "catalog.lock.json"
    for p in (pointer_path, manifest_path, cat_path, lock_path):
        if not p.is_file():
            raise SidecarError(f"Missing required sidecar bundle artifact: {p}")

    pointer_doc = json.loads(pointer_path.read_bytes())
    manifest_bytes = manifest_path.read_bytes()
    manifest_doc = json.loads(manifest_bytes)
    cat_doc = json.loads(cat_path.read_bytes())
    if pointer_doc.get("schema_version") != "ddk-remote-pointer-v1":
        raise SidecarError(f"Invalid pointer schema_version: {pointer_doc.get('schema_version')!r}")
    rm_pin = pointer_doc.get("release_manifest") or {}
    if sha256(manifest_bytes).hexdigest() != rm_pin.get("sha256"):
        raise SidecarError("release.manifest.json SHA-256 disagrees with current.json pin")
    if cat_doc.get("audience") != "public":
        raise SidecarError(f"catalog.ddk.json audience must be 'public', got {cat_doc.get('audience')!r}")

    valid_families = (
        pp.ALLOWED_PUBLIC_TABLE_NAMES,
        pp.ALLOWED_PUBLIC_TABLE_NAMES | pp.GOVERNMENT_NAMES,
        frozenset(pp.PUBLIC_TABLE_MAP),
    )
    hosted = {t.get("table_name") for t in manifest_doc.get("logical_tables", [])}
    if hosted not in valid_families:
        raise SidecarError("Unexpected public table family")
    allowed_aliases = {ALL_PUBLIC_CATALOG_META[t].alias for t in hosted | ALLOWED_PUBLIC_L1_TABLE_NAMES}
    seen_aliases = {str(d.get("alias") or "") for d in (cat_doc.get("datasets") or ())}
    if seen_aliases != allowed_aliases:
        raise SidecarError(
            f"catalog.ddk.json datasets {sorted(seen_aliases)} != expected public catalog datasets"
        )

    hosted_aliases = {PUBLIC_TABLE_META[t].alias for t in hosted}
    version_datasets = {str(v.get("dataset") or "") for v in (cat_doc.get("versions") or ())}
    if version_datasets != hosted_aliases:
        raise SidecarError(
            f"catalog.ddk.json versions {sorted(version_datasets)} != expected hosted public tables"
        )

    req_parquet_prefix = f"{public_base_url.rstrip('/')}/spicyentities/releases/"
    req_sidecar_url_prefix = f"{public_base_url.rstrip('/')}/{SIDECAR_PREFIX}/"
    avro_checked = 0
    for snap in pointer_doc.get("iceberg_snapshots") or ():
        tname = str(snap.get("table_name") or "")
        if _is_forbidden_table_name(tname) or tname not in hosted:
            raise SidecarError(f"Forbidden table in Iceberg snapshots: {tname!r}")
        rel_meta = f"iceberg/{tname}/metadata/{pointer_doc['release_id'][:16]}.metadata.json"
        meta_bytes = (root / rel_meta).read_bytes()
        if sha256(meta_bytes).hexdigest() != snap.get("metadata_sha256"):
            raise SidecarError(f"Iceberg metadata SHA-256 mismatch for {tname!r}")
        dp.inspect_iceberg_table_metadata(meta_bytes)
        meta_doc = json.loads(meta_bytes)
        meta_schemas = meta_doc.get("schemas")
        if not isinstance(meta_schemas, Sequence) or not meta_schemas or not isinstance(meta_schemas[0], Mapping):
            raise SidecarError(f"Iceberg table metadata.json for {tname!r} missing valid schemas[0]")
        expected_iceberg_schema = meta_schemas[0]
        valid_leaf_ids = set(_iceberg_schema_leaf_field_ids(expected_iceberg_schema))
        if not valid_leaf_ids:
            raise SidecarError(f"Iceberg table metadata.json for {tname!r} has no primitive leaf field IDs")
        nm_violations = _validate_iceberg_name_mapping(meta_doc, expected_iceberg_schema, table_name=tname)
        if nm_violations:
            raise SidecarError(nm_violations[0])
        rel_list = f"iceberg/{tname}/metadata/snap-{pointer_doc['release_id'][:16]}.avro"
        rel_man = f"iceberg/{tname}/metadata/manifest-{pointer_doc['release_id'][:16]}.avro"
        ml_url = str(snap.get("manifest_list") or "")
        expected_ml_suffix = f"/releases/{pointer_doc['release_id']}/{rel_list}"
        if not ml_url.startswith(req_sidecar_url_prefix) or not ml_url.endswith(expected_ml_suffix):
            raise SidecarError(f"Iceberg snapshot manifest_list URL {ml_url!r} is invalid for {tname!r}")
        expected_man_url = ml_url[: -len(rel_list)] + rel_man
        ml_bytes = (root / rel_list).read_bytes()
        ml_ocf = inspect_avro_ocf_header(ml_bytes)
        ml_schema_violations = _validate_iceberg_manifest_list_avro_schema(ml_ocf["schema"], table_name=tname)
        if ml_schema_violations:
            raise SidecarError(ml_schema_violations[0])
        ml_entries = decode_iceberg_manifest_list(ml_bytes)
        if len(ml_entries) != 1:
            raise SidecarError(f"Iceberg Avro manifest_list for {tname!r} has {len(ml_entries)} entries, expected 1")
        if ml_entries[0]["partition_spec_id"] != 0 or ml_entries[0]["partitions"] != []:
            raise SidecarError(
                f"Iceberg Avro manifest_list for {tname!r} must declare partition_spec_id=0 and partitions=[]"
            )
        if ml_entries[0]["manifest_path"] != expected_man_url:
            raise SidecarError(
                f"Iceberg Avro manifest_list for {tname!r} manifest_path "
                f"{ml_entries[0]['manifest_path']!r} != {expected_man_url!r}"
            )
        man_bytes = (root / rel_man).read_bytes()
        man_ocf = inspect_avro_ocf_header(man_bytes)
        man_schema_violations = _validate_iceberg_manifest_avro_schema(man_ocf["schema"], table_name=tname)
        if man_schema_violations:
            raise SidecarError(man_schema_violations[0])
        man_schema_raw = man_ocf["metadata"].get("schema")
        if not isinstance(man_schema_raw, str) or not man_schema_raw.strip():
            raise SidecarError(f"Iceberg Avro manifest for {tname!r} is missing required OCF 'schema' metadata")
        try:
            man_iceberg_schema = json.loads(man_schema_raw)
        except ValueError as exc:
            raise SidecarError(f"Iceberg Avro manifest for {tname!r} has invalid OCF 'schema' JSON: {exc}") from exc
        if man_iceberg_schema != expected_iceberg_schema:
            raise SidecarError(f"Iceberg Avro manifest schema for {tname!r} disagrees with table metadata.json schema")
        entries = decode_iceberg_manifest_data_files(man_bytes)
        if len(entries) != 1 or not entries[0]["file_path"].startswith(req_parquet_prefix):
            raise SidecarError(f"Iceberg Avro manifest for {tname!r} points outside {req_parquet_prefix!r}")
        for metric_name in ("column_sizes", "value_counts", "null_value_counts"):
            metric_map = entries[0].get(metric_name)
            if isinstance(metric_map, Mapping):
                bad_fids = sorted(set(metric_map) - valid_leaf_ids)
                if bad_fids:
                    raise SidecarError(
                        f"Iceberg Avro manifest {metric_name} for {tname!r} contains non-leaf field ID(s): {bad_fids}"
                    )
        if ml_entries[0]["manifest_length"] != len(man_bytes):
            raise SidecarError(
                f"Iceberg Avro manifest_list for {tname!r} manifest_length "
                f"{ml_entries[0]['manifest_length']} != manifest-{pointer_doc['release_id'][:16]}.avro ({len(man_bytes)} bytes)"
            )
        avro_checked += 2

    return {
        "verified": True,
        "release_id": pointer_doc["release_id"],
        "tables": len(hosted_aliases),
        "catalog_datasets": len(seen_aliases),
        "upstream_l1_sources": len(PUBLIC_L1_SOURCE_META),
        "iceberg_snapshots": len(pointer_doc.get("iceberg_snapshots") or ()),
        "iceberg_avro_checked": avro_checked,
    }


def verify_live_sidecar(
    *,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    sidecar_prefix: str = SIDECAR_PREFIX,
    bucket: str = DEFAULT_BUCKET,
    fetcher: AnonymousPublicFetcher | None = None,
    expected_release_id: str | None = None,
    user_agent: str = SIDECAR_USER_AGENT,
    timeout: float = 30.0,
    allow_insecure_http: bool = False,
) -> dict[str, Any]:
    """Independently verify live anonymous HTTPS readback of pointer, manifest, catalog, and Iceberg v2 artifacts."""
    clean_base = validate_public_base_url(public_base_url, allow_insecure_http=allow_insecure_http)
    clean_prefix = validate_sidecar_prefix(sidecar_prefix)
    active_fetcher = fetcher or AnonymousPublicFetcher(
        clean_base,
        user_agent=user_agent,
        timeout=timeout,
        allow_insecure_http=allow_insecure_http,
    )
    destination = make_sidecar_destination(
        bucket=bucket,
        sidecar_prefix=clean_prefix,
        public_base_url=clean_base,
        allow_insecure_http=allow_insecure_http,
    )
    readback = dp.verify_http_consumer_readback(
        active_fetcher,
        destination,
        expected_release_id=expected_release_id,
        verify_member_bytes=False,
        allow_insecure_http=allow_insecure_http,
        user_agent=active_fetcher.user_agent,
        timeout=timeout,
    )

    # Privacy & Iceberg Avro manifest_list verification over live anonymous HTTPS
    manifest_doc = readback["manifest"]
    cat_art = next(
        (a for a in (manifest_doc.get("catalog_artifacts") or ()) if a.get("name") == "catalog.ddk.json"),
        None,
    )
    if cat_art is None:
        raise SidecarError("Live release.manifest.json missing catalog.ddk.json artifact")
    cat_raw, _ = active_fetcher(cat_art["remote_key"])
    cat_doc = json.loads(cat_raw)
    if cat_doc.get("audience") != "public":
        raise SidecarError(f"Live catalog.ddk.json audience is {cat_doc.get('audience')!r}, expected 'public'")

    valid_families = (
        pp.ALLOWED_PUBLIC_TABLE_NAMES,
        pp.ALLOWED_PUBLIC_TABLE_NAMES | pp.GOVERNMENT_NAMES,
        frozenset(pp.PUBLIC_TABLE_MAP),
    )
    hosted = {t.get("table_name") for t in manifest_doc.get("logical_tables", [])}
    if hosted not in valid_families:
        raise SidecarError("Unexpected public table family")
    allowed_aliases = {ALL_PUBLIC_CATALOG_META[t].alias for t in hosted | ALLOWED_PUBLIC_L1_TABLE_NAMES}
    hosted_aliases = {PUBLIC_TABLE_META[t].alias for t in hosted}
    live_aliases = {str(d.get("alias") or "") for d in (cat_doc.get("datasets") or ())}
    if live_aliases != allowed_aliases:
        raise SidecarError(f"Live catalog.ddk.json datasets {sorted(live_aliases)} != public catalog datasets")
    live_version_datasets = {str(v.get("dataset") or "") for v in (cat_doc.get("versions") or ())}
    if live_version_datasets != hosted_aliases:
        raise SidecarError(f"Live catalog.ddk.json versions {sorted(live_version_datasets)} != hosted public tables")

    req_parquet_prefix = f"{clean_base}/spicyentities/releases/"
    req_release_prefix = f"{clean_base}/{clean_prefix}/releases/{readback['release_id']}/"
    manifest_lists_verified = 0
    manifests_verified = 0
    for snap in manifest_doc.get("iceberg_snapshots") or ():
        tname = str(snap.get("table_name") or "")
        if _is_forbidden_table_name(tname) or tname not in hosted:
            raise SidecarError(f"Live Iceberg snapshot contains forbidden table {tname!r}")

        meta_url = str(snap.get("metadata_location") or "")
        if not meta_url.startswith(req_release_prefix):
            raise SidecarError(f"Live Iceberg metadata_location {meta_url!r} outside {req_release_prefix!r}")
        meta_bytes, _ = active_fetcher.fetch_url(meta_url)
        if sha256(meta_bytes).hexdigest() != snap.get("metadata_sha256"):
            raise SidecarError(f"Live Iceberg metadata SHA-256 mismatch for {tname!r}")
        dp.inspect_iceberg_table_metadata(meta_bytes)
        meta_doc = json.loads(meta_bytes)
        meta_schemas = meta_doc.get("schemas")
        if not isinstance(meta_schemas, Sequence) or not meta_schemas or not isinstance(meta_schemas[0], Mapping):
            raise SidecarError(f"Live Iceberg table metadata.json for {tname!r} missing valid schemas[0]")
        expected_iceberg_schema = meta_schemas[0]
        valid_leaf_ids = set(_iceberg_schema_leaf_field_ids(expected_iceberg_schema))
        if not valid_leaf_ids:
            raise SidecarError(f"Live Iceberg table metadata.json for {tname!r} has no primitive leaf field IDs")
        nm_violations = _validate_iceberg_name_mapping(meta_doc, expected_iceberg_schema, table_name=tname)
        if nm_violations:
            raise SidecarError(nm_violations[0])

        ml_url = str(snap.get("manifest_list") or "")
        if not ml_url.startswith(req_release_prefix):
            raise SidecarError(f"Live Iceberg manifest_list URL {ml_url!r} outside {req_release_prefix!r}")
        ml_bytes, _ = active_fetcher.fetch_url(ml_url)
        ml_ocf = inspect_avro_ocf_header(ml_bytes)
        ml_schema_violations = _validate_iceberg_manifest_list_avro_schema(ml_ocf["schema"], table_name=tname)
        if ml_schema_violations:
            raise SidecarError(ml_schema_violations[0])
        ml_entries = decode_iceberg_manifest_list(ml_bytes)
        if len(ml_entries) != 1:
            raise SidecarError(f"Live Iceberg manifest_list for {tname!r} has {len(ml_entries)} entries, expected 1")
        if ml_entries[0]["partition_spec_id"] != 0 or ml_entries[0]["partitions"] != []:
            raise SidecarError(
                f"Live Iceberg manifest_list for {tname!r} must declare partition_spec_id=0 and partitions=[]"
            )
        man_url = ml_entries[0]["manifest_path"]
        if not man_url.startswith(req_release_prefix):
            raise SidecarError(f"Live Iceberg manifest_path {man_url!r} outside {req_release_prefix!r}")
        manifest_lists_verified += 1

        man_bytes, _ = active_fetcher.fetch_url(man_url)
        if len(man_bytes) != ml_entries[0]["manifest_length"]:
            raise SidecarError(
                f"Live Iceberg manifest for {tname!r} length {len(man_bytes)} != manifest_list manifest_length "
                f"{ml_entries[0]['manifest_length']}"
            )
        man_ocf = inspect_avro_ocf_header(man_bytes)
        man_schema_violations = _validate_iceberg_manifest_avro_schema(man_ocf["schema"], table_name=tname)
        if man_schema_violations:
            raise SidecarError(man_schema_violations[0])
        man_schema_raw = man_ocf["metadata"].get("schema")
        if not isinstance(man_schema_raw, str) or not man_schema_raw.strip():
            raise SidecarError(f"Live Iceberg Avro manifest for {tname!r} is missing required OCF 'schema' metadata")
        try:
            man_iceberg_schema = json.loads(man_schema_raw)
        except ValueError as exc:
            raise SidecarError(
                f"Live Iceberg Avro manifest for {tname!r} has invalid OCF 'schema' JSON: {exc}"
            ) from exc
        if man_iceberg_schema != expected_iceberg_schema:
            raise SidecarError(
                f"Live Iceberg Avro manifest schema for {tname!r} disagrees with table metadata.json schema"
            )
        entries = decode_iceberg_manifest_data_files(man_bytes)
        if len(entries) != 1 or not entries[0]["file_path"].startswith(req_parquet_prefix):
            raise SidecarError(f"Live Iceberg Avro manifest for {tname!r} points outside {req_parquet_prefix!r}")
        if entries[0].get("file_format") != "PARQUET":
            raise SidecarError(
                f"Live Iceberg Avro manifest for {tname!r} has file_format={entries[0].get('file_format')!r}"
            )
        for metric_name in ("column_sizes", "value_counts", "null_value_counts"):
            metric_map = entries[0].get(metric_name)
            if isinstance(metric_map, Mapping):
                bad_fids = sorted(set(metric_map) - valid_leaf_ids)
                if bad_fids:
                    raise SidecarError(
                        f"Live Iceberg Avro manifest {metric_name} for {tname!r} contains non-leaf field ID(s): {bad_fids}"
                    )
        manifests_verified += 1
    for lt in manifest_doc.get("logical_tables") or ():
        for m in lt.get("members") or ():
            if not str(m.get("url") or "").startswith(req_parquet_prefix):
                raise SidecarError(f"Live member URL {m.get('url')!r} outside {req_parquet_prefix!r}")

    return {
        "verified": True,
        "release_id": readback["release_id"],
        "pointer_key": destination.pointer_key,
        "pointer_url": f"{clean_base}/{destination.pointer_key}",
        "tables": len(hosted_aliases),
        "catalog_datasets": len(live_aliases),
        "upstream_l1_sources": len(PUBLIC_L1_SOURCE_META),
        "verified_iceberg_snapshots": len(readback["verified_iceberg_snapshots"]),
        "verified_manifest_lists": manifest_lists_verified,
        "verified_manifests": manifests_verified,
        "verified_members": len(readback["verified_members"]),
        "public_bytes_read": readback["public_bytes_read"],
    }


def _json_safe(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (set, frozenset)):
        return sorted(_json_safe(item) for item in value)
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, Path):
        return str(value)
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.ddk_sidecar",
        description="Build, verify, and publish SpicyEntities zero-copy DDK remote catalog sidecar.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_source_args(p: argparse.ArgumentParser) -> None:
        p.add_argument("--publication-manifest", type=Path, help="Path to local publication.v1.json")
        p.add_argument("--public-dir", type=Path, help="Path to local exported public directory holding publication.v1.json")
        p.add_argument("--catalog-dir", type=Path, help="Optional compiled catalog directory to export publishable-only tables before building sidecar")
        p.add_argument("--data-dir", type=Path, help="Optional companion data directory for --catalog-dir")
        p.add_argument("--publication-url", default=DEFAULT_PUBLICATION_URL, help="Live HTTPS URL to publication.v1.json")
        p.add_argument("--public-base-url", default=DEFAULT_PUBLIC_BASE_URL, help="Public HTTPS origin (default: https://data.spicygov.ai)")
        p.add_argument("--sidecar-prefix", default=SIDECAR_PREFIX, help=f"Isolated R2 sidecar prefix (default: {SIDECAR_PREFIX})")
        p.add_argument("--bucket", default=os.environ.get("R2_BUCKET_NAME") or DEFAULT_BUCKET, help="R2 bucket name")
        p.add_argument("--observed-at", default=None, help="Optional ISO-8601 UTC timestamp override")
        p.add_argument("--user-agent", default=SIDECAR_USER_AGENT, help="Explicit HTTP User-Agent")
        p.add_argument("--docspec", type=Path, default=None, help="Optional native DocSpec executable for recipe SQL gating")
        p.add_argument("--allow-insecure-http", action="store_true", help="Permit loopback http:// URLs for local tests only")

    bld = sub.add_parser("build", help="Build and audit a local zero-copy DDK sidecar bundle")
    _add_source_args(bld)
    bld.add_argument("--output-dir", type=Path, required=True, help="Output directory for sidecar bundle (catalog/, current.json, release.manifest.json, iceberg/)")

    ver = sub.add_parser("verify", help="Verify either a local sidecar bundle directory or live HTTPS readback")
    ver_mode = ver.add_mutually_exclusive_group(required=True)
    ver_mode.add_argument("--bundle-dir", type=Path, help="Local sidecar bundle directory to verify")
    ver_mode.add_argument("--live", action="store_true", help="Verify live anonymous HTTPS readback")
    ver.add_argument("--public-base-url", default=DEFAULT_PUBLIC_BASE_URL)
    ver.add_argument("--sidecar-prefix", default=SIDECAR_PREFIX)
    ver.add_argument("--bucket", default=os.environ.get("R2_BUCKET_NAME") or DEFAULT_BUCKET)
    ver.add_argument("--expected-release-id", default=None)
    ver.add_argument("--user-agent", default=SIDECAR_USER_AGENT)
    ver.add_argument("--allow-insecure-http", action="store_true")

    pub = sub.add_parser("publish", help="Dry-run or publish zero-copy DDK sidecar atomically to R2")
    _add_source_args(pub)
    pub.add_argument("--endpoint", default=os.environ.get("R2_ENDPOINT"), help="R2 S3 endpoint URL (or R2_ENDPOINT env)")
    pub.add_argument("--bundle-dir", type=Path, default=None, help="Optional directory to persist built bundle files")
    pub.add_argument("--expect-prior-release-id", default="auto", help="CAS prior release: 'auto', 'none', or 64-hex release_id")
    pub.add_argument("--dry-run", action="store_true", help="Verify schema parity, privacy, and upload plan without writing to R2")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command in {"build", "publish"} and getattr(args, "catalog_dir", None) is not None:
            with tempfile.TemporaryDirectory(prefix="spicyentities-sidecar-export-") as stage_export:
                stage_dir = Path(stage_export)
                pp.export_public_release(
                    args.catalog_dir,
                    stage_dir,
                    data_dir=args.data_dir,
                    base_url=f"{args.public_base_url.rstrip('/')}/spicyentities",
                )
                return _run_with_public_dir(args, parser, public_dir=stage_dir)
        return _run_with_public_dir(args, parser, public_dir=getattr(args, "public_dir", None))
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


def _run_with_public_dir(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
    *,
    public_dir: Path | None,
) -> int:
    if args.command == "build":
        out_root = args.output_dir.resolve()
        publication = load_publication_manifest(
            publication_manifest=args.publication_manifest,
            public_dir=public_dir,
            publication_url=args.publication_url,
            public_base_url=args.public_base_url,
            user_agent=args.user_agent,
            allow_insecure_http=args.allow_insecure_http,
        )
        sidecar = build_sidecar_bundle(
            publication,
            output_dir=out_root / "catalog",
            bundle_dir=out_root,
            bucket=args.bucket,
            sidecar_prefix=args.sidecar_prefix,
            observed_at=args.observed_at,
            user_agent=args.user_agent,
            allow_insecure_http=args.allow_insecure_http,
            docspec=args.docspec,
        )
        result: dict[str, Any] = {
            "status": "built",
            "output_dir": str(out_root),
            "release_id": sidecar.bundle.release_id,
            "source_release_id": publication.release_id,
            "lock_sha256": sidecar.bundle.lock_sha256,
            "catalog_sha256": sidecar.bundle.catalog_sha256,
            "tables": len(publication.tables),
            "iceberg_snapshots": len(sidecar.bundle.iceberg_snapshots),
            "iceberg_avro_artifacts": len(sidecar.iceberg_avro_artifacts),
            "schema_parity_passed": len(sidecar.bundle.schema_parity),
        }
    elif args.command == "verify":
        if args.bundle_dir is not None:
            result = verify_local_bundle(args.bundle_dir, public_base_url=args.public_base_url)
        else:
            result = verify_live_sidecar(
                public_base_url=args.public_base_url,
                sidecar_prefix=args.sidecar_prefix,
                bucket=args.bucket,
                expected_release_id=args.expected_release_id,
                user_agent=args.user_agent,
                allow_insecure_http=args.allow_insecure_http,
            )
    else:
        validate_sidecar_prefix(args.sidecar_prefix)
        if args.dry_run:
            result = dry_run_sidecar(
                publication_manifest=args.publication_manifest,
                public_dir=public_dir,
                publication_url=args.publication_url,
                public_base_url=args.public_base_url,
                sidecar_prefix=args.sidecar_prefix,
                bucket=args.bucket,
                bundle_dir=args.bundle_dir,
                expected_prior_release_id=args.expect_prior_release_id,
                observed_at=args.observed_at,
                user_agent=args.user_agent,
                allow_insecure_http=args.allow_insecure_http,
                docspec=args.docspec,
            )
        else:
            if not args.endpoint:
                parser.error("publish requires --endpoint or R2_ENDPOINT (unless --dry-run)")
            client = pp.make_r2_client(args.endpoint)
            storage = SidecarStorageAdapter(
                client,
                bucket=args.bucket,
                sidecar_prefix=args.sidecar_prefix,
            )
            result = publish_sidecar(
                storage=storage,
                publication_manifest=args.publication_manifest,
                public_dir=public_dir,
                publication_url=args.publication_url,
                public_base_url=args.public_base_url,
                sidecar_prefix=args.sidecar_prefix,
                bucket=args.bucket,
                bundle_dir=args.bundle_dir,
                expected_prior_release_id=args.expect_prior_release_id,
                observed_at=args.observed_at,
                user_agent=args.user_agent,
                allow_insecure_http=args.allow_insecure_http,
                docspec=args.docspec,
            )

    sys.stdout.write(json.dumps(_json_safe(result), indent=2, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
