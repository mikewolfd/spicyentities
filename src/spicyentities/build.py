"""Emit the DDK declarations and build the illustrative SpicyEntities release.

RefSpec docs/decisions.md REF-082 places the entity catalog here, outside
RefSpec: this repository consumes refspec as an installed package (shared
identifier definitions, registry pins) and binds
consumers through a compiled, digest-pinned catalog directory.
"""

from __future__ import annotations

import argparse
import fcntl
import gc
import importlib
import json
import os
import re
import shutil
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from functools import lru_cache
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol
from urllib.parse import unquote, urlsplit
from uuid import uuid4

from refspec.registry.uei_cage_identifiers import SAM_ENTITY_3M_PUBLIC_PIN, parse_sam_entity_public_response
from refspec.spicyentities.definitions import definition_path

from spicyentities._seed_data import (
    _layer_definitions,
    _seed_rows_by_dataset as _full_seed_rows_by_dataset,
    _seed_source_payloads,
    seed_claims,
)
from spicyentities._tree import write_tree
from spicyentities.agencies import (
    BRIDGES_MEMBER,
    COMPONENTS_MEMBER,
    FISCAL_CODES_MEMBER,
    LCNAF_MEMBER,
    AgencyView,
    history_bytes,
    load_agency_history,
    load_agency_view,
    seed_agencies,
)
from spicyentities.bundles import OWNER_FILES, Pins, load_pins
from spicyentities.discovery import (
    DISCOVERY_EXTENSION,
    PROFILE_RECIPE_IDS,
    DatasetDiscoveryMeta,
    build_discovery,
)
from spicyentities.fixtures import (
    FIXTURE_AGENCY_IDS,
    FIXTURE_SOURCE_SYSTEM,
    FIXTURE_WITNESS_EXPECTED,
    build_fixture_ledger,
    cached_agency_view,
    fixture_seed_rows,
    fixture_source_bytes,
)
from spicyentities.precision import precision_gate
from spicyentities.spine_brake import check_spine_churn
from spicyentities.guards import DISCRIMINATED_SOURCES, SYSTEM_SOURCES, anchor_recovery_systems, witness_guards
from spicyentities import irs_roster
from spicyentities.ledger import LEDGER_PATH, Ledger, load_ledger
from spicyentities.paths import CATALOG_PROJECT_PATH, DATAMAP_ROOT, FIXTURES_DIR, REPO_ROOT

load_fixture_ledger = build_fixture_ledger


def _seed_rows_by_dataset(
    sha_by_system: Mapping[str, str],
    agencies: Sequence[Mapping[str, Any]],
    sam_row: dict[str, Any],
    ledger: Ledger,
    pins: Pins | None = None,
    *,
    agency_view: AgencyView | None = None,
    fixture_only: bool = False,
    as_of: str | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Every seed dataset's rows: full Phase 2 bundles by default, or compact synthetic fixtures when `fixture_only=True`."""
    effective_as_of = SEED_PARAMETERS["as_of"] if as_of is None else as_of
    if fixture_only:
        from spicyentities.government import TABLES
        rows = fixture_seed_rows(sha_by_system, agencies, sam_row, ledger, as_of=effective_as_of)
        rows.update({alias: [] for alias in TABLES})
        return rows
    return _full_seed_rows_by_dataset(
        sha_by_system, agencies, sam_row, ledger, load_pins() if pins is None else pins,
        agency_view=agency_view, as_of=effective_as_of,
    )

CATALOG_URN = "urn:spicyentities:catalog"
PROJECT_URN = "urn:spicyentities"
CATALOG_VERSION = "0.1.0"
MATERIALIZED_RECIPE_IDS: frozenset[str] = frozenset({
    f"{PROJECT_URN}:recipe:normalized-entity-names",
    f"{PROJECT_URN}:recipe:person-crosswalk",
    f"{PROJECT_URN}:recipe:organization-crosswalk",
    f"{PROJECT_URN}:recipe:entity-resolution",
    f"{PROJECT_URN}:recipe:relationship-episodes",
    f"{PROJECT_URN}:recipe:projected-relationships",
    f"{PROJECT_URN}:recipe:witness-appearance-decisions",
})
# seed-v2 named different agency and committee identities than seed-v1; seed-v3
# reads agencies from RefSpec's Agency Registry View 1.5 instead of a roster extract;
# seed-v4 replaces name-slug entity IDs with opaque ledger-issued IDs, moves identity
# joins to entity-identifiers, adds judgements, redirects, labels, lifecycle events,
# publication tiers, the HCFA-to-CMS rename and a same-name clinician; seed-v5 retains
# the agency events file as an original, dates answers by as_of, answers split and
# withdrawn IDs with no current entity, and carries the prior release's judgements;
# seed-v6 dates CMS's regulations.gov code from its tenure start (2001-06-29);
# seed-v7 lands the Phase 2 acquisition bundles (ss-kssi): real people and schools
# beside the constructed fixtures, the bundle claims and the review queue; seed-v8
# lands the P4 organizations (SAM UEIs, FEC committees, GLEIF-mapped SEC filers and
# FDIC banks) column-wise, the IRS 527 EIN attribute table, and makes the
# constructed fixtures internal; seed-v9 lands P2's 19 hand-verified wrong-person
# DIME rid/ICPSR pairs as negative judgements, so the merge guard protects them;
# seed-v10 adds standing relationships (linked/entity-relationships, the mention
# records and the answers projection; plans/relationships.md RL0) and retires the
# person-organization-affiliations table and organizations.connected_sponsor_org_id,
# whose content becomes edges (no consumer binds either); seed-v11 lands RL1, the
# FEC-declared candidate/committee relationships and connected-organization mentions
# from the digest-pinned spicy-regs tables, with exact-unique-name proposals queued;
# seed-v12 lands RL2, LDA representation and employment (registrant -> client,
# lobbyist -> registrant, lobbyist -> client spans) and affiliated/foreign mentions;
# seed-v13 lands RL3, committee seats of the 113th-119th Congresses (bioguide ->
# congress.gov systemCode mention, one episode per Congress); seed-v14 reads RefSpec's
# Agency Registry View 1.6 (REF-083) and lands all 473 Federal Register agencies instead of 9,
# with the view's successions (renames, merges, splits, transfers; the MMA merger held), its
# bridged roster identifiers, FPDS codes of bridged Federal Hierarchy records, the 79 agency
# LCNAF links and the fiscal-code attribute table (plans/gov-bodies.md GB4); seed-v15 lands
# GOV-B's 817 congressional committees (one per congress.gov systemCode, era-dated labels,
# THOMAS and LCNAF identifiers) and 397 federal courts (CourtListener ids, PACER PCL ids, the
# 112 two-method FJC court labels), with the bundle's holds queued (plans/gov-bodies.md GB3);
# seed-v16 resolves the RL3 committee-seat mentions: one judgement per systemCode mention that
# names a landed committee, and the projection now resolves mention judgements against the
# full current index, not only the systems that sit on edges; seed-v17 lands RL4, SEC Forms
# 3/4/5 standing roles (director_of, officer_of, ten_percent_owner_of) from the DERA insider data
# sets, minting the 6,292 unlanded issuer CIKs as sec organizations and the person owners as
# internal sec_person people; 'other'-flag roles and ambiguous owners are queued; seed-v18 applies the
# RL0 blind-review fix round (ss-wjng): the relationship bundle re-extracted from reads bound to the
# verified files (rl-extract@2), stated LDA terminations kept and their anomalies queued, cross-key
# principal-committee conflicts queued, name-normalize@2 for mention keys, committee title and rank
# kept apart, and three new guards (audience-rule, identifier grammar, relationship_id digest);
# seed-v19 is LAND-2 fix round 2: every agency carries its numeric FR id (federal_register_agency;
# IDs stay slug-anchored), committee labels keep each tenure (entity_labels.tenure joins the key),
# agency start dates come only from renames, insider people without affirmative evidence are
# reviewed, mention resolutions count once per entity in the projection, and SEC roles with no
# stated end stay current ten years past their last filing (assumed_open, owner E5); seed-v20
# lands RL5, USAspending ultimate parents (sam -> sam): recipient-profile and prime-transaction
# asserters, government children and same-name pairs held, source conflicts queued; seed-v21 is LAND-2 fix
# round 3: dotted corporate suffixes at the end of an insider's name are review markers (+10 reviewed, nothing
# minted), ended final committee tenures keep their dated row beside the canonical label, the owner memo is an
# adjudication file (no URL) in the sources of the versions it decides, and the assumed_open window is bounded
# at as_of; seed-v22 is LAND-2 fix round 4: the owner memo's acquisition row has no fetched_at (never fetched; its
# adjudication time is the observed date), assumed_open qualifies on the most recent filing on or before as_of,
# and the contract text says both (row content otherwise unchanged at the 2026-11-22 as_of); seed-v23 is LAND-3: the
# owner's E3 review-queue class rulings (queue-pass/SHEETS.md: queue rows carry disposition and ruling, LAPSED LEIs,
# name-match resolutions, LDA re-engagement episodes, 'other' insider roles, shared OPEIDs as attributes, the
# person-to-organization re-kind, LCNAF era headings, dual regulations.gov codes) and ss-scgs (the Heffernan owner
# verdict and its Voteview data-error note; the people-precision release gate); seed-v24 is witness S1
# (plans/witness-s1.md, ss-39zl): spicy-regs' identity_review import as source + queue rows (3,370 decisions replayed
# verbatim, source/identity-review-events; the pinned CT release's appearances and meetings they name; the
# ct_witness_appearance system; the owner-ratified pairs and the 553 quarantined pairs held in the queue until
# witness entities exist; answers/witness-appearance-decisions and its four guards); seed-v25 is GB7 (G2 owner round,
# OWNER-BATCH C, D, G2-Q1..Q3): RefSpec Agency Registry View 1.7 (REF-084) re-vendored by digest pin, so OTS splits to
# OCC/FDIC/FRS/CFPB and NCLIS and TDPOB end as transfers to IMLS and Treasury; RefSpec's pinned agency-history
# termination facts retire the Panama Canal Commission, USTTA and TA as inactive; BOEM/BSEE keep open identifiers and
# active status with dated merged events to MMA (owner D, no longer queued); NBS, ACTION and FHFB are absorptions, not
# renames (3 new IDs; 8 identifiers move off USGS, CNCS and FHFA); answers/entity-resolution gains
# current_successor_entity_ids, the dated succession walk (additive column) and its two guards; seed-v26 restores the
# two closed agency-succession-held queue rows GB7 dropped (closed rows stay as the settlement record;
# rulings.SETTLED_RECORDS, ruling e3-s14-succession-walk) and mints witnesses on demand (owner ruling 3, 2026-12-06):
# one internal person per ratified component of spicy-regs' accepted identity_review pairs (1,364, anchored on the
# lowest LDA lobbyist ID, holding 3,288 witness_keys and 1,408 lobbyist IDs), the 3,370 positives by
# owner:rule-ratification@2026-12-05, and their queue rows closed under owner-witness-ratified-minted; the 553
# quarantined pairs stay held (guard:witness-positive-is-ratified); seed-v27 lands RL5's follow-up children (ACQ-RL5
# followup-children, ss-wjng): recipient profiles for 3,905 of the 3,909 children RL5 excluded as unprofiled, built
# into ACQ-RL5/out-followup by the same builder as a second, non-seed profile source: +3,490 ultimate_parent episodes
# on 2,401 new keys (1,533 profile, 1,957 transaction), +3,180 held, +904 source-conflict queue rows ruled by their
# section 3 class (752 e3-s3-profile-current, 152 e3-s3-same-name-reconciler); no entity minted. ss-zu29 rides it:
# relationship-evidence anchors the seed locator grammar; seed-v28 is the post-review fix batch: the eight closed
# dual-code queue rows return under their View 1.6 ids and the eight View 1.7 re-keyed copies are withdrawn (ss-7jtp;
# rulings.SETTLED_RECORDS, WITHDRAWN_QUEUE_ROWS, guard:settled-queue-rows-preserved over the accepted release's queue);
# a ratified witness component over 60 nodes mints with a held witness-component-oversize flag row, refusing only over
# 150 (owner ruling 6, ss-37fx; none today, the largest is 54); the 3,370 witness positives re-grade E4 -> E5
# append-only (owner ruling 4: each E4 row retracted at 2026-12-06T12:00Z beside its E5 successor) and the ratified
# links publish under owner-witness-publication@2026-12-06 (1,201 people and their 2,652 E5 positives and answer rows;
# the 163 people a quarantined pair touches stay internal with their 718 positives; guard:witness-internal-only becomes
# guard:witness-publication-ratified-only); seed-v29 is the next-rebuild hardening and Option 1 Entity Profile UI batch:
# non-owner corroborations from later waves never mutate or displace already-recorded judgement rows (ss-96tv: frozen
# assertions record corroboration as appended L1 claims + landing.corroborations); Voteview members re-pinned additively
# to voteview@2026-12-06 (b474f38d..., ss-djo9: +1 icpsr 22573 + judgement on existing P1 legislator Mark Tedford
# T000493, Kevin Hern 119th Senate row corroborated without mutating his P1+P2 judgement, source-health baseline updated
# and .csv media type mapped); the people-precision release gate checks every active merge-bearing person stratum in the
# built release against est-v3 + pinned post-estimate audit evidence (WIT-AUDIT/AUDIT-20.md 20/20 on the 3,370 ratified
# witness links and VOTEVIEW-R2 1-row census), refusing uncovered strata, frame count drift, or a bound below 0.99
# (ss-i77f, blind review F4); r2_client() configures s3v4 signing and when_required checksums for Cloudflare R2
# compatibility; and Option 1 Entity Profile UI adds publisher-authored urn:ddk:publisher:discovery metadata (injected
# into the staged build project so tracked datamap/project.ddk.json stays free of build digests), 15 read-only profile
# and lookup SQL recipes (raising SEED_JOB_LIMITS memory_bytes to 2 GiB), and viewer/theme.json; seed-v30 integrates
# semantic verdict immutability on guard:judgement-history-preserved and retires OWNER_SUPERSEDED capture pins (ss-8pyl),
# promotes public federal organization registries (including SAM.gov registrants) and 16 institutional relationship types
# to publishable by default via guards.RELATIONSHIP_AUDIENCE_RULES and relationships.apply_relationship_audience_policy()
# while keeping private individuals, provisional sub-units, statutory walls, and constructed fixtures internal (ss-abet),
# adds compact synthetic fixture mode (--fixture-only) and fast SQL guard failcases (ss-7k65), version-controls Phase 2
# acquisition pipelines (ss-6q8w), and adds the publishable-only Parquet exporter, fail-closed auditor, and R2 publisher
# (ss-vwxj, ss-y27e); seed-v31 mints SEC reporting-owner organizations with a trust privacy split (sec_registrant
# publishable vs sec_reporting_trust internal, ss-q1o3), migrates linked/entity-matches onto REF-035 judgement
# references with grade-derived confidence and guard:match-judgement-references-valid (ss-4sa2), adds a fail-closed
# cross-release spine churn brake in build/refresh (ss-5flh), enforces single-snapshot I1 pins by signature and single
# agency_view load (ss-98gw), aligns the registrant cache to 1 slot and disambiguates owner-pair queue captures
# (ss-xkvv), rewrites organization_crosswalk, entity_resolution, and guard:identity-targets-resolve for memory safety
# (ss-ipw7), and declares duckdb/pyyaml deps while vectorizing the PyArrow audit in publish_public (N1/N4);
# seed-v32 (ss-szz0, Wave 2 Civic Person Resolution) bridges CourtListener people onto FJC Article III judges
# (3,710 E1 links) and SCDB justices onto SCOTUS judges (117 E1 links, with Charles Evans Hughes 63 end-dated so 75
# projects cleanly), mints 1,555 clean non-Article-III federal judges via BulkRows under the Daniel Anderl Judicial
# Security Wall while holding 118 elevated/duplicate/upstream candidates, recovers 522/553 quarantined witness pairs
# under person-identity-review/2 (50/50 blind audit, Robert A. Armitage 1-hop merge redirect), classifies 169/212
# sec-owner-kind reporting owners with strict fail-closed trust/family-vehicle/slash-person privacy, and projects
# courtlistener_person_id and scdb_justice_id on answers/person-crosswalk; seed-v33 (ss-uwj0, Wave 3 Civic Person
# Resolution) lands civilian U.S. Senate presidential nominations (Stream 3A: 6,196 net-new executive_official people,
# 1,453 FJC + 219 Bioguide + 78 non-A3 judge links, 3,126 intra-nomination links, 7,381 confirmed appointed_to edges),
# full registered Senate LDA lobbyists & revolving-door disclosures (Stream 3B: 76,962 net-new canonical lobbyist people,
# 7,909 corroborated + 1,622 full-middle dedupe links, 474 former-MoC Bioguide links, 23 1-hop merge redirects, 18,068
# former_official_of edges, 235 closed error names, 119 held ambiguous/cut rows), and link-only CT federal civilian
# official witnesses (Stream 3C: +0 new ledger IDs, 7,907 Bioguide + 369 FJC + 9,242 Senate nominee witness links across
# 10 newly blind-audited precision strata totaling 25 strata), pruning projected_relationships and organization_crosswalk
# for bounded DataFusion peak RAM and sealing Ledger Shard 11; seed-v34 (ss-si6u, Wave 4A-1 Civic Person Resolution)
# lands public FEC federal candidates under a hard 11-column PII allowlist and embedded-PII scrubber (49,078 net-new
# federal_candidate people via BulkRows, 51,808 memberships, 2,730 Splink + anti-chaining cross-campaign dedupe links,
# 37 seed-v33 spine links across 2 newly blind-audited precision strata totaling 27 strata, and 234 held/closed review
# queue rows), activating +42K newly publishable FEC candidate-committee projected_relationships against existing
# fec_committee organizations, adding fec_candidate to RECOVERY_OVERRIDES, and tightening guard:witness-positive-is-ratified
# with inline unratified-quarantine exclusion on official_j; seed-v35 (Wave 2A + Wave 2B Congressional Witness Expansion)
# lands link-only WITNESS-LINKS-V2 (6 strata: 91 Bioguide recovery + 257 former MoC + 1,744 nominee position + 52
# CourtListener + 4,494 LDA + 493 FEC candidate = 7,131 witness links, +0 ledger IDs, 313/313 blind audit) and
# corroborated WITNESS-PUBLIC-MINT (24,721 net-new Tier 2C public-official & Tier 2D repeat/bio hearing_witness people
# via BulkRows, 57,247 appearances, 32,526 intra-witness dedupe links across 2 blind-audited strata totaling 35 precision
# strata, L1 internal source/witness-public-mint-admissions backing fail-closed guard:witness-publication-ratified-only
# under owner-witness-publication@2026-12-08-v3, 6,091 held/closed review queue rows, sealing Ledger Shard 12);
# seed-v36 (Wave 3 Bio-Signal & Verified 3B-A Witness Expansion + seed-v35 blind-review P2 fixes) fixes
# guards.py wpm_admitted_people hearing_witness join and witness_public_mint.py skip_nulls=False clamping, and lands
# zero-PII WITNESS-BIO-EXPANSION: Slice 3A link-only bridges onto existing active publishable seed-v35 people (+92
# witness links across 5 100%-census audited strata: 36 contact HMAC + 28 domain/bar/ORCID + 28 3B-A career org,
# +0 ledger IDs) and Slice 3B corroborated witness minting (+509 net-new hearing_witness ledger IDs, +527
# ct_witness_appearance identifiers: 18 Louvain/Leiden bio-repeat clusters [36 appearances, 18 census-audited dedupe
# links] + 491 verified 3B-A disclosure witnesses backed by L1 witness-public-mint-admissions under
# owner-witness-publication@2026-12-08-v3), driving 3B-A witness join coverage from 50.3% to 99.8% across 41 audited
# merge-bearing precision strata (0 PII bytes, all 31 quarantine holds preserved); seed-v37 (Wave 4 WITNESS-ALL-PUBLIC-MINT
# + seed-v36 blind-review P2 fixes) tightens ct~ct bridge guard target eligibility in guards.py, tightens _BAR_NUMBER_RE
# against 19xx/20xx calendar years in witness_bio_expansion.py, updates guard strata descriptions across all 22 automated
# witness strata, and lands zero-PII WITNESS-ALL-PUBLIC-MINT: Pass 1 link-only attachments onto active publishable seed-v36
# people (+777 witness links across 4 audited strata: 715 ct~ct + 60 senate_nomination + 1 bioguide + 1 lda_lobbyist, +0
# ledger IDs), Pass 2 pure-Python Louvain/Leiden intra-witness deduplication (+565 tier_4_deduped_witness ledger IDs,
# 1,162 appearances, 597 audited dedupe links, 11 community/bridge cuts held), and Pass 3 clean single-hearing public mint
# (+45,372 tier_4_single_hearing_witness ledger IDs backed by L1 source/witness-public-mint-admissions under
# owner-witness-publication@2026-12-08-v3; 3,464 closed dirty/org/shifted/placeholder + 51 held ambiguous multi-target rows),
# driving active CT witness coverage to 96.66% of all active CT appearances (99.83% of clean human witnesses) across 46
# audited merge-bearing precision strata (0 PII bytes, all 31 quarantine holds preserved); seed-v38 (Wave 5
# WITNESS-CLEANUP-RECOVERY) consolidates 35 verified duplicate public-figure clusters via 53 1-hop merge redirects
# (122 audited merge links), resolves 51 previously held ambiguous multi-target appearances + WBE Phil Rigdon hold,
# and deterministically recovers clean human witnesses from upstream GPO MODS / Senate parsing artifacts (+340 Pass 1
# links onto post-merge active profiles, +71 Louvain/Leiden deduped clusters [206 appearances, 135 dedupe links],
# +776 recovered single-hearing public witness profiles = +1,322 active CT appearances and +847 net-new ledger IDs
# across 58 audited merge-bearing precision strata; 0 PII bytes, 0 org-as-person leaks, all 31 quarantine holds preserved);
# seed-v39 (Wave 6 WITNESS-FULL-CONSOLIDATION) consolidates 8,379 verified duplicate active hearing_witness profiles across
# 5,856 clusters via strictly 1-hop entity-redirects (10,664 audited E4 merge links across 4 disjoint methods: bioguide,
# external-anchor, context-corroborated, and rare-surname), and recovers +439 additional active CT appearances (+326 Pass 1
# links including 256 Senate nominations + 112 100%-audited net-new clean human witness profiles covering 113 appearances,
# 1 dedupe link, 5 held) across 78 audited merge-bearing precision strata (0 PII bytes, 0 2-hop redirects, 0.698% spine
# churn well below the 2.0% brake, all 31 open identity-review-quarantine holds preserved); seed-v40 (Wave 7
# WITNESS-ORG-CONSOLIDATION) consolidates remaining Cabinet/former-MoC/exact-context/typo duplicate witness profiles
# via strictly 1-hop entity-redirects (+0 new ledger IDs, 6 newly blind-audited precision strata totaling 84 strata,
# 0 2-hop redirects) and lands public standing testified_representing relationships linking active congressional
# witnesses directly onto canonical active publishable organizations (federal agencies, committees, courts, SAM/SEC
# entities, universities, banks, and ROR/FEC organizations; excluding former/retired/unconfirmed-nominee appearances;
# 0 PII bytes, all 31 open identity-review-quarantine holds preserved); seed-v41 (Wave 8 ORG-GRAPH-ENRICHMENT) lands
# zero-LLM, additive organization-graph enrichment (+0 new ledger IDs, 0.000% spine churn): incremental
# testified_representing edges (witness-org-link@v2: normalized 'the' federal aliases, verified federal sub-agency
# aliases, safe trailing ', City, ST' stripping, authoritative sec/ipeds/fdic/ror priority over duplicate SAM UEIs)
# and unresolved org_mention resolutions (org-mention-resolve@v1 across fec-connected-org, lda-affiliated-org,
# lda-foreign-entity, senate-nomination-office, and lda-covered-office), audited 150/150 on both strata with SAM DBA,
# nominee-Designate, union-rep, politician-surname, and foreign-suffix negative controls.
# seed-v42: source-reviewed witness redirects retain old IDs and do not imply testimony.
# seed-v43 (ss-c56x): source/irs-exempt-organizations-ref holds the complete pinned IRS EO BMF snapshot (was one
# constructed example) and gains zip_code, group_exemption_number, affiliation_code, snapshot_date and source_locator;
# +0 ledger IDs, no identifier, label or merge. The declared entity-identifiers-ein -> irs-exempt-organizations-ref
# relationship now resolves for existing catalog EIN identifiers present on the IRS roster (intended lookup; roster
# rows remain reference-only and never feed identifier provenance or merges).
# seed-v44 adds the private historical evidence index without changing entity ownership.
# seed-v45 adds reviewed registration and nonprofit identities and their source-backed labels.
# seed-v46 resolves the reviewed nonprofit cohort against incumbent registrations and own filings.
# seed-v47 preserves an incumbent noncommittee filer identified during the cross-registry check.
# seed-v48 distinguishes co-located organizations filing separate returns for the same periods.
# seed-v49 rechecks reviewed filer leads and confirms prior foreign owners.
# seed-v50 separates confirmed FEC noncommittee filings without changing IDs or audience.
# seed-v51 admits individually reviewed LDA links and preserves superseded public IDs.
# seed-v52 appends the current Voteview identifier to the person crosswalk.
# seed-v53 identifies government SAM registrations and reconciles the EAC headquarters.
# seed-v54 adds dated official service observations and their evidence.
# seed-v55 adds the reviewed election nonprofit registrations and EIN aliases.
# seed-v56 adds the CISA component in Agency Registry View 1.8.
# seed-v57 counts public affiliations from the resolved, dated relationship file.
# seed-v58 holds disputed hearing affiliations without removing source evidence.
# seed-v59 adds verified government units, code histories and dated boundaries.
# seed-v60 adds owner-approved IRS filers without attributing comment roles.
# seed-v61 holds revised hearing links until the source and owner agree.
# seed-v62 keeps prospective appointments and contradicted testimony links internal.
# seed-v63 disambiguates a school from a policy institute in hearing links.
# seed-v64 distinguishes the named party from an employer, place or short alias.
# seed-v65 qualifies additional status-only and joined-person listings.
# seed-v66 attaches the REF-089 agency identifiers to existing organizations.
# seed-v67 prevents placeholder hearing dates from establishing a year or current status
# and withholds organization links where House XML explicitly says the witness did not testify.
# seed-v68 fixes local redirected-audience elevation and same-origin conflict false positives,
# adds relationship_episodes, committee_member deduplication, multi-ID crosswalk arrays,
# pre-DocSpec entity_identifiers.audience holds, coverage_ledger.json, selective Parquet
# dictionaries with page indexes, origin CAS, and custody/history/ledger hardening.
# seed-v69 lands the 16 visually verified Wave 2 connectors (2A-2D) over frozen seed-v68
# plus ratified SEC_SECTION16_OFFICERS_DIRECTORS promotion, publication.v2 sharding, and CSR graph.
# seed-v71 lands the Moonshot GA release (all visually verified Wave 3 + Wave 4 connectors over
# frozen seed-v69, publication.v2 familyShards, alpha-ICON ultimate_controllers, and powerDiff).
# seed-v72 lands the unified Juice Batch 1+2 + Frontier 1 (SEC EDGAR 998K spine, 7-state 16.38M
# charters + name history + mergers, 6-state 5.66M lobbying, rebuilt OPM Plum/OR/TX fixes) +
# all 8 visually reviewed Wave C Dark-R2 DDK connectors with two-phase cross-connector orchestration.
# seed-v73 lands all 19 Wave 3 connectors (Waves 3A/3B/3C + enhanced EPA TRI/GHGRP .xlsb + Zenodo)
# over frozen seed-v72, Ring-2 regional charter offloading (IL/IA/LA/RI), default v2-only sharded
# publication (dropping legacy v1 monoliths and graph_nodes.node), R2 site-shards offloading,
# and zstd-compressed Ring-1 Resolver v2 packs. Senate appointments also end when a later nomination
# or the judge's service record shows the office was vacated (acquisitions/succession.py).
# seed-v74 ends the Senate appointments that seed-v73 carried over open from its base snapshot, lets a publisher's
# stated end close an appointment the base holds open, and calls appointments open or ended, not one-day events.
# A Plum Book appointment ends when OPM says the person left, not when a term was due to end, and keeps its subject.
# It also gives Canadian federal lobbying its own relationship types, and keeps the whole text of a conviction.
# seed-v75 recovers enforcement dates and separates undated listings from dated actions.
SEED_VERSION = "seed-v75"
# Pinned inputs that decide rows of a linked dataset without being any identifier's L1 record (R8).
DECIDING_INPUTS: dict[str, tuple[str, ...]] = {
    "linked/organization-history": ("zz-organization-history",),
    "linked/people": ("wit-ct-people", "cl-scdb-receipts", "nom-receipts", "lda-lobbyists-receipts",
                      "fec-candidates-receipts", "wit-public-mint-receipts", "wit-bio-exp-receipts",
                      "wit-all-mint-receipts", "wit-cleanup-receipts", "wit-cleanup-merge-redirects",
                      "wit-full-consol-receipts", "wit-full-consol-merge-redirects",
                      "wit-org-consol-receipts", "wit-org-consol-merge-redirects"),
    "linked/entity-labels": ("gb-committee-labels", "gb-court-fjc-labels"),
    "linked/entity-identifiers": ("p4-sam-entities", "sam-agency-review"),
    # F5: the owner memo decides the owner judgements, the UAB Medicine split and Delta Career Institute's
    # corrected organization row, and its deactivation event.
    "linked/entity-judgements": ("p4-sam-entities", "sam-agency-review",
                                 "gb-committee-era", "est-a-reverify", "rl-committee-cycles", "est-estimate-md",
                                 "wit-audit-20", "wit-audit-v2", "wit-ct-people", "cl-scdb-receipts",
                                 "nom-receipts", "nom-audit-intra", "nom-audit-fjc", "nom-audit-bio", "nom-audit-nona3",
                                 "lda-lobbyists-receipts", "lda-audit-corrob-high", "lda-audit-full-mid",
                                 "lda-audit-bio-moc", "lda-audit-alias", "ct-officials-receipts", "ct-officials-bio-audit",
                                 "ct-officials-fjc-audit", "ct-officials-nom-audit",
                                 "fec-candidates-receipts", "fec-candidates-dedupe-links",
                                 "fec-candidates-spine-links", "fec-candidates-dedupe-audit",
                                 "fec-candidates-spine-link-audit",
                                 "wl2-receipts", "wl2-bioguide-recovery", "wl2-former-moc-links",
                                 "wl2-nominee-position-links", "wl2-courtlistener-links", "wl2-lda-links",
                                 "wl2-fec-candidate-links", "wl2-bioguide-recovery-audit", "wl2-former-moc-audit",
                                 "wl2-nominee-position-audit", "wl2-courtlistener-audit", "wl2-lda-audit",
                                 "wl2-fec-candidate-audit",
                                 "wit-public-mint-receipts", "wit-public-mint-dedupe-links",
                                 "wit-public-mint-official-dedupe-audit", "wit-public-mint-repeat-dedupe-audit",
                                 "wit-bio-exp-receipts", "wit-bio-exp-contact-hmac-links",
                                 "wit-bio-exp-domain-bar-orcid-links", "wit-bio-exp-3ba-career-org-links",
                                 "wit-bio-exp-hmac-repeat-dedupe-links", "wit-bio-exp-contact-hmac-audit",
                                 "wit-bio-exp-domain-bar-orcid-ct-audit", "wit-bio-exp-domain-bar-orcid-lda-audit",
                                 "wit-bio-exp-3ba-career-org-ct-audit", "wit-bio-exp-3ba-career-org-lda-audit",
                                 "wit-bio-exp-hmac-repeat-dedupe-audit",
                                 "wit-all-mint-receipts", "wit-all-mint-existing-links", "wit-all-mint-dedupe-links",
                                 "wit-all-mint-link-existing-bio-audit", "wit-all-mint-link-existing-lda-audit",
                                 "wit-all-mint-link-existing-nom-audit", "wit-all-mint-link-existing-ct-audit",
                                 "wit-all-mint-dedupe-ct-audit", "wit-all-mint-single-hearing-audit",
                                 "wit-cleanup-receipts", "wit-cleanup-merge-links", "wit-cleanup-existing-links",
                                 "wit-cleanup-dedupe-links", "wit-cleanup-link-bio-audit", "wit-cleanup-link-cl-audit",
                                 "wit-cleanup-link-fec-audit", "wit-cleanup-link-lda-audit",
                                 "wit-cleanup-link-nom-audit", "wit-cleanup-link-ct-audit",
                                 "wit-cleanup-merge-ct-audit", "wit-cleanup-merge-fec-audit",
                                 "wit-cleanup-merge-lda-audit", "wit-cleanup-merge-nom-audit",
                                 "wit-cleanup-merge-lda-nom-audit", "wit-cleanup-dedupe-ct-audit",
                                 "wit-cleanup-single-hearing-audit",
                                 "wit-full-consol-receipts", "wit-full-consol-merge-links",
                                 "wit-full-consol-existing-links", "wit-full-consol-dedupe-links",
                                 "wit-full-consol-merge-bio-bio-ct-audit", "wit-full-consol-link-bio-ct-audit",
                                 "wit-full-consol-merge-ext-cl-ct-audit", "wit-full-consol-merge-ctx-ct-ct-audit",
                                 "wit-full-consol-dedupe-ct-ct-audit", "wit-full-consol-link-ct-ct-audit",
                                 "wit-full-consol-merge-rare-ct-ct-audit", "wit-full-consol-merge-ext-ct-fec-audit",
                                 "wit-full-consol-merge-ext-ct-fjc-audit", "wit-full-consol-link-ct-fjc-audit",
                                 "wit-full-consol-merge-ctx-ct-lda-audit", "wit-full-consol-merge-ext-ct-lda-audit",
                                 "wit-full-consol-link-ct-lda-audit", "wit-full-consol-merge-rare-ct-lda-audit",
                                 "wit-full-consol-merge-ext-ct-nom-audit", "wit-full-consol-link-ct-nom-audit",
                                 "wit-full-consol-merge-ext-fjc-lda-audit", "wit-full-consol-merge-ctx-lda-lda-audit",
                                 "wit-full-consol-merge-rare-lda-lda-audit", "wit-full-consol-merge-ext-lda-nom-audit",
                                 "wit-full-consol-single-hearing-audit",
                                 "wit-org-consol-receipts", "wit-org-consol-merge-links",
                                 "wit-org-consol-merge-bio-ct-audit", "wit-org-consol-merge-ctx-ct-ct-audit",
                                 "wit-org-consol-merge-cab-ct-fjc-audit", "wit-org-consol-merge-cab-ct-lda-audit",
                                 "wit-org-consol-merge-ctx-ct-lda-audit", "wit-org-consol-merge-cab-ct-nom-audit",
                                 "org-graph-enrich-receipts", "org-graph-enrich-org-mention-judgements",
                                 "org-graph-enrich-mentions-audit"),
    "linked/organizations": ("est-a-reverify", "p4-fec-master", "p4-fec-history", "p4-sam-entities", "sam-agency-review"),
    "linked/entity-lifecycle-events": ("p4-sam-entities", "sam-agency-review", "est-a-reverify",
                                       "wit-ct-people", "lda-lobbyists-receipts",
                                       "wit-cleanup-receipts", "wit-cleanup-merge-redirects",
                                       "wit-full-consol-receipts", "wit-full-consol-merge-redirects",
                                       "wit-org-consol-receipts", "wit-org-consol-merge-redirects"),
    "linked/entity-redirects": ("p4-sam-entities", "sam-agency-review", "wit-ct-people", "lda-lobbyists-receipts",
                                "wit-cleanup-receipts", "wit-cleanup-merge-redirects",
                                "wit-full-consol-receipts", "wit-full-consol-merge-redirects",
                                "wit-org-consol-receipts", "wit-org-consol-merge-redirects"),
    # E3 section 7's landing gate decides which UnitID reuse rows close.
    "linked/review-queue": ("land3-unitid-locations", "rl-committee-cycles", "est-estimate-md", "wit-ct-witnesses",
                            "wit-ct-witness-key-map", "wit-ct-manifest", "wit-ct-people", "cl-scdb-receipts",
                            "nom-receipts", "lda-lobbyists-receipts", "fec-candidates-receipts",
                            "wit-public-mint-receipts", "wit-bio-exp-receipts", "wit-all-mint-receipts",
                            "wit-cleanup-receipts", "wit-full-consol-receipts"),
    # Witness S1: the CT release decides each decision's witness_key status; the index and receipts tie the decisions
    # file to its spicy-regs generation.
    "source/identity-review-events": ("wit-ct-witnesses", "wit-ct-witness-key-map", "wit-ct-manifest",
                                      "wit-publication-index", "wit-receipts"),
    "source/ct-witness-appearances": ("wit-ct-manifest",),
    "source/ct-meetings": ("wit-ct-manifest",),
    "source/witness-public-mint-admissions": ("wit-public-mint-receipts", "wit-bio-exp-receipts",
                                              "wit-all-mint-receipts", "wit-cleanup-receipts",
                                              "wit-full-consol-receipts", "wit-ct-manifest"),
    "linked/entity-relationships": ("rl4-filing-edges", "rl4-receipts", "rl-receipts", "rl-publication-index",
                                    "rl5-receipts", "rl5-held", "rl5-endpoints", "rl5-summary",
                                    "nom-receipts", "nom-parsed", "lda-lobbyists-receipts",
                                    "wit-org-consol-receipts", "wit-org-consol-witness-org-edges",
                                    "wit-org-consol-edges-audit", "wit-ct-witnesses", "wit-ct-meetings",
                                    "witness-review-house-oath",
                                    "org-graph-enrich-receipts", "org-graph-enrich-witness-org-edges",
                                    "org-graph-enrich-edges-audit"),
}
# The view members retained as originals beside the organizations and events.
AGENCY_VIEW_SOURCES = {"federal_agency_bridges": BRIDGES_MEMBER, "federal_agency_fiscal_codes": FISCAL_CODES_MEMBER,
                       "federal_agency_lcnaf_links": LCNAF_MEMBER, "federal_agency_components": COMPONENTS_MEMBER}
# Prefix for release IDs that also identify exact version membership.
SEED_RELEASE_ID = f"urn:spicyentities:release:{SEED_VERSION}"
SEED_AUTHORITY = "urn:spicyentities"
SEED_OBSERVED_AT = "2026-11-22T00:00:00Z"
SEED_EVENT_CUTOFF_DATE = SEED_OBSERVED_AT[:10]
SEED_CAPTURE_DATE = SEED_OBSERVED_AT[:10]
# Recipe parameters the seed build binds: the release's effective date, event cutoff, and capture date.
SEED_PARAMETERS: dict[str, str] = {
    "as_of": SEED_OBSERVED_AT[:10],
    "event_cutoff_date": SEED_EVENT_CUTOFF_DATE,
    "capture_date": SEED_CAPTURE_DATE,
}

LAYERS: tuple[str, ...] = ("original", "source", "extracted", "linked", "answers")
REQUIRED_CHECKS: list[str] = ["core.documents", "core.references", "core.datasets", "core.policies"]

DEFAULT_DOCSPEC_LIMITS: dict[str, int] = {
    "compute_threads": 2,
    "memory_bytes": 256 << 20,
    "scratch_bytes": 64 << 20,
    "batch_rows": 8192,
    "max_batch_bytes": 8 << 20,
    "max_metadata_bytes": 4 << 20,
}
# Single-threaded limits avoid DataFusion repartitioning overhead on compact synthetic fixtures.
FIXTURE_DOCSPEC_LIMITS: dict[str, int] = {**DEFAULT_DOCSPEC_LIMITS, "compute_threads": 1}

# Definitions registered in spicyentities/project.ddk.json: exactly those a dataset
# column references. The other identifier systems' definitions govern through the
# installed refspec package (guards read multiplicity there; the landing checks
# grammar there) and are not copied, since no column of this catalog cites them.
CATALOG_USED_DEFINITIONS: tuple[str, ...] = (
    "bioguide-id",
    "cms-ccn",
    "cms-pac-id",
    "courtlistener-court-id",
    "courtlistener-person-id",
    "ct-witness-appearance-key",
    "dotgov-domain",
    "ein",
    "epa-frs-id",
    "epa-tri-facility-id",
    "fara-reg-id",
    "fcc-frn",
    "fdic-cert",
    "fec-candidate-id",
    "fec-committee-id",
    "fjc-nid",
    "gleif-ra-entity-id",
    "icpsr-id",
    "ipeds-unitid",
    "iso-bic",
    "iso-mic",
    "lda-client-id",
    "lda-lobbyist-id",
    "lda-registrant-id",
    "lei",
    "npi",
    "ocd-organization-id",
    "ocd-person-id",
    "ofac-uid",
    "opeid",
    "org-id",
    "person-id",
    "publisher-date-text",
    "regulations-gov-agency-code",
    "ror-id",
    "scdb-justice-id",
    "sec-adv-file-number",
    "sec-cik",
    "sec-crd-number",
    "senate-nomination-id",
    "state-charter-id",
    "uei",
    "wikidata-qid",
)


@dataclass(frozen=True, slots=True)
class SeedReleaseResult:
    """Local illustrative artifacts and exact version bindings."""

    catalog_dir: Path
    data_dir: Path
    lock_sha256: str
    catalog_sha256: str
    release_id: str
    bindings: Mapping[str, str]
    row_counts: Mapping[str, int]
    report: Mapping[str, Any]
    catalog_selector: Path | None = None
    data_selector: Path | None = None


class SeedCatalogBackend(Protocol):
    """Dependency-injection boundary for external DDK catalog & DocSpec execution."""

    def check_project(self, project_path: Path, *, permitted_roots: tuple[Path, ...]) -> Mapping[str, Any]: ...

    def load_project(self, project_path: Path, *, permitted_roots: tuple[Path, ...]) -> Any: ...

    def odcs_schema_to_pyarrow(self, schema: Mapping[str, Any], pa_module: Any) -> Any: ...

    def compile_quality_counters(self, schema: Mapping[str, Any], table_name: str) -> Mapping[str, Any]: ...

    def execute_job(
        self,
        docspec_bin: str,
        limits: Mapping[str, int],
        *,
        evidence_dir: Path,
        timeout: int,
        job_spec: Mapping[str, Any],
        input_digests: Mapping[str, str],
        spec_path: Path,
    ) -> Mapping[str, Any]: ...

    def build_catalog(
        self,
        project_path: Path,
        *,
        metadata: Path,
        metadata_adapter: str,
        required_groups: tuple[str, ...],
        exports: tuple[str, ...],
        output: Path,
        current_selection: tuple[str, str],
        permitted_roots: tuple[Path, ...],
        docspec: str,
        docspec_limits: Mapping[str, int],
        docspec_evidence_dir: Path,
    ) -> Mapping[str, Any]: ...

    def export_frozen_catalog_release(
        self,
        catalog_dir: Path,
        *,
        expected_lock_sha256: str,
        audience: str,
    ) -> Any: ...


# The v45 full build exhausted the 1 GiB DataFusion fair pool while grouping
# SEC insider relationships. DocSpec assigns half the budget to the pool.
# Dated source references in v54 exhausted the 1.5 GiB pool in per_asserter.
# Concurrent per-partition accumulators also exhausted a 3 GiB pool on
# repeated full builds. Wave 2 (seed-v69) expands entity_relationships 5.5x
# (to ~1.3M rows via LDA/SEC/SAM/FARA/USAspending/OFAC), exceeding the old
# 1 GiB scratch spill cap during relationship_episodes ordering; 4 GiB memory
# (2 GiB DataFusion fair pool) + 4 GiB ephemeral scratch keeps peak RSS < 2.5 GiB
# while spilling cleanly.
# Wave 4A (seed-v71) expands organizations 8.4x (1.26M -> 10.61M via state
# business charters) and entity_identifiers 6x (1.9M -> 11.38M). seed-v72 expands
# organizations further to 21.2M+ (7 states + 998K SEC EDGAR + Wave C),
# entity_identifiers to 23.4M+, entity_labels to 22.2M+, and entity_relationships
# to 12.0M+, requiring 24 GiB memory (12 GiB DataFusion fair pool for 22M-row
# HashJoin guards) + 48 GiB ephemeral scratch + 128 MiB metadata cap across the
# 5 sequential DocSpec materialization batches (entities, episodes, projections,
# person-crosswalk, org-crosswalk) at v73 scale.
SEED_JOB_LIMITS: dict[str, int] = {
    **DEFAULT_DOCSPEC_LIMITS,
    "compute_threads": 1,
    "memory_bytes": 24 << 30,
    "scratch_bytes": 48 << 30,
    "max_metadata_bytes": 128 << 20,
}
SEED_JOB_TIMEOUT = 2400


# The runtime the sibling catalogs (spicygov, spicycongress) also fall back to.
DOCSPEC_FALLBACK = (
    REPO_ROOT.parent / "artifacts/docspec-runtime/darwin-arm64"
    / "a634c76826ec7b0feaabc0ee8f98cf03c0e3a41634450c996312b8b8dc32ac95/docspec"
)


def resolve_docspec_binary(explicit: Path | str | None = None) -> str:
    """Resolve the DocSpec runtime executable from explicit argument, environment, or PATH."""
    if explicit is not None:
        candidates = [str(explicit)]
    else:
        candidates = [
            os.environ.get("DDK_DOCSPEC_BINARY", ""),
            os.environ.get("DDK_DOCSPEC_BIN", ""),
            os.environ.get("SPICYENTITIES_DOCSPEC_BIN", ""),
            shutil.which("docspec") or "",
            str(DOCSPEC_FALLBACK),
        ]
    for candidate in candidates:
        if candidate and Path(candidate).is_file() and os.access(candidate, os.X_OK):
            return str(Path(candidate).resolve(strict=True))
    if explicit is not None:
        raise FileNotFoundError(f"DocSpec executable is missing or not executable: {explicit}")
    raise FileNotFoundError(
        f"Set DDK_DOCSPEC_BINARY or SPICYENTITIES_DOCSPEC_BIN or pass docspec=... with the path to the executable (fallback {DOCSPEC_FALLBACK} is absent)."
    )


def read_seed_match_coverage(
    catalog_dir: Path | str, *, expected_lock_sha256: str, backend: SeedCatalogBackend,
) -> Mapping[str, str]:
    """Read match coverage from the manifest pinned by a local DDK catalog."""
    if not expected_lock_sha256:
        raise ValueError("Match coverage requires an external catalog lock SHA-256")
    captured = backend.export_frozen_catalog_release(
        Path(catalog_dir), expected_lock_sha256=expected_lock_sha256, audience="local",
    )
    if captured.catalog["id"] != CATALOG_URN:
        raise ValueError("Match coverage requires a SpicyEntities catalog")
    records = [version["record"] for version in captured.catalog["versions"]
               if version["dataset"] == "linked/entity-matches"]
    if len(records) != 1:
        raise ValueError("Match coverage requires one exact entity-matches version")
    record, = records
    uri = urlsplit(record["uri"])
    manifest = Path(unquote(uri.path))
    if (uri.scheme != "file" or uri.netloc or uri.query or uri.fragment
            or not manifest.is_absolute() or manifest.name != "seed-manifest.json"):
        raise ValueError("Match coverage requires a local seed-manifest.json record")
    body = manifest.read_bytes()
    if sha256(body).hexdigest() != record["sha256"]:
        raise ValueError("Seed manifest differs from its locked SHA-256")
    coverage = json.loads(body).get("matchCoverage")
    if not isinstance(coverage, dict) or any(
        not isinstance(status, str) or status not in {"complete", "illustrative", "uncovered"}
        for status in coverage.values()
    ):
        raise ValueError("Seed manifest has invalid matchCoverage")
    return coverage


def require_complete_match_coverage(coverage: Mapping[str, str], source_system: str) -> None:
    """Require complete match coverage before admitting a count for a source."""
    status = coverage.get(source_system, "uncovered")
    if status != "complete":
        raise ValueError(f"Match coverage for {source_system} is {status}; a verified count requires complete coverage")


def _json_bytes(payload: Any) -> bytes:
    return (json.dumps(payload, indent=2) + "\n").encode("utf-8")


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(_json_bytes(payload))


def _sam_entity() -> tuple[bytes, Any]:
    raw = (FIXTURES_DIR / "sam-entity-3m-public.json").read_bytes()
    return raw, parse_sam_entity_public_response(raw, pin=SAM_ENTITY_3M_PUBLIC_PIN)


def seed_entity_anchors(ledger_path: Path | None = None) -> list[tuple[str, str, str]]:
    """Anchors of seed entities that resolve to no issued ID, through their anchor or any identifier they held."""
    _, sam = _sam_entity()
    uei, = sam.ueis
    # One verified ledger decides both what the landing mints and what resolves (F2).
    ledger = load_ledger(ledger_path) if ledger_path else load_ledger()
    claims = seed_claims(seed_agencies(load_agency_view()), uei.identifier.value, uei.legal_business_name, ledger)
    _, missing = ledger.resolve(claims, recovery_systems=anchor_recovery_systems())
    return [(claim.kind, *claim.anchor) for claim in missing]


def write_catalog_declarations(root: Path | str = DATAMAP_ROOT) -> Path:
    """Deterministically emit `policy.ddk.json`, `project.ddk.json`, and all 5 layer subprojects.

    Definitions are copied byte for byte from the installed refspec package;
    recipe SQL is copied from this repository's datamap. RefSpec's civic
    vocabulary is not copied: no declaration here references it.
    """
    root_path = Path(root).absolute()
    layers_spec = _layer_definitions()
    outputs = {
        Path("definitions") / f"{stem}.json": definition_path(stem).read_bytes()
        for stem in CATALOG_USED_DEFINITIONS
    }
    outputs.update({
        Path(layer) / recipe["sql"]: (DATAMAP_ROOT / layer / recipe["sql"]).read_bytes()
        for layer, spec in layers_spec.items() for recipe in spec["recipes"]
    })
    catalog_meta_root = DATAMAP_ROOT / "catalog_meta"
    if catalog_meta_root.is_symlink():
        raise ValueError(f"Refusing symlink catalog_meta root: {catalog_meta_root}")
    if catalog_meta_root.is_dir():
        resolved_meta_root = catalog_meta_root.resolve(strict=True)
        for dirpath, dirnames, filenames in os.walk(catalog_meta_root, followlinks=False):
            dirnames.sort()
            filenames.sort()
            cur_dir = Path(dirpath)
            for dname in dirnames:
                dpath = cur_dir / dname
                if dpath.is_symlink():
                    raise ValueError(f"Refusing symlink directory inside catalog_meta: {dpath}")
            for fname in filenames:
                fpath = cur_dir / fname
                if fpath.is_symlink():
                    raise ValueError(f"Refusing symlink file inside catalog_meta: {fpath}")
                if not fpath.is_file():
                    raise ValueError(f"Refusing non-regular file inside catalog_meta: {fpath}")
                if not fpath.resolve(strict=True).is_relative_to(resolved_meta_root):
                    raise ValueError(f"catalog_meta file escapes root: {fpath}")
                outputs[fpath.relative_to(DATAMAP_ROOT)] = fpath.read_bytes()

    def plan_json(path: Path, payload: Any) -> None:
        outputs[path] = _json_bytes(payload)

    for layer, spec in layers_spec.items():
        ldir = Path(layer)
        contract_id = f"{PROJECT_URN}:{layer}"
        contract_file = spec["contract_file"]
        tables = spec["tables"]

        plan_json(
            ldir / contract_file,
            {
                "apiVersion": "v3.2.0",
                "kind": "DataContract",
                "id": contract_id,
                "version": CATALOG_VERSION,
                "name": spec["title"],
                "status": "active",
                "description": {"purpose": spec["purpose"]},
                "schema": [t["odcs"] for t in tables],
            },
        )

        prod_alias = f"{layer}-product"
        odps_payload: dict[str, Any] = {
            "apiVersion": "v1.1.0",
            "kind": "DataProduct",
            "id": f"{contract_id}:product",
            "version": CATALOG_VERSION,
            "name": spec["title"],
            "status": "active",
            "type": spec["product_type"],
            "description": {"purpose": spec["purpose"]},
            "outputPorts": [
                {"name": t["alias"], "contractId": contract_id, "version": CATALOG_VERSION}
                for t in tables
            ],
        }
        if spec["input_ports"]:
            odps_payload["inputPorts"] = [
                {"name": port_name, "contractId": port_cid, "version": CATALOG_VERSION}
                for port_name, port_cid, _ in spec["input_ports"]
            ]
        plan_json(ldir / "product.odps.json", odps_payload)

        artifacts: dict[str, Any] = {
            prod_alias: {"kind": "product", "path": "product.odps.json"},
        }
        ports: list[dict[str, Any]] = [
            {
                "product": prod_alias,
                "direction": "input",
                "port": port_name,
                "version": CATALOG_VERSION,
                "dataset": ds_ref,
            }
            for port_name, _, ds_ref in spec["input_ports"]
        ]
        for t in tables:
            artifacts[t["alias"]] = {
                "kind": "dataset",
                "path": contract_file,
                "object": t["odcs"]["id"],
                "catalogId": f"{PROJECT_URN}:dataset:{t['alias']}",
                "role": t["role"],
                "origin": t["origin"],
            }
            ports.append(
                {
                    "product": prod_alias,
                    "direction": "output",
                    "port": t["alias"],
                    "version": CATALOG_VERSION,
                    "dataset": t["alias"],
                }
            )

        catalog_section: dict[str, Any] = {
            "id": f"{CATALOG_URN}:{layer}",
            "ports": ports,
            "relationships": spec["relationships"],
        }
        if spec["recipes"]:
            catalog_section["recipes"] = spec["recipes"]

        plan_json(
            ldir / "project.ddk.json",
            {
                "specVersion": "0.1",
                "kind": "project",
                "id": f"{PROJECT_URN}:{layer}-project",
                "version": CATALOG_VERSION,
                "extensions": {"urn:spicy-regs:map": {"schemaVersion": 1, "layer": layer}},
                "artifacts": dict(sorted(artifacts.items())),
                "imports": {},
                "requiredChecks": REQUIRED_CHECKS,
                "catalog": catalog_section,
            },
        )

    plan_json(
        Path("policy.ddk.json"),
        {
            "specVersion": "0.1",
            "kind": "policy",
            "id": f"{PROJECT_URN}:policy",
            "version": CATALOG_VERSION,
            "rules": [
                {
                    "id": "spicyentities-five-layer-order",
                    "check": "layer-order",
                    "layers": [{"name": layer, "namespaces": [f"/{layer}"]} for layer in LAYERS],
                },
                {
                    "id": "spicyentities-status-vocabulary",
                    "check": "status-vocabulary",
                    "allowAbsent": False,
                },
                {
                    "id": "spicyentities-prose-no-decaying-facts",
                    "check": "prose-no-decaying-facts",
                },
            ],
        },
    )

    root_artifacts: dict[str, Any] = {
        "map-policy": {"kind": "policy", "path": "policy.ddk.json"},
    }
    for defn_stem in sorted(CATALOG_USED_DEFINITIONS):
        root_artifacts[defn_stem] = {"kind": "definition", "path": f"definitions/{defn_stem}.json"}

    project_file = Path("project.ddk.json")
    plan_json(
        project_file,
        {
            "specVersion": "0.1",
            "kind": "project",
            "id": f"{PROJECT_URN}:project",
            "version": CATALOG_VERSION,
            "extensions": {
                "urn:spicy-regs:map": {
                    "schemaVersion": 1,
                    "layers": list(LAYERS),
                }
            },
            "artifacts": root_artifacts,
            "imports": {layer: {"path": f"{layer}/project.ddk.json"} for layer in LAYERS},
            "requiredChecks": REQUIRED_CHECKS,
            "catalog": {"id": CATALOG_URN},
        },
    )
    write_tree(root_path, outputs)
    return root_path / project_file


def _resolve_without_symlinks(path: Path | str, *, strict: bool = False) -> Path:
    candidate = Path(path).absolute()
    if any(part.is_symlink() for part in (candidate, *candidate.parents)):
        raise ValueError(f"Path crosses a symlink: {candidate}")
    return candidate.resolve(strict=strict)


def _destination(path: Path | str) -> Path:
    candidate = Path(path).absolute()
    resolved = _resolve_without_symlinks(candidate.parent) / candidate.name
    if resolved == resolved.parent:
        raise ValueError(f"Output path is a filesystem root: {resolved}")
    return resolved


def _overlap(left: Path, right: Path) -> bool:
    return left.is_relative_to(right) or right.is_relative_to(left)


def _check_replacement(catalog_dir: Path, backing_dir: Path, selector: Path, *, overwrite: bool) -> bool:
    """Return whether a complete builder-owned pair is already selected."""
    outputs = ((catalog_dir, "catalog"), (backing_dir, "data"))
    if not overwrite:
        for target, _ in outputs:
            if target.exists() or target.is_symlink():
                raise FileExistsError(f"Output already exists (pass overwrite=True to replace): {target}")

    try:
        if not selector.exists() and not selector.is_symlink():
            for target, name in outputs:
                if target.is_symlink():
                    if target.readlink() != _output_link(target, selector, name):
                        raise ValueError(f"Unexpected output symlink at {target}")
                elif target.exists() and (not target.is_dir() or any(target.iterdir())):
                    raise ValueError(f"Output must be empty before first publication: {target}")
            return False

        for target, name in outputs:
            if not target.is_symlink() or target.readlink() != _output_link(target, selector, name):
                raise ValueError(f"Unexpected output symlink at {target}")
        generation = selector.resolve(strict=True)
        if (not selector.is_symlink() or generation.parent != selector.parent
                or selector.readlink() != Path(generation.name)):
            raise ValueError("Unexpected generation selector")
        catalog, backing = (_resolve_without_symlinks(generation / name, strict=True) for name in ("catalog", "data"))
        lock = _resolve_without_symlinks(catalog / "catalog.lock.json", strict=True)
        summary_path = _resolve_without_symlinks(backing / "release-summary.json", strict=True)
        summary = json.loads(summary_path.read_bytes())
        expected = {
            "catalogId": CATALOG_URN,
            "catalogDir": str(catalog_dir),
            "dataDir": str(backing_dir),
            "generationCatalogDir": str(catalog),
            "generationDataDir": str(backing),
            "lockSha256": sha256(lock.read_bytes()).hexdigest(),
        }
        if any(summary[key] != value for key, value in expected.items()):
            raise ValueError("Builder release summary differs from the selected pair")
    except (OSError, ValueError, KeyError, RuntimeError, TypeError) as exc:
        raise ValueError("Refusing to replace outputs without matching paired builder ownership") from exc
    return True


def _output_link(target: Path, selector: Path, name: str) -> Path:
    return Path(os.path.relpath(selector / name, start=target.parent))


@contextmanager
def _locked_output_parents(*targets: Path) -> Iterator[None]:
    # Serialize overlapping replacements without adding files to either output.
    with ExitStack() as stack:
        for parent in sorted({target.parent for target in targets}):
            parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(parent, os.O_RDONLY)
            stack.callback(os.close, fd)
            fcntl.flock(fd, fcntl.LOCK_EX)
        yield


def _select_generation(
    generation: Path, selector: Path, catalog_dir: Path, backing_dir: Path, *, replacing: bool,
) -> None:
    # Both public paths follow one pointer. Replacing it switches the pair in
    # one rename, while readers with resolved paths retain the previous pair.
    pointer = selector.with_name(f".{generation.name}.selecting")
    outputs = ((catalog_dir, "catalog"), (backing_dir, "data"))
    empty_dirs: dict[Path, int] = {}
    installed_links: dict[Path, Path] = {}
    try:
        if not replacing:
            for target, name in outputs:
                link = _output_link(target, selector, name)
                if target.is_symlink() and target.readlink() == link:
                    continue
                if target.is_dir() and not target.is_symlink():
                    mode = target.stat().st_mode & 0o7777
                    target.rmdir()
                    empty_dirs[target] = mode
                target.symlink_to(link, target_is_directory=True)
                installed_links[target] = link
        pointer.symlink_to(generation.name, target_is_directory=True)
        os.replace(pointer, selector)
    except BaseException:
        if not replacing and not selector.is_symlink():
            for target, link in installed_links.items():
                if target.is_symlink() and target.readlink() == link:
                    target.unlink()
            for target, mode in empty_dirs.items():
                if not target.exists():
                    target.mkdir()
                    target.chmod(mode)
        raise
    finally:
        pointer.unlink(missing_ok=True)


# Generations kept after a successful build (ss-9vzn: twelve unpruned generations
# had grown to 180 MB before the organization bulk): the newest few, so readers
# holding a resolved path keep it across a couple of rebuilds, plus whichever
# one the selector names.
GENERATIONS_KEPT = 3


def _prune_generations(generations: Path, selector: Path, *, keep: int = GENERATIONS_KEPT) -> list[Path]:
    """Delete builder generations beyond the newest `keep` and the selected one; return the deleted paths.

    Only real directories directly under `generations` count; the selector and
    any in-flight `.selecting` pointer are symlinks and are never touched.
    """
    selected = selector.resolve(strict=True) if selector.is_symlink() else None
    candidates = [path for path in generations.iterdir() if path.is_dir() and not path.is_symlink()]
    candidates.sort(key=lambda path: (path.stat().st_mtime_ns, path.name), reverse=True)
    pruned = [path for path in candidates[keep:] if path.resolve() != selected]
    for path in pruned:
        shutil.rmtree(path)
    return pruned


if TYPE_CHECKING:
    from spicyentities.history.catalog import RetainedIndex


@dataclass(frozen=True, slots=True)
class _PriorRelease:
    """The accepted release's judgements, review queue, and data dir, verified against its own lock; None bootstraps
    (a release that pinned no review queue gives an empty one)."""

    body: bytes | None
    lock_sha256: str | None
    version: str | None
    queue: bytes | None = None
    data_dir: Path | None = None
    retained_history: RetainedIndex | None = None


def _accepted_history(
    selector: Path, backend: SeedCatalogBackend, *, replacing: bool, first_release: bool,
    history_manifest: Path | None = None, retain_history_lock: str | None = None,
) -> _PriorRelease:
    """Read the accepted release's entity-judgements and review-queue bytes and check them against its pinned digests.

    A missing or changed file refuses; it never stands in as an empty history.
    """
    if replacing:
        accepted = selector.resolve(strict=True)
        lock_sha = json.loads((accepted / "data/release-summary.json").read_bytes())["lockSha256"]
        if retain_history_lock is not None and retain_history_lock != lock_sha:
            raise ValueError("Retained history lock differs from accepted release")
        frozen = backend.export_frozen_catalog_release(accepted / "catalog", expected_lock_sha256=lock_sha,
                                                       audience="local")

        def version_for(alias: str):
            versions = [version for version in frozen.catalog.get("versions", ()) if version["dataset"] == alias]
            if len(versions) > 1:
                raise ValueError(f"The accepted release pins several {alias} versions")
            if not versions:
                return None
            return versions[0]

        def pinned(alias: str, what: str) -> tuple[bytes, str] | None:
            version = version_for(alias)
            if version is None:
                return None
            reference = version["reference"]["value"]
            location = urlsplit(reference["location"])
            try:
                body = Path(unquote(location.path)).read_bytes()
            except OSError as exc:
                raise ValueError(f"The accepted release's {what} are missing: {reference['location']}") from exc
            if sha256(body).hexdigest() != reference["sha256"]:
                raise ValueError(f"The accepted release's {what} differ from the digest its lock pins")
            return body, version["id"]

        if (judgements := pinned("linked/entity-judgements", "judgements")) is not None:
            retained = None
            if history_manifest is None:
                acquisitions = pinned("original/acquisitions", "acquisition receipts")
                if retain_history_lock is not None:
                    from spicyentities.history.catalog import ALIAS, org_identity_digest, retain_index
                    version = version_for(ALIAS)
                    if version is None or acquisitions is None:
                        raise ValueError("No pinned organization history to retain")
                    prior_ei = pinned("linked/entity-identifiers", "entity identifiers")
                    prior_orgs = pinned("linked/organizations", "organizations")
                    prior_red = pinned("linked/entity-redirects", "entity redirects")
                    if prior_ei is None or prior_orgs is None or prior_red is None:
                        raise ValueError(
                            "Accepted release lacks pinned linked/entity-identifiers, linked/organizations, "
                            "or linked/entity-redirects required to verify --retain-history-lock"
                        )
                    prior_org_digest = org_identity_digest(prior_ei[0], prior_orgs[0], prior_red[0])
                    del prior_ei, prior_orgs, prior_red
                    retained = retain_index(
                        accepted / "data",
                        acquisitions[0],
                        version["reference"]["value"]["sha256"],
                        org_identity_sha256=prior_org_digest,
                    )
                elif acquisitions is not None:
                    from spicyentities.history.catalog import check_history_fallback
                    check_history_fallback(acquisitions[0])
            queue = pinned("linked/review-queue", "review-queue rows")
            return _PriorRelease(judgements[0], lock_sha, judgements[1], queue[0] if queue else None,
                                 accepted / "data", retained)
    if not first_release:
        raise ValueError("No accepted release carries judgement history; pass first_release=True "
                         "(--first-release) to bootstrap one")
    return _PriorRelease(None, None, None)


@dataclass(frozen=True, slots=True)
class _SeedRecipe:
    id: str
    sql: str
    inputs: Mapping[str, str]
    order_by: tuple[str, ...]
    parameters: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _CatalogRecipe:
    id: str
    sql: str
    inputs: Mapping[str, str]
    result_dataset: str


@dataclass(frozen=True, slots=True)
class _DatasetDeclaration:
    alias: str
    dataset_id: str
    contract_id: str
    contract_version: str
    object_id: str
    source_sha256: str


@dataclass(frozen=True, slots=True)
class _MaterializedSeed:
    release_id: str
    bindings: dict[str, str]
    representation_ids: dict[str, str]
    row_counts: dict[str, int]
    owner_record: dict[str, str]
    manifest_scope: str
    rows_by_alias: Mapping[str, Any]
    reviewed_on: str = SEED_OBSERVED_AT[:10]


def _dataset_declarations(inventory: Any) -> dict[str, _DatasetDeclaration]:
    declarations: dict[str, _DatasetDeclaration] = {}
    contract_cache: dict[Path, tuple[bytes, dict[str, Any]]] = {}
    for namespace, document in sorted(inventory.projects.items()):
        for name, registration in sorted(document.value.get("artifacts", {}).items()):
            if registration.get("kind") != "dataset":
                continue
            alias = f"{namespace}/{name}" if namespace else name
            contract_path = _resolve_without_symlinks(document.path.parent / registration["path"], strict=True)
            if contract_path not in contract_cache:
                raw = contract_path.read_bytes()
                contract_cache[contract_path] = (raw, json.loads(raw))
            raw, contract = contract_cache[contract_path]
            declarations[alias] = _DatasetDeclaration(
                alias=alias,
                dataset_id=registration["catalogId"],
                contract_id=contract["id"],
                contract_version=contract["version"],
                object_id=registration["object"],
                source_sha256=sha256(raw).hexdigest(),
            )
    return declarations


@lru_cache(maxsize=1)
def _expected_seed_tables() -> dict[str, dict[str, Any]]:
    return {
        f"{layer}/{table['alias']}": table
        for layer, spec in _layer_definitions().items()
        for table in spec["tables"]
    }


def _seed_recipes(
    inventory: Any, proj_root: Path, schemas: Mapping[str, tuple[dict[str, Any], Any]],
) -> tuple[dict[str, _SeedRecipe], dict[str, _CatalogRecipe]]:
    expected = _expected_seed_tables()
    if schemas.keys() != expected.keys():
        raise ValueError("Project datasets differ from the seed datasets")
    for alias, table in expected.items():
        if inventory.artifacts[alias].selected["properties"] != table["odcs"]["properties"]:
            raise ValueError(f"Project dataset schema differs from the seed schema: {alias}")

    derived = {alias for alias in expected if alias.split("/", 1)[0] in {"extracted", "answers"}}
    recipes: dict[str, _SeedRecipe] = {}
    catalog_recipes: dict[str, _CatalogRecipe] = {}
    bound_inputs: dict[str, str] = {}
    for namespace, document in sorted(inventory.projects.items()):
        for declaration in document.value.get("catalog", {}).get("recipes", ()):
            recipe_id = declaration["id"]
            if recipe_id in catalog_recipes:
                raise ValueError(f"Duplicate recipe ID in project: {recipe_id}")
            result = declaration.get("resultDataset")
            if result is None:
                raise ValueError(f"Seed recipe has no result dataset: {recipe_id}")
            alias = inventory.resolve(result, namespace, "dataset").alias
            sql_path = _resolve_without_symlinks(document.path.parent / declaration["sql"], strict=True)
            if not sql_path.is_relative_to(proj_root) or not sql_path.is_file():
                raise ValueError(f"Seed recipe SQL must be a file inside the project: {sql_path}")
            sql_text = sql_path.read_bytes().decode("utf-8")

            if recipe_id in MATERIALIZED_RECIPE_IDS:
                if alias not in derived or alias in recipes:
                    raise ValueError(f"Unexpected or duplicate seed recipe output: {alias}")
                inputs: dict[str, str] = {}
                for name, ref in declaration["inputs"].items():
                    if not isinstance(ref, str):
                        raise ValueError(f"Seed recipe requires a local dataset input: {ref}")
                    input_alias = inventory.resolve(ref, namespace, "dataset").alias
                    if input_alias not in schemas or (input_alias in derived and not (
                        (input_alias == "answers/relationship-episodes"
                         and alias == "answers/projected-relationships")
                        or (input_alias == "answers/projected-relationships"
                            and alias in {"answers/person-crosswalk", "answers/organization-crosswalk"})
                    )):
                        raise ValueError(f"Seed recipe requires a supplied input dataset: {input_alias}")
                    if bound_inputs.setdefault(name, input_alias) != input_alias:
                        raise ValueError(f"Seed recipes bind {name!r} to different inputs")
                    inputs[name] = input_alias

                columns = schemas[alias][0]["properties"]
                key = sorted((col["primaryKeyPosition"], col["name"]) for col in columns if col.get("primaryKey"))
                declared = tuple(sorted(declaration.get("parameters", {}).get("properties", {})))
                if not set(declared) <= set(SEED_PARAMETERS):
                    raise ValueError(f"Seed recipe {recipe_id} declares unsupported parameters {declared}")
                recipes[alias] = _SeedRecipe(recipe_id, sql_text, inputs, tuple(name for _, name in key), declared)
                catalog_recipes[recipe_id] = _CatalogRecipe(recipe_id, sql_text, inputs, alias)
            elif recipe_id in PROFILE_RECIPE_IDS:
                if alias not in schemas:
                    raise ValueError(f"Profile recipe targets unknown dataset: {alias}")
                inputs = {}
                for name, ref in declaration["inputs"].items():
                    if not isinstance(ref, str):
                        raise ValueError(f"Profile recipe requires a local dataset input: {ref}")
                    input_alias = inventory.resolve(ref, namespace, "dataset").alias
                    if input_alias not in schemas:
                        raise ValueError(f"Profile recipe requires a declared input dataset: {input_alias}")
                    inputs[name] = input_alias
                catalog_recipes[recipe_id] = _CatalogRecipe(recipe_id, sql_text, inputs, alias)
            else:
                raise ValueError(f"Unexpected recipe in seed project: {recipe_id}")

    if recipes.keys() != derived:
        raise ValueError(f"Missing seed recipes for {sorted(derived - recipes.keys())}")
    if not PROFILE_RECIPE_IDS <= catalog_recipes.keys():
        raise ValueError(f"Missing profile recipes: {sorted(PROFILE_RECIPE_IDS - catalog_recipes.keys())}")
    return recipes, catalog_recipes


def _load_connector_specs(connectors: Sequence[Any] | None) -> list[Any]:
    """Resolve ``ConnectorSpec`` instances or ``module[:attr]`` import strings."""
    from spicyentities.connector_spec import ConnectorSpec

    if not connectors:
        return []
    specs: list[Any] = []
    for item in connectors:
        if isinstance(item, ConnectorSpec):
            specs.append(item)
            continue
        if isinstance(item, str):
            raw = item.strip()
            if not raw:
                continue
            mod_name, sep, attr_name = raw.partition(":")
            mod = importlib.import_module(mod_name)
            if sep:
                if not attr_name:
                    raise ValueError(f"Empty connector attribute in spec: {item!r}")
                target = getattr(mod, attr_name)
                if callable(target) and not isinstance(target, ConnectorSpec):
                    target = target()
                candidates = [target] if isinstance(target, ConnectorSpec) else list(target)
            elif hasattr(mod, "CONNECTORS"):
                candidates = list(mod.CONNECTORS)
            elif hasattr(mod, "CONNECTOR"):
                candidates = [mod.CONNECTOR]
            elif hasattr(mod, "get_connectors") and callable(mod.get_connectors):
                candidates = list(mod.get_connectors())
            elif hasattr(mod, "build_connector") and callable(mod.build_connector):
                candidates = [mod.build_connector()]
            else:
                raise ValueError(
                    f"Connector module {mod_name!r} defines none of CONNECTORS, CONNECTOR, "
                    "get_connectors(), or build_connector()"
                )
            for candidate in candidates:
                if not isinstance(candidate, ConnectorSpec):
                    raise TypeError(
                        f"Connector {item!r} yielded {type(candidate).__name__}, expected ConnectorSpec"
                    )
                specs.append(candidate)
            continue
        raise TypeError(f"Expected ConnectorSpec or module[:attr] string, got {type(item).__name__}")
    return specs


def build_seed_release(
    output_dir: Path | str,
    *,
    backend: SeedCatalogBackend | None = None,
    data_dir: Path | str | None = None,
    docspec: Path | str | None = None,
    project_path: Path | str = CATALOG_PROJECT_PATH,
    overwrite: bool = False,
    first_release: bool = False,
    previous_output: Path | None = None,
    retain_history_lock: str | None = None,
    history_manifest: Path | None = None,
    history_sha256: str | None = None,
    fixture_only: bool = False,
    max_spine_churn_pct: float | None = None,
    base_snapshot: Path | str | None = None,
    connectors: Sequence[Any] | None = None,
    connector_input_pins: Mapping[str, Mapping[str, Any]] | None = None,
    promote_sec_section16: bool = False,
    include_enclave_sources: bool = False,
    ledger_path: Path | str | None = None,
    as_of: date | str | None = None,
    two_phase: bool = True,
    run_phase2_reconciliation: bool = False,
    phase_cache_dir: Path | str | None = None,
) -> SeedReleaseResult:
    """Build and validate an illustrative release before selecting its generation.

    Judgement history is checked against the accepted release this build
    replaces. When no accepted release carries judgements, the build refuses
    unless `first_release` bootstraps the history, which the release records.

    When ``base_snapshot`` is supplied, delegates L0/L1/L2/L3 assembly to
    ``spicyentities.base_snapshot.load_base_snapshot()`` and
    ``spicyentities.connector_engine.run_connectors()`` (preserving the
    snapshot's pinned ``prior/`` comparands) before running the DocSpec L4
    materialization batches and DDK catalog assembly.

    The result pins the catalog and data directories to this generation.
    The separate selectors follow the latest successful build. The data
    directory holds inputs, Parquet files, metadata, and execution evidence.
    Supply a backend to use DDK and DocSpec.
    """
    import pyarrow as pa

    if not isinstance(promote_sec_section16, bool):
        raise ValueError(
            f"promote_sec_section16 must be a bool, got {type(promote_sec_section16).__name__}"
        )
    if connectors and base_snapshot is None:
        raise ValueError("--connectors requires --base-snapshot")
    if as_of is not None and base_snapshot is None:
        raise ValueError("as_of override requires --base-snapshot")
    if phase_cache_dir is not None and base_snapshot is None:
        raise ValueError("phase_cache_dir requires --base-snapshot")
    if base_snapshot is not None and (
        fixture_only
        or previous_output is not None
        or retain_history_lock is not None
        or history_manifest is not None
        or history_sha256 is not None
    ):
        raise ValueError(
            "--base-snapshot cannot be combined with --fixture-only, --previous-output, "
            "--retain-history-lock, --history-manifest, or --history-sha256"
        )
    if retain_history_lock is not None and (
        previous_output is None or first_release or fixture_only or history_manifest is not None or history_sha256 is not None
    ):
        raise ValueError("Retaining history requires --previous-output and no new history or bootstrap inputs")
    proj_file = _resolve_without_symlinks(project_path, strict=True)
    proj_root = proj_file.parent
    input_roots = tuple(_resolve_without_symlinks(root, strict=True) for root in (DATAMAP_ROOT, FIXTURES_DIR))
    catalog_dir = _destination(output_dir)
    backing_dir = _destination(
        data_dir if data_dir is not None else catalog_dir.with_name(catalog_dir.name + "-data")
    )
    generations = catalog_dir.with_name(f".{catalog_dir.name}.generations")
    selector = generations / "current"
    outputs = (catalog_dir, backing_dir, generations)
    if any(_overlap(left, right) for index, left in enumerate(outputs) for right in outputs[index + 1:]):
        raise ValueError("Catalog, backing, and generation directories must not overlap")
    for target in outputs:
        if any(_overlap(target, root) for root in (proj_root, *input_roots)):
            raise ValueError(f"Output overlaps the catalog input tree: {target}")

    if backend is None:
        raise ValueError("Supply a SeedCatalogBackend to build the illustrative release")

    connector_specs = _load_connector_specs(connectors) if base_snapshot is not None else []
    _resolve_without_symlinks(generations)
    _check_replacement(catalog_dir, backing_dir, selector, overwrite=overwrite)
    docspec_bin = resolve_docspec_binary(docspec)
    core_report = backend.check_project(proj_file, permitted_roots=(proj_root,))
    if core_report["decision"] != "passed":
        failures = [check for check in core_report.get("checks", ()) if check["status"] == "failed"]
        raise ValueError(f"Project check failed for {proj_file}: {failures or core_report.get('operationalErrors')}")
    inventory = backend.load_project(proj_file, permitted_roots=(proj_root,))
    if inventory.projects[""].value.get("catalog", {}).get("id") != CATALOG_URN:
        raise ValueError(f"Seed project catalog.id must be {CATALOG_URN}")
    schemas_by_alias = {
        alias: (artifact.effective, backend.odcs_schema_to_pyarrow(artifact.effective, pa))
        for alias, artifact in sorted(inventory.artifacts.items())
        if artifact.kind == "dataset"
    }

    dataset_decls = _dataset_declarations(inventory)
    recipes, catalog_recipes = _seed_recipes(inventory, proj_root, schemas_by_alias)
    with _locked_output_parents(catalog_dir, backing_dir):
        _resolve_without_symlinks(generations)
        replacing = _check_replacement(catalog_dir, backing_dir, selector, overwrite=overwrite)
        # The previously accepted release's judgements and queue: the history guards compare against them.
        history_selector = selector
        if previous_output is not None:
            if replacing or first_release:
                raise ValueError("An explicit previous output requires a fresh destination and history checks")
            previous = _destination(previous_output)
            history_selector = previous.with_name(f".{previous.name}.generations") / "current"
            if not _check_replacement(previous, previous.with_name(previous.name + "-data"),
                                      history_selector, overwrite=True):
                raise ValueError("No accepted release at previous output")
        if base_snapshot is not None:
            # Base snapshots carry their own pinned prior/ comparands; never split comparands with another release.
            prior = _PriorRelease(None, None, None)
        else:
            prior = _accepted_history(
                history_selector,
                backend,
                replacing=replacing or previous_output is not None,
                first_release=first_release,
                history_manifest=history_manifest,
                retain_history_lock=retain_history_lock,
            )
        generation = generations / uuid4().hex
        generation.mkdir(parents=True)
        catalog, backing = generation / "catalog", generation / "data"
        try:
            snapshot_fixture_only = False
            if base_snapshot is not None:
                materialized, snapshot_fixture_only = _materialize_from_base_snapshot(
                    backing,
                    Path(base_snapshot),
                    connector_specs,
                    schemas_by_alias,
                    recipes,
                    backend,
                    docspec_bin,
                    connector_input_pins=connector_input_pins,
                    promote_sec_section16=promote_sec_section16,
                    include_enclave_sources=include_enclave_sources,
                    ledger_path=ledger_path,
                    as_of=as_of,
                    first_release=first_release,
                    two_phase=two_phase,
                    run_phase2_reconciliation=run_phase2_reconciliation,
                    phase_cache_dir=phase_cache_dir,
                )
            else:
                materialized = _materialize_seed(
                    backing, schemas_by_alias, recipes, backend, docspec_bin, prior=prior, fixture_only=fixture_only,
                    history_manifest=history_manifest, history_sha256=history_sha256,
                )
            effective_fixture_only = fixture_only or snapshot_fixture_only
            spine_churn = (
                check_spine_churn(prior.data_dir, backing, max_churn_pct=max_spine_churn_pct)
                if prior.data_dir is not None
                else {
                    "ok": True,
                    "passed": True,
                    "status": "skipped",
                    "reason": "base_snapshot" if base_snapshot is not None else "first_release",
                }
            )
            staged_project = backing / "project"
            shutil.copytree(proj_root, staged_project, symlinks=False)
            staged_proj_file = staged_project / proj_file.name
            discovery_metas = {
                alias: DatasetDiscoveryMeta(
                    alias=alias,
                    dataset_id=decl.dataset_id,
                    contract_id=decl.contract_id,
                    contract_version=decl.contract_version,
                    object_id=decl.object_id,
                    source_sha256=decl.source_sha256,
                    version_id=materialized.bindings[alias],
                    representation_id=materialized.representation_ids[alias],
                )
                for alias, decl in sorted(dataset_decls.items())
            }
            root_doc = json.loads(staged_proj_file.read_bytes())
            root_extensions = dict(root_doc.get("extensions") or {})
            root_extensions[DISCOVERY_EXTENSION] = build_discovery(
                discovery_metas,
                owner_record=materialized.owner_record,
                reviewed_on=materialized.reviewed_on,
                rows_by_alias=materialized.rows_by_alias,
                inclusion_scope=materialized.manifest_scope,
            )
            root_doc["extensions"] = root_extensions
            _write_json(staged_proj_file, root_doc)
            release_id = materialized.release_id
            bindings = materialized.bindings
            row_counts = materialized.row_counts
            # Release rows_by_alias (and any Arrow bulk tables / bundle caches) before DDK catalog assembly.
            del materialized
            _clear_bundle_bytes_cache()
            gc.collect()
            pa.default_memory_pool().release_unused()
            result = _finish_seed_release(
                catalog, backing, staged_proj_file, backend, docspec_bin,
                catalog_recipes, release_id, bindings, row_counts,
                docspec_limits=FIXTURE_DOCSPEC_LIMITS if effective_fixture_only else DEFAULT_DOCSPEC_LIMITS,
            )
            _write_json(
                backing / "release-summary.json",
                {
                    "catalogId": CATALOG_URN,
                    "illustrative": True,
                    **({"fixtureOnly": True} if effective_fixture_only else {}),
                    **({"baseSnapshot": True} if base_snapshot is not None else {}),
                    "catalogDir": str(catalog_dir),
                    "dataDir": str(backing_dir),
                    "generationCatalogDir": str(catalog),
                    "generationDataDir": str(backing),
                    "lockSha256": result.lock_sha256,
                    "catalogSha256": result.catalog_sha256,
                    "releaseId": result.release_id,
                    "bindings": bindings,
                    "rowCounts": dict(sorted(row_counts.items())),
                    "spineChurnBrake": spine_churn,
                },
            )
            _select_generation(generation, selector, catalog_dir, backing_dir, replacing=replacing)
            os.utime(generation)  # its mtime orders the generations by selection
            _prune_generations(generations, selector)
        except BaseException:
            if not selector.is_symlink() or selector.readlink() != Path(generation.name):
                shutil.rmtree(generation)
            raise
        return replace(result, catalog_selector=catalog_dir, data_selector=backing_dir)


def _check_seed_quality_counters(
    rules_by_alias: Mapping[str, Sequence[Mapping[str, Any]]], exec_res: Mapping[str, Any],
) -> None:
    result = exec_res.get("result")
    queries = exec_res.get("queries", ())
    if isinstance(result, Mapping):
        queries = result.get("queries", queries)
    results = {
        query["name"]: query.get("data")
        for query in queries if isinstance(query, Mapping) and isinstance(query.get("name"), str)
    } if isinstance(queries, (list, tuple)) else {}
    failures = []
    for alias, rules in rules_by_alias.items():
        for rule in rules:
            rule_id = rule["id"]
            data = results.get(rule["query"])
            if not isinstance(data, list) or len(data) != 1 or not isinstance(data[0], Mapping):
                failures.append(f"Quality counter {rule_id} for {alias} requires a single result row")
                continue
            row = data[0]
            column = rule["column"]
            if column is None and rule_id not in row and len(row) == 1:
                value = next(iter(row.values()))
            else:
                value = row.get(rule_id if column is None else column)
            expected = rule.get("mustBe", 0)
            if not isinstance(value, int) or isinstance(value, bool) or value != expected:
                failures.append(f"Quality counter {rule_id} for {alias} failed. Expected {expected}, got {value!r}")
    if failures:
        raise ValueError("; ".join(failures))


@dataclass(frozen=True, slots=True)
class _PinnedSourceFile:
    """Reference to an immutable digest-pinned file on disk staged without holding bytes in RAM."""

    path: Path
    sha256: str
    byte_size: int


def _stream_sha256_and_size(path: Path) -> tuple[str, int]:
    hasher = sha256()
    total = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            hasher.update(chunk)
            total += len(chunk)
    return hasher.hexdigest(), total


def _atomic_copy_verified(
    src: Path,
    dst: Path,
    *,
    expected_sha256: str,
    expected_size: int,
    mode: int,
    label: str,
) -> tuple[str, int]:
    staged = dst.with_name(f".{dst.name}.{uuid4().hex[:8]}.tmp")
    hasher = sha256()
    total = 0
    try:
        with src.open("rb") as reader, staged.open("wb") as writer:
            while chunk := reader.read(1 << 20):
                hasher.update(chunk)
                total += len(chunk)
                writer.write(chunk)
        actual_sha = hasher.hexdigest()
        if total != expected_size or actual_sha != expected_sha256:
            raise ValueError(f"Pinned source file {label} differs from its pin: {src}")
        os.chmod(staged, mode)
        os.replace(staged, dst)
        return actual_sha, total
    except BaseException:
        staged.unlink(missing_ok=True)
        raise


def _stage_pinned_source(pinned: _PinnedSourceFile, dst: Path, *, label: str) -> tuple[str, int]:
    """Stage an immutable pinned file into `dst` via EXDEV-safe read-only hardlink or verified atomic copy.

    Only sources that are already read-only (`(mode & 0o222) == 0`) are hardlinked, and `os.chmod` is never
    called on a shared hardlink inode (preventing shared-pin permission mutation, `st_ctime_ns` bumps, and
    verify-before-chmod TOCTOU). Writable sources are staged via an independent verified atomic copy whose
    dedicated inode is then marked read-only.
    """
    try:
        real_src = pinned.path.resolve(strict=True)
        src_stat = real_src.stat()
    except OSError as exc:
        raise ValueError(f"Pinned source file {label} is missing: {pinned.path}") from exc
    if not real_src.is_file():
        raise ValueError(f"Pinned source file {label} is not a regular file: {pinned.path}")

    # Strip write bits while preserving existing read-scope (e.g., 0o600 -> 0o400, 0o644 -> 0o444).
    ro_mode = ((src_stat.st_mode & 0o777) & ~0o222) or 0o444
    source_is_readonly = (src_stat.st_mode & 0o222) == 0

    if source_is_readonly:
        try:
            os.link(real_src, dst)
        except OSError:
            pass
        else:
            try:
                if (dst.stat().st_mode & 0o222) != 0:
                    dst.unlink(missing_ok=True)
                else:
                    actual_sha, actual_size = _stream_sha256_and_size(dst)
                    if actual_size != pinned.byte_size or actual_sha != pinned.sha256:
                        raise ValueError(f"Pinned source file {label} differs from its pin: {pinned.path}")
                    return actual_sha, actual_size
            except BaseException:
                dst.unlink(missing_ok=True)
                raise

    return _atomic_copy_verified(
        real_src,
        dst,
        expected_sha256=pinned.sha256,
        expected_size=pinned.byte_size,
        mode=ro_mode,
        label=label,
    )


def _clear_bundle_bytes_cache() -> None:
    """Safely release cached pinned bundle byte buffers from `spicyentities.bundles._BYTES`."""
    from spicyentities import bundles as _bundles

    cache = getattr(_bundles, "_BYTES", None)
    if isinstance(cache, dict):
        for slot in list(cache.values()):
            lock = getattr(slot, "_lock", None)
            slots = getattr(slot, "_slots", None)
            if lock is not None and isinstance(slots, dict):
                with lock:
                    slots.clear()
        cache.clear()


def _execute_docspec_batches(
    backing_dir: Path,
    tables_dir: Path,
    evidence_dir: Path,
    schemas_by_alias: Mapping[str, tuple[dict[str, Any], Any]],
    recipes: Mapping[str, _SeedRecipe],
    parquet_paths: dict[str, Path],
    input_digests: dict[str, str],
    prior_path: Path,
    prior_queue: Path,
    backend: SeedCatalogBackend,
    docspec_bin: str,
    *,
    fixture_only: bool,
    parameters: Mapping[str, str] = SEED_PARAMETERS,
) -> tuple[tuple[tuple[str, dict[str, _SeedRecipe]], ...], list[tuple[Path, datetime, datetime, list[str], list[str]]]]:
    """Run the 5 sequential DocSpec L2/L4 materialization batches and verify every ODCS quality counter."""
    from spicyentities.history.runner import digest as stream_digest

    episodes = {"answers/relationship-episodes"}
    projections = {"answers/projected-relationships"}
    person_crosswalk = {"answers/person-crosswalk"}
    org_crosswalk = {"answers/organization-crosswalk"}
    non_entity_aliases = episodes | projections | person_crosswalk | org_crosswalk
    batches: tuple[tuple[str, dict[str, _SeedRecipe]], ...] = (
        ("seed-materialize-entities", {a: r for a, r in recipes.items() if a not in non_entity_aliases}),
        ("seed-materialize-episodes", {a: r for a, r in recipes.items() if a in episodes}),
        ("seed-projections", {a: r for a, r in recipes.items() if a in projections}),
        ("seed-crosswalk-people", {a: r for a, r in recipes.items() if a in person_crosswalk}),
        ("seed-crosswalk-orgs", {a: r for a, r in recipes.items() if a in org_crosswalk}),
    )
    batch_dirs = {
        "seed-materialize-entities": ("scratch", "job"),
        "seed-materialize-episodes": ("episodes-scratch", "episodes-job"),
        "seed-projections": ("projection-scratch", "projection-job"),
        "seed-crosswalk-people": ("person-crosswalk-scratch", "person-crosswalk-job"),
        "seed-crosswalk-orgs": ("crosswalk-scratch", "crosswalk-job"),
    }
    runs: list[tuple[Path, datetime, datetime, list[str], list[str]]] = []
    for job_name, batch in batches:
        first = job_name == "seed-materialize-entities"
        job_inputs_map: dict[str, dict[str, str]] = {}
        job_steps: list[dict[str, Any]] = []
        job_outputs: list[dict[str, Any]] = []
        job_queries: list[dict[str, Any]] = []
        rules_by_alias: dict[str, Sequence[Mapping[str, Any]]] = {}
        input_aliases: set[str] = set()

        for ds_alias, recipe in batch.items():
            step_name = ds_alias.rsplit("/", 1)[1].replace("-", "_")
            for sql_table_name, input_alias in recipe.inputs.items():
                input_aliases.add(input_alias)
                job_inputs_map[sql_table_name] = {
                    "kind": "parquet",
                    "name": sql_table_name,
                    "path": str(parquet_paths[input_alias]),
                }
            out_pq = tables_dir / f"{ds_alias}.parquet"
            out_pq.parent.mkdir(parents=True, exist_ok=True)
            eff_odcs, _ = schemas_by_alias[ds_alias]
            if fixture_only and ds_alias == "answers/witness-appearance-decisions":
                eff_odcs = {
                    **eff_odcs,
                    "quality": witness_guards(
                        FIXTURE_WITNESS_EXPECTED["events"],
                        FIXTURE_WITNESS_EXPECTED["quarantined"],
                    ),
                }
            counters = backend.compile_quality_counters(eff_odcs, step_name)
            job_queries.extend(counters["queries"])
            rules_by_alias[ds_alias] = counters["rules"]
            job_steps.append({
                "name": step_name,
                "sql": recipe.sql,
                "materialize": False,
                **({"parameters": {name: parameters[name] for name in recipe.parameters}}
                   if recipe.parameters else {}),
            })
            sort_fields = (*recipe.order_by, "_seed_row_number")
            job_outputs.append(
                {
                    "name": step_name,
                    "path": str(out_pq),
                    "sql": f"SELECT *, ROW_NUMBER() OVER () AS _seed_row_number FROM {step_name}",
                    "settings": {
                        "profile": "whole",
                        "row_group_rows": 1 << 16,
                        "order_by": [{"field": col, "direction": "asc", "nulls": "nulls_last"} for col in sort_fields],
                        "columns": [p["name"] for p in eff_odcs["properties"]],
                        "dictionary_columns": [],
                        "delta_columns": [],
                        "key_column": None,
                        "created_by": "spicyentities",
                        "footer_limit": (1 << 20) if fixture_only else (32 << 20),
                    },
                }
            )
            parquet_paths[ds_alias] = out_pq

        if first:
            job_inputs_map["prior_entity_judgements"] = {
                "kind": "parquet",
                "name": "prior_entity_judgements",
                "path": str(prior_path),
            }
            job_inputs_map["prior_review_queue"] = {
                "kind": "parquet",
                "name": "prior_review_queue",
                "path": str(prior_queue),
            }

        scratch_name, evidence_name = batch_dirs[job_name]
        scratch = backing_dir / scratch_name
        scratch.mkdir()
        job_spec = {
            "id": f"urn:spicyentities:job:{job_name}",
            "scratch": str(scratch),
            "inputs": [job_inputs_map[k] for k in sorted(job_inputs_map)],
            "steps": job_steps,
            "outputs": job_outputs,
            "queries": job_queries,
        }
        spec_path = backing_dir / f"{job_name}.job.json"
        _write_json(spec_path, job_spec)

        bound_input_digests = {item["path"]: input_digests[item["path"]] for item in job_spec["inputs"]}
        run_started = datetime.now(UTC)
        exec_res = backend.execute_job(
            docspec_bin,
            FIXTURE_DOCSPEC_LIMITS if fixture_only else SEED_JOB_LIMITS,
            evidence_dir=evidence_dir / evidence_name,
            timeout=SEED_JOB_TIMEOUT,
            job_spec=job_spec,
            input_digests=bound_input_digests,
            spec_path=spec_path,
        )
        run_ended = datetime.now(UTC)
        if exec_res.get("status") != "succeeded":
            raise RuntimeError(f"DocSpec seed materialization failed: {exec_res}")
        _check_seed_quality_counters(rules_by_alias, exec_res)
        for alias in batch:
            path = parquet_paths[alias]
            input_digests[str(path)] = stream_digest(path)
        runs.append((spec_path, run_started, run_ended, sorted(input_aliases), sorted(batch)))
    return batches, runs


def _propagate_shared_connector_pins(
    connector_input_pins: Mapping[str, Mapping[str, Any]] | None,
) -> dict[str, dict[str, Any]] | None:
    """Propagate live GLEIF pins to ``sec-capital-markets`` (gleif_lei2/gleif_rr) & ``banks-fdic-lei-sam`` (gleif_lei2)."""
    if connector_input_pins is None:
        return None
    out: dict[str, dict[str, Any]] = {
        cname: dict(cmap) for cname, cmap in connector_input_pins.items()
    }
    gleif_pins = out.get("gleif_rr")
    if gleif_pins:
        for target_conn, shared_keys in (
            ("sec-capital-markets", ("gleif_lei2", "gleif_rr")),
            ("banks-fdic-lei-sam", ("gleif_lei2",)),
        ):
            for key in shared_keys:
                if key in gleif_pins and key not in out.get(target_conn, {}):
                    out.setdefault(target_conn, {})[key] = gleif_pins[key]
    return out


def _materialize_from_base_snapshot(
    backing_dir: Path,
    base_snapshot_dir: Path,
    connectors: Sequence[Any],
    schemas_by_alias: Mapping[str, tuple[dict[str, Any], Any]],
    recipes: Mapping[str, _SeedRecipe],
    backend: SeedCatalogBackend,
    docspec_bin: str,
    *,
    connector_input_pins: Mapping[str, Mapping[str, Any]] | None = None,
    promote_sec_section16: bool = False,
    include_enclave_sources: bool = False,
    ledger_path: Path | str | None = None,
    as_of: date | str | None = None,
    first_release: bool = False,
    two_phase: bool = True,
    run_phase2_reconciliation: bool = False,
    phase_cache_dir: Path | str | None = None,
) -> tuple[_MaterializedSeed, bool]:
    """Assemble L0/L1/L2/L3 from a frozen base snapshot + declarative connectors, then materialize L4 via DocSpec."""
    import duckdb
    import pyarrow.parquet as pq

    from spicyentities.base_snapshot import load_base_snapshot
    from spicyentities.connector_engine import EngineOptions, run_connectors
    from spicyentities.history.runner import digest as stream_digest

    base = load_base_snapshot(base_snapshot_dir)
    base_seed_manifest = json.loads(base.seed_manifest.read_bytes())
    is_fixture_snapshot = bool(base_seed_manifest.get("fixtureOnly"))
    base_as_of_str = base.manifest.as_of[:10]
    base_as_of_date = date.fromisoformat(base_as_of_str)
    if as_of is not None:
        if isinstance(as_of, datetime):
            raise TypeError(
                f"as_of must be a datetime.date or exact YYYY-MM-DD string, not datetime ({as_of!r})"
            )
        if isinstance(as_of, date):
            as_of_date = as_of
            as_of_str = as_of.isoformat()
        elif isinstance(as_of, str):
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", as_of):
                raise ValueError(
                    f"as_of string must be an exact YYYY-MM-DD ISO date without timestamps, got {as_of!r}"
                )
            as_of_date = date.fromisoformat(as_of)
            as_of_str = as_of_date.isoformat()
        else:
            raise TypeError(
                f"as_of must be a datetime.date or exact YYYY-MM-DD string, got {type(as_of).__name__}"
            )
        if as_of_date < base_as_of_date:
            raise ValueError(
                f"as_of ({as_of_str}) cannot be earlier than base snapshot as_of ({base_as_of_str})"
            )
    else:
        as_of_str = base_as_of_str
        as_of_date = base_as_of_date
    selection_observed_at = (
        f"{as_of_str}T00:00:00Z"
        if (as_of is not None or len(base.manifest.as_of) == 10)
        else base.manifest.as_of
    )
    base_prior_first = bool((base_seed_manifest.get("priorJudgements") or {}).get("firstRelease", False))
    prior_first_release = bool(first_release) or (
        base_prior_first and not base.manifest.prior_judgements.accepted_lock_sha256
    )
    parameters = {
        "as_of": as_of_str,
        "event_cutoff_date": base_as_of_str,
        "capture_date": as_of_str,
    }

    if ledger_path is not None:
        ledger_arg: Any = Path(ledger_path)
    elif is_fixture_snapshot:
        ledger_arg = load_fixture_ledger()
    else:
        ledger_arg = LEDGER_PATH

    backing_dir.mkdir(parents=True)
    evidence_dir = backing_dir / "evidence"
    evidence_dir.mkdir(parents=True)

    effective_connector_pins = _propagate_shared_connector_pins(connector_input_pins)
    engine_dir = backing_dir / "engine"
    engine_res = run_connectors(
        base,
        connectors,
        output_dir=engine_dir,
        ledger=ledger_arg,
        options=EngineOptions(
            as_of=as_of_date,
            include_enclave_sources=include_enclave_sources,
            run_precision_gate=not is_fixture_snapshot,
            two_phase=two_phase,
            run_phase2_reconciliation=run_phase2_reconciliation,
            connector_input_pins=effective_connector_pins,
            phase_cache_dir=phase_cache_dir,
        ),
    )

    tables_dir = backing_dir / "tables"
    prior_dir = backing_dir / "prior"
    os.replace(engine_res.tables_dir, tables_dir)
    os.replace(engine_dir / "prior", prior_dir)
    l1_holder_path = backing_dir / "provenance/l1_holder_index.parquet"
    l1_holder_path.parent.mkdir(parents=True, exist_ok=True)
    os.replace(engine_res.l1_holder_index_path, l1_holder_path)
    shutil.rmtree(engine_dir, ignore_errors=True)

    s16_promo_stats: dict[str, Any] | None = None
    if not isinstance(promote_sec_section16, bool):
        raise ValueError(
            f"promote_sec_section16 must be a bool, got {type(promote_sec_section16).__name__}"
        )
    if promote_sec_section16:
        from spicyentities.connectors.sec_s16 import promote_base_sec_section16

        s16_promo_stats = promote_base_sec_section16(tables_dir, as_of=as_of_date)

    appointment_end_stats: dict[str, int] | None = None
    if not is_fixture_snapshot:
        # A base snapshot keeps the rows of the build that landed them, so rules added since must be applied here.
        from spicyentities.acquisitions.nominations import end_base_appointments, load_nominations_bundle
        from spicyentities.acquisitions.official_tenures import judge_services

        pins = load_pins()
        nominations = load_nominations_bundle(pins)
        if nominations is None:
            raise ValueError("The pinned nominations bundle is required to end the base snapshot's appointments")
        appointment_end_stats = end_base_appointments(
            tables_dir / "linked/entity-relationships.parquet", nominations, judge_services(pins)
        )

    from spicyentities.connectors.canada_lobbying import retype_base_canada_lobbying

    canada_type_stats = retype_base_canada_lobbying(tables_dir / "linked/entity-relationships.parquet")

    parquet_paths: dict[str, Path] = {}
    input_digests: dict[str, str] = {}
    row_counts: dict[str, int] = {}
    tables_root_resolved = tables_dir.resolve()
    for alias in sorted(base.tables):
        pq_path = tables_dir / f"{alias}.parquet"
        if alias in recipes:
            # Derived tables frozen in BASE_LAYERS (e.g. extracted/normalized-entity-names)
            # are regenerated fresh by DocSpec, which refuses pre-existing output paths.
            if pq_path.is_symlink():
                raise ValueError(f"Refusing to unlink symlinked derived table path: {pq_path}")
            if pq_path.exists():
                resolved_pq = pq_path.resolve()
                if not resolved_pq.is_relative_to(tables_root_resolved):
                    raise ValueError(f"Derived table path escapes tables_dir: {pq_path}")
                pq_path.unlink()
            continue
        parquet_paths[alias] = pq_path
        input_digests[str(pq_path)] = stream_digest(pq_path)
        row_counts[alias] = pq.read_metadata(pq_path).num_rows

    prior_path = prior_dir / "entity-judgements.parquet"
    prior_queue = prior_dir / "review-queue.parquet"
    input_digests[str(prior_path)] = stream_digest(prior_path)
    input_digests[str(prior_queue)] = stream_digest(prior_queue)

    batches, runs = _execute_docspec_batches(
        backing_dir,
        tables_dir,
        evidence_dir,
        schemas_by_alias,
        recipes,
        parquet_paths,
        input_digests,
        prior_path,
        prior_queue,
        backend,
        docspec_bin,
        fixture_only=is_fixture_snapshot,
        parameters=parameters,
    )

    for ds_alias in recipes:
        row_counts[ds_alias] = pq.read_metadata(parquet_paths[ds_alias]).num_rows

    table_digests = {
        alias: input_digests.get(str(path)) or stream_digest(path)
        for alias, path in sorted(parquet_paths.items())
    }
    bindings = {
        alias: f"{PROJECT_URN}:version:{alias.replace('/', ':')}:{digest[:16]}"
        for alias, digest in table_digests.items()
    }
    members = sorted(bindings.values())
    membership = {
        "seedRevision": SEED_VERSION,
        "membershipSha256": sha256(_json_bytes(members)).hexdigest(),
    }
    release_id = f"{SEED_RELEASE_ID}:{membership['membershipSha256'][:12]}"

    # Compute matchCoverage from merged linked/entity-matches + source_specs.
    con = duckdb.connect(":memory:")
    try:
        match_systems = {
            row[0]
            for row in con.execute(
                "SELECT DISTINCT source_system FROM read_parquet(?)",
                [str(parquet_paths["linked/entity-matches"])],
            ).fetchall()
            if row[0] is not None
        }
    finally:
        con.close()
    source_systems = {
        spec["system"]
        for spec in engine_res.source_specs
        if isinstance(spec.get("system"), str)
    } | {"regulations_gov_comment", "regulations_gov_agency"}
    match_coverage = {
        system: "illustrative" if system in match_systems else "uncovered"
        for system in sorted(source_systems | match_systems)
    }
    manifest_scope = (
        base_seed_manifest.get("scope")
        or (
            "Compact synthetic fixture release (fixture_only=True). Not for production publication."
            if is_fixture_snapshot
            else "Incremental release built from frozen base snapshot and declarative connectors."
        )
    )
    manifest_path = backing_dir / "seed-manifest.json"
    _write_json(
        manifest_path,
        {
            "releaseId": release_id,
            "illustrative": True,
            **({"fixtureOnly": True} if is_fixture_snapshot else {}),
            "baseSnapshot": {
                "sourceReleaseId": base.manifest.source_release_id,
                "lockSha256": base.manifest.lock_sha256,
                "asOf": base.manifest.as_of,
                "connectors": list(engine_res.connector_summaries),
                **({"secSection16Promotion": s16_promo_stats} if s16_promo_stats is not None else {}),
                **({"appointmentEnds": appointment_end_stats} if appointment_end_stats is not None else {}),
                **({"canadaLobbyingTypes": canada_type_stats} if canada_type_stats else {}),
            },
            "scope": manifest_scope,
            "matchCoverage": match_coverage,
            "sources": [dict(spec) for spec in engine_res.source_specs],
            "datasets": sorted(parquet_paths),
            "priorJudgements": {
                "path": prior_path.relative_to(backing_dir).as_posix(),
                "sha256": input_digests[str(prior_path)],
                "firstRelease": prior_first_release,
                "acceptedLockSha256": base.manifest.prior_judgements.accepted_lock_sha256,
                "acceptedVersion": base.manifest.prior_judgements.accepted_version,
            },
            "priorReviewQueue": {
                "path": prior_queue.relative_to(backing_dir).as_posix(),
                "sha256": input_digests[str(prior_queue)],
            },
            "rowCounts": dict(sorted(row_counts.items())),
        },
    )
    owner_record = {
        "uri": manifest_path.as_uri(),
        "sha256": sha256(manifest_path.read_bytes()).hexdigest(),
    }

    # Preserve base catalog's exact DDK source occurrences and append any newly added connector source specs.
    base_catalog = json.loads((base.catalog_dir / "catalog.ddk.json").read_bytes())
    source_occurrences: list[dict[str, Any]] = []
    source_ids_by_sha: dict[str, str] = {}
    for src in base_catalog.get("sources", ()):
        occ = dict(src)
        occ["record"] = owner_record
        source_occurrences.append(occ)
        sha_val = occ.get("content", {}).get("value", {}).get("sha256")
        if isinstance(sha_val, str):
            source_ids_by_sha[sha_val] = occ["id"]

    new_source_ids: set[str] = set()
    for spec in engine_res.source_specs:
        digest = spec["sha256"]
        if digest in source_ids_by_sha:
            continue
        raw_path = Path(str(spec["path"]))
        loc_uri = raw_path.as_uri() if raw_path.is_absolute() else (backing_dir / raw_path).as_uri()
        occ_id = f"{PROJECT_URN}:source:{spec['system']}:{digest[:16]}"
        occ = {
            "id": occ_id,
            "reference": {
                "scheme": f"{PROJECT_URN}:seed-input",
                "authority": SEED_AUTHORITY,
                "value": {
                    "system": spec["system"],
                    "provenance": spec["provenance"],
                    # Multi-file connectors (e.g., gsa_faca, gao_fvra, enforcement trackers) pin
                    # multiple distinct retained files under the same (system, provenance,
                    # observedAt, scope); bind each native source reference to its content digest
                    # so DDK-CATALOG-007 treats distinct shards as distinct observations.
                    "artifactSha256": digest,
                    **({"observedAt": spec["observedAt"]} if "observedAt" in spec else {}),
                    **({"registryView": spec["registryView"]} if "registryView" in spec else {}),
                },
            },
            "content": {
                "scheme": "urn:ddk:version:local-file-sha256",
                "authority": "urn:ddk:local-file",
                "value": {"location": loc_uri, "sha256": digest},
            },
            **(
                {"outcome": "retained", "scope": spec.get("scope", f"Connector input for {spec['system']}.")}
                if "observedAt" in spec
                else {"outcome": "unknown", "scope": f"Illustrative input for {spec['system']}."}
            ),
            "record": owner_record,
        }
        source_occurrences.append(occ)
        source_ids_by_sha[digest] = occ_id
        new_source_ids.add(occ_id)

    alias_sources: dict[str, set[str]] = {alias: set() for alias in parquet_paths}
    for ver in base_catalog.get("versions", ()):
        ds_alias = ver.get("dataset")
        if ds_alias in alias_sources:
            alias_sources[ds_alias] |= set(ver.get("sources", ()))

    if new_source_ids:
        con = duckdb.connect(":memory:")
        try:
            for alias, col in (
                ("original/originals", "sha256"),
                ("original/acquisitions", "sha256"),
                ("source/bundle-identifier-claims", "source_sha256"),
                ("source/relationship-mentions", "source_sha256"),
            ):
                for (sha_val,) in con.execute(
                    f"SELECT DISTINCT {col} FROM read_parquet(?) WHERE {col} IS NOT NULL",
                    [str(parquet_paths[alias])],
                ).fetchall():
                    if sha_val in source_ids_by_sha:
                        alias_sources[alias].add(source_ids_by_sha[sha_val])

            holder_shas_for_ids = {
                row[0]
                for row in con.execute(
                    """
                    SELECT DISTINCT h.source_sha256
                    FROM read_parquet(?) AS ei
                    JOIN read_parquet(?) AS h
                      ON h.source_system = ei.source_system
                     AND h.source_identifier = ei.source_identifier
                    """,
                    [str(parquet_paths["linked/entity-identifiers"]), str(l1_holder_path)],
                ).fetchall()
                if row[0] in source_ids_by_sha
            }
            for alias in (
                "linked/entity-identifiers",
                "linked/people",
                "linked/organizations",
                "linked/entity-labels",
                "linked/entity-matches",
                "linked/entity-judgements",
                "linked/entity-relationships",
                "linked/review-queue",
            ):
                alias_sources[alias] |= {source_ids_by_sha[s] for s in holder_shas_for_ids if source_ids_by_sha[s] in new_source_ids}
        finally:
            con.close()

    for _, batch in batches:
        for alias, recipe in batch.items():
            alias_sources[alias] = set().union(*(alias_sources[path] for path in recipe.inputs.values()))

    versions: list[dict[str, Any]] = []
    representations: list[dict[str, Any]] = []
    representation_ids: dict[str, str] = {}
    for alias, pq_sha in table_digests.items():
        pq_path = parquet_paths[alias]
        pq_size = pq_path.stat().st_size
        pq_rows = row_counts[alias]
        ver_id = bindings[alias]
        rep_id = f"{PROJECT_URN}:representation:{alias.replace('/', ':')}:{pq_sha[:16]}"
        representation_ids[alias] = rep_id
        versions.append(
            {
                "id": ver_id,
                "dataset": alias,
                "reference": {
                    "scheme": "urn:ddk:version:local-file-sha256",
                    "authority": "urn:ddk:local-file",
                    "value": {"location": pq_path.as_uri(), "sha256": pq_sha},
                },
                "retention": "present",
                "scope": f"Illustrative Parquet version for {alias}.",
                "record": owner_record,
                "sources": sorted(alias_sources[alias]),
            }
        )
        representations.append(
            {
                "id": rep_id,
                "version": ver_id,
                "kind": "file",
                "availability": "available",
                "location": pq_path.as_uri(),
                "mediaType": "application/vnd.apache.parquet",
                "byteSize": pq_size,
                "rowCount": pq_rows,
                "record": owner_record,
            }
        )

    run_records = []
    for spec_path, run_started, run_ended, inputs, outputs in runs:
        started_at = run_started.isoformat().replace("+00:00", "Z")
        ended_at = run_ended.isoformat().replace("+00:00", "Z")
        run_reference = {"requestSha256": sha256(spec_path.read_bytes()).hexdigest(), "startedAt": started_at}
        run_digest = sha256(_json_bytes(run_reference)).hexdigest()
        run_records.append({
            "id": f"{PROJECT_URN}:run:{run_digest}",
            "reference": {
                "scheme": f"{PROJECT_URN}:seed-run",
                "authority": SEED_AUTHORITY,
                "value": run_reference,
            },
            "inputs": [bindings[alias] for alias in inputs],
            "inputCoverage": {
                "status": "partial",
                "scope": "Derived entity tables materialized from frozen base snapshot and connectors.",
            },
            "outputs": [bindings[alias] for alias in outputs],
            "outcome": "succeeded",
            "observedAt": ended_at,
            "startedAt": started_at,
            "endedAt": ended_at,
            "record": owner_record,
        })

    _write_json(
        backing_dir / "metadata.json",
        {
            "illustrative": True,
            "sources": source_occurrences,
            "versions": versions,
            "representations": representations,
            "runs": run_records,
            "releases": [
                {
                    "id": release_id,
                    "reference": {
                        "scheme": f"{PROJECT_URN}:release",
                        "authority": SEED_AUTHORITY,
                        "value": membership,
                    },
                    "members": members,
                    "membership": "partial",
                    "record": owner_record,
                }
            ],
            "selections": [
                {
                    "authority": SEED_AUTHORITY,
                    "purpose": "illustrative",
                    "release": release_id,
                    "observedAt": selection_observed_at,
                    "record": owner_record,
                }
            ],
        },
    )

    # Compact bounded sample slices for discovery._derive_workflow_defaults (keeps peak RAM small).
    discovery_slices: dict[str, list[dict[str, Any]]] = {}
    slice_specs: tuple[tuple[str, list[str], int], ...] = (
        ("linked/people", ["person_id", "canonical_name", "audience"], 256),
        ("linked/organizations", ["org_id", "canonical_name", "audience"], 256),
        ("linked/entity-identifiers", ["entity_kind", "source_system", "source_identifier", "person_id", "org_id"], 512),
        ("linked/entity-lifecycle-events", ["entity_id"], 128),
        ("linked/entity-redirects", ["current_id", "superseded_id"], 128),
        ("linked/organization-history", ["org_id"], 128),
        (
            "linked/review-queue",
            ["disposition", "entity_kind", "left_source_system", "left_source_identifier", "right_source_system", "right_source_identifier"],
            128,
        ),
        ("original/acquisitions", ["sha256"], 32),
        (
            "answers/witness-appearance-decisions",
            ["witness_key", "witness_key_current", "lda_lobbyist_id", "audience"],
            256,
        ),
    )
    for alias, cols, limit in slice_specs:
        pf = pq.ParquetFile(parquet_paths[alias])
        rows: list[dict[str, Any]] = []
        for batch_rb in pf.iter_batches(batch_size=limit, columns=cols):
            rows.extend(batch_rb.to_pylist())
            if len(rows) >= limit:
                rows = rows[:limit]
                break
        discovery_slices[alias] = rows

    return (
        _MaterializedSeed(
            release_id=release_id,
            bindings=bindings,
            representation_ids=representation_ids,
            row_counts=row_counts,
            owner_record=owner_record,
            manifest_scope=manifest_scope,
            rows_by_alias=discovery_slices,
            reviewed_on=as_of_str,
        ),
        is_fixture_snapshot,
    )


def _materialize_seed(
    backing_dir: Path,
    schemas_by_alias: Mapping[str, tuple[dict[str, Any], Any]],
    recipes: Mapping[str, _SeedRecipe],
    backend: SeedCatalogBackend,
    docspec_bin: str,
    *,
    prior: _PriorRelease,
    history_manifest: Path | None = None,
    history_sha256: str | None = None,
    fixture_only: bool = False,
) -> _MaterializedSeed:
    import pyarrow as pa
    import pyarrow.parquet as pq

    backing_dir.mkdir(parents=True)
    sources_dir = backing_dir / "sources"
    tables_dir = backing_dir / "tables"
    evidence_dir = backing_dir / "evidence"
    sources_dir.mkdir(parents=True)
    tables_dir.mkdir(parents=True)
    evidence_dir.mkdir(parents=True)

    # Retain the pinned input bytes and give constructed inputs their own provenance.
    agency_view = cached_agency_view() if fixture_only else load_agency_view()
    agencies = seed_agencies(agency_view, FIXTURE_AGENCY_IDS) if fixture_only else seed_agencies(agency_view)
    recorded_at = datetime.fromisoformat(SEED_OBSERVED_AT).astimezone(UTC)
    sha_by_system: dict[str, str] = {}
    originals_rows: list[dict[str, Any]] = []
    acquisitions_rows: list[dict[str, Any]] = []
    source_specs: list[dict[str, Any]] = []

    sam_raw, sam = _sam_entity()
    sam_pin = SAM_ENTITY_3M_PUBLIC_PIN
    sam_captured_at = datetime.fromisoformat(sam.captured_at).astimezone(UTC)
    uei, = sam.ueis
    cage, = sam.cages
    constructed = _seed_source_payloads()
    json_input = ("application/json", ".json")
    sources = {
        # The view is a sealed RefSpec artifact, not a publisher endpoint.
        "federal_agencies": (agency_view.organizations_bytes, "retained_refspec_agency_registry_view", None,
                             ("application/vnd.apache.parquet", ".parquet")),
        # The REF-072 events the loader dates successions from; retained beside the organizations.
        "federal_agency_events": (agency_view.events_bytes, "retained_refspec_agency_registry_view", None,
                                  ("application/vnd.apache.parquet", ".parquet")),
        # The bridges, fiscal codes and LCNAF links the agency identifiers and judgements rest on.
        **{system: (agency_view.members[member][0], "retained_refspec_agency_registry_view", None,
                    ("application/vnd.apache.parquet", ".parquet"))
           for system, member in AGENCY_VIEW_SOURCES.items()},
        # RefSpec's dated agency-history facts (REF-084), whose terminations retire agencies with no successor.
        "federal_agency_history": (history_bytes(), "retained_refspec_agency_history", None, json_input),
        "sam": (sam_raw, "retained_sam_public_pin", sam_pin.url, json_input),
        **{
            system: ((json.dumps({"records": rows}, sort_keys=True, default=date.isoformat) + "\n").encode("utf-8"),
                     "constructed_fixture", None, json_input)
            for system, (_, rows) in constructed.items()
        },
    }
    # The Phase 2 acquisition bundles, each file read through its digest pin; the
    # receipts file of each bundle rides along as an original of its own.
    # Compact fixture mode (`fixture_only=True`) uses only in-repo fixtures + synthetic stand-ins.
    observed = {"sam": (sam_captured_at, sam.captured_at, "Pinned SAM public response.")}
    pins: Pins | None = None
    roster: irs_roster.Roster | None = None
    if fixture_only:
        sources[FIXTURE_SOURCE_SYSTEM] = (fixture_source_bytes(), "constructed_fixture", None, json_input)
    else:
        # ss-c56x: the real IRS roster, read through its own pin. A missing, changed or incomplete snapshot
        # refuses here; only fixture mode builds on the constructed example alone.
        roster = irs_roster.load_roster()
        for name, pinned in roster.files.items():
            sources[name] = (_PinnedSourceFile(pinned.path, pinned.sha256, pinned.byte_size),
                             irs_roster.PROVENANCE, pinned.source_url,
                             ("application/vnd.apache.parquet", ".parquet"))
            observed[name] = (datetime.fromisoformat(pinned.fetched_at).astimezone(UTC), pinned.fetched_at, roster.scope)
        # I1: one read of the pin manifest for the whole build; every bundle consumer reads through this snapshot.
        pins = load_pins()
        for name, pinned in sorted(pins.items()):
            suffix = Path(pinned.path).suffix
            media = {".parquet": "application/vnd.apache.parquet", ".jsonl": "application/jsonl", ".md": "text/markdown",
                     ".csv": "text/csv"}.get(suffix, "application/json")
            sources[name] = (_PinnedSourceFile(pinned.path, pinned.sha256, pinned.byte_size),
                             OWNER_FILES.get(name, "retained_phase2_bundle"), pinned.source_url,
                             (media, suffix))
            # G7: an owner adjudication file was never fetched: its pinned time is when the owner adjudicated and the
            # memo was retained, carried as the observed date and first_seen_at, never as a fetch receipt's fetched_at.
            observed[name] = (datetime.fromisoformat(pinned.fetched_at.replace("Z", "+00:00")).astimezone(UTC),
                              pinned.fetched_at,
                              f"Owner adjudication memo {name} ({pinned.bundle}/{pinned.path.name}), adjudicated and retained at the observed "
                              "time; not fetched (no publisher endpoint). bundles/phase2.pin.json pins its bytes."
                              if OWNER_FILES.get(name) == "owner_adjudication_file" else
                              f"Unpublished upstream output {name} ({pinned.bundle}/{pinned.path.name}), produced by the upstream run "
                              "at the observed time and retained as copied; not fetched (the publisher never released it). "
                              "bundles/phase2.pin.json pins its bytes and the bundle's receipts file records the copy."
                              if OWNER_FILES.get(name) == "retained_upstream_output" else
                              f"Identity review {name}, retained at the observed time. The bundle manifest pins its bytes."
                              if OWNER_FILES.get(name) == "identity_review" else
                              "Congressional Tech parser replay of House XML testimony flags. The review pins the original "
                              "archive, parser version, record digests and witness locators."
                              if OWNER_FILES.get(name) == "house_testimony_review" else
                              "Tenure observations derived from retained committee revisions and the FJC export "
                              "with their source locators. The digest pins the local derivation."
                              if OWNER_FILES.get(name) == "local_official_tenures" else
                              "Dated Census, CourtListener and RefSpec government unit evidence with original locators."
                              if OWNER_FILES.get(name) == "local_gov_unit_sources" else
                              f"Precision-estimate artifact {name} ({pinned.bundle}/{pinned.path.name}), produced and retained at the "
                              "observed time; not fetched. bundles/phase2.pin.json pins its bytes; the precision gate reads it."
                              if name in OWNER_FILES else
                              f"Pinned Phase 2 bundle file {name} ({pinned.bundle}); "
                              "bundles/phase2.pin.json pins its bytes and the bundle's receipts file its captures.")

    from spicyentities.history import catalog as history
    from spicyentities.history.runner import digest as stream_digest

    if fixture_only and history_manifest is not None:
        raise ValueError("A fixture cannot consume a private organization history")
    retained = prior.retained_history
    history_body = retained.body if retained else history.payload(history_manifest, history_sha256)
    sources[history.SOURCE] = (history_body, "local_organization_history", None, json_input)
    for idx, (system, (payload, provenance, url, (media_type, suffix))) in enumerate(sorted(sources.items()), 1):
        seen_at = observed[system][0] if system in observed else None
        fetched_at = None if system in OWNER_FILES else seen_at
        if isinstance(payload, _PinnedSourceFile):
            src_file = sources_dir / f"{system}-{payload.sha256[:12]}{suffix}"
            digest, byte_size = _stage_pinned_source(payload, src_file, label=system)
        else:
            digest = sha256(payload).hexdigest()
            byte_size = len(payload)
            src_file = sources_dir / f"{system}-{digest[:12]}{suffix}"
            src_file.write_bytes(payload)
        sha_by_system[system] = digest
        originals_rows.append(
            {
                "sha256": digest,
                "byte_size": byte_size,
                "media_type": media_type,
                "first_seen_at": seen_at or recorded_at,
                "storage_locator": src_file.relative_to(backing_dir).as_posix(),
            }
        )
        acquisitions_rows.append(
            {
                "acquisition_id": f"acq-seed-{idx:03d}-{system}",
                "sha256": digest,
                "publisher_system": system,
                "source_url": url,
                "http_status": None,
                "provenance": provenance,
                "publisher_date_text": None,
                "fetched_at": fetched_at,
            }
        )
        source_specs.append(
            {
                "system": system,
                "provenance": provenance,
                "path": src_file,
                "sha256": digest,
                **({"observedAt": observed[system][1], "scope": observed[system][2]} if system in observed else {}),
                # Name the sealed registry release, so an unchanged table from a new view stays distinct.
                **({"registryView": {"viewId": agency_view.view_id, "manifestSha256": agency_view.manifest_sha256}}
                   if system in {"federal_agencies", "federal_agency_events", *AGENCY_VIEW_SOURCES} else {}),
            }
        )
    del sources

    sam_row = {
        "uei": uei.identifier.value,
        "legal_business_name": uei.legal_business_name,
        "cage_code": cage.identifier.value,
        "ein": None,
        "registration_status": uei.registration_status,
        "source_sha256": sha_by_system["sam"],
    }
    ledger = load_fixture_ledger() if fixture_only else load_ledger()
    rows_by_alias = _seed_rows_by_dataset(
        sha_by_system,
        agencies,
        sam_row,
        ledger,
        pins,
        agency_view=agency_view,
        fixture_only=fixture_only,
        as_of=SEED_PARAMETERS["as_of"],
    )
    rows_by_alias.update({
        alias: [{**row, "source_sha256": sha_by_system[system]} for row in rows]
        for system, (alias, rows) in constructed.items()
    })
    roster_org_sha: str | None = None
    if roster is not None:
        roster_org_sha = sha_by_system[irs_roster.ORGANIZATIONS]
        rows_by_alias[irs_roster.ALIAS] = roster.rows(rows_by_alias[irs_roster.ALIAS], roster_org_sha)
        del roster
    rows_by_alias[history.ALIAS] = (
        list(history.local_events(rows_by_alias["linked/entity-lifecycle-events"], sha_by_system[history.SOURCE]))
        if history_manifest is None and retained is None else []
    )
    rows_by_alias["original/originals"] = originals_rows
    rows_by_alias["original/acquisitions"] = acquisitions_rows

    # 2. Write L0, L1, and L3 Parquet files
    parquet_paths: dict[str, Path] = {}
    input_digests: dict[str, str] = {}
    row_counts: dict[str, int] = {}

    for alias, rows in sorted(rows_by_alias.items()):
        _, pa_schema = schemas_by_alias[alias]
        out_pq = tables_dir / f"{alias}.parquet"
        out_pq.parent.mkdir(parents=True, exist_ok=True)
        if alias == history.ALIAS and retained is not None:
            # Deferred until linked/entity-identifiers, linked/organizations, and linked/entity-redirects are written.
            continue
        if alias == history.ALIAS and history_manifest is not None:
            row_counts[alias] = history.write_index(history_manifest, history_body, out_pq, pa_schema)
            parquet_paths[alias] = out_pq
            input_digests[str(out_pq)] = stream_digest(out_pq)
            continue
        table = pa.Table.from_pylist(rows, schema=pa_schema)
        if (bulk := getattr(rows, "bulk", None)) is not None:  # the column-wise landing (BulkRows)
            table = pa.concat_tables([table, pa.table(
                [bulk[f.name].cast(f.type) if f.name in bulk.column_names else pa.nulls(bulk.num_rows, f.type)
                 for f in pa_schema], schema=pa_schema)])
        pq.write_table(table, out_pq)
        parquet_paths[alias] = out_pq
        input_digests[str(out_pq)] = stream_digest(out_pq)
        row_counts[alias] = table.num_rows
        del table

    if retained is not None:
        current_org_digest = history.org_identity_digest(
            parquet_paths["linked/entity-identifiers"],
            parquet_paths["linked/organizations"],
            parquet_paths["linked/entity-redirects"],
        )
        out_pq = tables_dir / f"{history.ALIAS}.parquet"
        out_pq.parent.mkdir(parents=True, exist_ok=True)
        _, pa_schema = schemas_by_alias[history.ALIAS]
        row_counts[history.ALIAS] = retained.copy_to(
            out_pq, pa_schema, current_org_identity_sha256=current_org_digest
        )
        parquet_paths[history.ALIAS] = out_pq
        input_digests[str(out_pq)] = stream_digest(out_pq)

    # Extract lightweight provenance metadata from BulkRows Arrow buffers, then release bulk Arrow tables
    # and cached pinned bundle bytes before invoking DocSpec jobs so Python RAM does not sit alongside DataFusion.
    bulk_source_digests: dict[str, set[str]] = {}
    for alias, rows in rows_by_alias.items():
        if (bulk := getattr(rows, "bulk", None)) is not None:
            digests = set(getattr(rows, "sources", ()))
            if "source_sha256" in bulk.column_names:
                digests.update(bulk["source_sha256"].unique().to_pylist())
            bulk_source_digests[alias] = digests

    readers: dict[tuple[str, str], list[str]] = defaultdict(list)  # (target, field) -> systems
    for system, sources_of_system in SYSTEM_SOURCES.items():
        for target, field, _ in sources_of_system:
            readers[(target, field)].append(system)

    valid_source_shas = {spec["sha256"] for spec in source_specs}
    python_holder_keys: set[tuple[str, str]] = set()
    for (target, field), systems in readers.items():
        discriminator = DISCRIMINATED_SOURCES.get(target)
        wanted = set(systems)
        for row in rows_by_alias[f"source/{target}"]:
            if row.get(field) is None:
                continue
            for system in ((row[discriminator],) if discriminator else systems):
                if system in wanted:
                    python_holder_keys.add((system, row[field]))

    needed_bulk_keys: set[tuple[str, str]] = {
        (row["source_system"], row["source_identifier"])
        for row in rows_by_alias["linked/entity-identifiers"]
        if (row["source_system"], row["source_identifier"]) not in python_holder_keys
    }
    bulk_holder_shas: dict[tuple[str, str], set[str]] = defaultdict(set)
    if needed_bulk_keys:
        import pyarrow.compute as pc

        for (target, field), systems in readers.items():
            # ss-c56x: BulkRows IRS EO BMF roster rows never feed identifier provenance holders.
            if f"source/{target}" == irs_roster.ALIAS:
                continue
            ds_rows = rows_by_alias[f"source/{target}"]
            bulk = getattr(ds_rows, "bulk", None)
            if bulk is None or bulk.num_rows == 0:
                continue
            discriminator = DISCRIMINATED_SOURCES.get(target)
            wanted = set(systems)
            needed_vals = sorted({val for sys_name, val in needed_bulk_keys if sys_name in wanted})
            if not needed_vals:
                continue
            matched = bulk.filter(pc.is_in(bulk[field], value_set=pa.array(needed_vals, type=pa.string())))
            if matched.num_rows == 0:
                continue
            vals = matched[field].to_pylist()
            shas = matched["source_sha256"].to_pylist()
            discs = matched[discriminator].to_pylist() if discriminator else None
            for i, (val, sha) in enumerate(zip(vals, shas, strict=True)):
                if val is None or sha not in valid_source_shas:
                    continue
                row_systems = (discs[i],) if discs is not None else systems
                for system in row_systems:
                    if (system, val) in needed_bulk_keys:
                        bulk_holder_shas[(system, val)].add(sha)

    for rows in rows_by_alias.values():
        if getattr(rows, "bulk", None) is not None:
            rows.bulk = None
    _clear_bundle_bytes_cache()
    gc.collect()
    pa.default_memory_pool().release_unused()

    # Retain the previously accepted judgements (or an empty table on a first release)
    # as the history guard's comparand, beside this release's own data.
    # A bootstrap is named in the input path, so the DocSpec receipt records it too.
    prior_path = backing_dir / ("prior/entity-judgements.first-release.parquet" if prior.body is None
                                else "prior/entity-judgements.parquet")
    prior_path.parent.mkdir()
    if prior.body is not None:
        prior_path.write_bytes(prior.body)
    else:
        pq.write_table(schemas_by_alias["linked/entity-judgements"][1].empty_table(), prior_path)
    input_digests[str(prior_path)] = sha256(prior_path.read_bytes()).hexdigest()
    # The accepted release's queue: guard:settled-queue-rows-preserved's comparand (empty when it has none).
    prior_queue = backing_dir / ("prior/review-queue.parquet" if prior.queue is not None
                                 else "prior/review-queue.empty.parquet")
    if prior.queue is not None:
        prior_queue.write_bytes(prior.queue)
    else:
        pq.write_table(schemas_by_alias["linked/review-queue"][1].empty_table(), prior_queue)
    input_digests[str(prior_queue)] = sha256(prior_queue.read_bytes()).hexdigest()

    # Parameterized DocSpec views are re-evaluated at each reference. Materialize
    # base entity answers first, then relationship-episodes, pin those bytes for
    # projected-relationships, then materialize person-crosswalk and organization-crosswalk
    # in separate sequential batches to keep peak scratch and metadata bounded.
    batches, runs = _execute_docspec_batches(
        backing_dir,
        tables_dir,
        evidence_dir,
        schemas_by_alias,
        recipes,
        parquet_paths,
        input_digests,
        prior_path,
        prior_queue,
        backend,
        docspec_bin,
        fixture_only=fixture_only,
    )
    if not fixture_only:
        # ss-scgs / ss-i77f: check every active merge-bearing person stratum in the built release against est-v3 + pinned
        # post-estimate audit evidence; runs after DocSpec SQL guards so structural failcases report their named guard.
        precision_gate(pins, judgements=rows_by_alias["linked/entity-judgements"])
        _clear_bundle_bytes_cache()

    for ds_alias in recipes:
        out_pq = parquet_paths[ds_alias]
        if ds_alias == "answers/witness-appearance-decisions":
            # Only builds running the decision recipe can supply public viewer examples.
            decisions = pq.ParquetFile(out_pq)
            rows_by_alias[ds_alias] = decisions.read(
                columns=["witness_key", "witness_key_current", "lda_lobbyist_id", "audience"],
            ).to_pylist()
            row_counts[ds_alias] = decisions.metadata.num_rows
        else:
            row_counts[ds_alias] = pq.read_metadata(out_pq).num_rows

    table_digests = {alias: input_digests.get(str(path)) or stream_digest(path)
                     for alias, path in sorted(parquet_paths.items())}
    bindings = {alias: f"{PROJECT_URN}:version:{alias.replace('/', ':')}:{digest[:16]}"
                for alias, digest in table_digests.items()}
    members = sorted(bindings.values())
    membership = {"seedRevision": SEED_VERSION,
                  "membershipSha256": sha256(_json_bytes(members)).hexdigest()}
    release_id = f"{SEED_RELEASE_ID}:{membership['membershipSha256'][:12]}"

    # Coverage refers to match rows, independently of whether source samples exist.
    match_systems = {row["source_system"] for row in rows_by_alias["linked/entity-matches"]}
    source_systems = {*sha_by_system, "regulations_gov_comment", "regulations_gov_agency"}
    match_coverage = {system: "illustrative" if system in match_systems else "uncovered"
                      for system in sorted(source_systems | match_systems)}
    manifest_scope = (
        "Compact synthetic fixture release (fixture_only=True). Not for production publication."
        if fixture_only else
        "Selected example rows. Unlisted match systems are uncovered."
    )
    manifest_path = backing_dir / "seed-manifest.json"
    _write_json(
        manifest_path,
        {
            "releaseId": release_id,
            "illustrative": True,
            **({"fixtureOnly": True} if fixture_only else {}),
            "scope": manifest_scope,
            "matchCoverage": match_coverage,
            "sources": [
                {**src, "path": src["path"].relative_to(backing_dir).as_posix()}
                for src in source_specs
            ],
            "datasets": sorted(parquet_paths),
            # The history guard's comparand: the previously accepted release's judgements.
            "priorJudgements": {
                "path": prior_path.relative_to(backing_dir).as_posix(),
                "sha256": input_digests[str(prior_path)],
                "firstRelease": prior.body is None,
                "acceptedLockSha256": prior.lock_sha256,
                "acceptedVersion": prior.version,
            },
            "priorReviewQueue": {
                "path": prior_queue.relative_to(backing_dir).as_posix(),
                "sha256": input_digests[str(prior_queue)],
            },
            "rowCounts": dict(sorted(row_counts.items())),
        },
    )
    owner_record = {
        "uri": manifest_path.as_uri(),
        "sha256": sha256(manifest_path.read_bytes()).hexdigest(),
    }

    source_occurrences = [
        {
            "id": f"{PROJECT_URN}:source:{s['system']}:{s['sha256'][:16]}",
            "reference": {
                "scheme": f"{PROJECT_URN}:seed-input",
                "authority": SEED_AUTHORITY,
                "value": {
                    "system": s["system"],
                    "provenance": s["provenance"],
                    # DDK source occurrences carry publisher-specific facts in the reference value.
                    **({"observedAt": s["observedAt"]} if "observedAt" in s else {}),
                    **({"registryView": s["registryView"]} if "registryView" in s else {}),
                },
            },
            "content": {
                "scheme": "urn:ddk:version:local-file-sha256",
                "authority": "urn:ddk:local-file",
                "value": {"location": s["path"].as_uri(), "sha256": s["sha256"]},
            },
            **(
                {"outcome": "retained", "scope": s["scope"]}
                if "observedAt" in s else
                {"outcome": "unknown", "scope": f"Illustrative input for {s['system']}. No acquisition receipt supplied."}
            ),
            "record": owner_record,
        }
        for s in source_specs
    ]
    source_ids = {spec["sha256"]: occurrence["id"]
                  for spec, occurrence in zip(source_specs, source_occurrences, strict=True)}
    alias_sources = {
        alias: {source_ids[digest] for row in rows
                if (digest := row.get("source_sha256", row.get("sha256"))) in source_ids}
        for alias, rows in rows_by_alias.items()
    }
    # A column-wise bulk names its sources wholesale: its rows' own digests, and the files it derives from.
    for alias, digests in bulk_source_digests.items():
        alias_sources[alias] |= {source_ids[digest] for digest in digests}
    # An identifier's provenance is the L1 record that carries its value.
    # One pass per L1 dataset (a discriminated dataset serves many systems; ss-9vzn).
    # Iterating `rows_by_alias[irs_roster.ALIAS]` (a `BulkRows` list subclass in production) visits only its
    # Python constructed-example row(s), never its `.bulk` Arrow slice: IRS EO BMF roster rows are reference
    # records only and must never supply identifier provenance.
    holders: dict[tuple[str, str], set[str]] = defaultdict(set)
    for (target, field), systems in readers.items():
        discriminator = DISCRIMINATED_SOURCES.get(target)
        wanted = set(systems)
        for row in rows_by_alias[f"source/{target}"]:
            if row.get(field) is None:
                continue
            for system in ((row[discriminator],) if discriminator else systems):
                if system in wanted:
                    holders[(system, row[field])].add(source_ids[row["source_sha256"]])
    # Identifiers re-homed from bulk pools onto Python out_specs (e.g., 1-hop consolidation redirects into
    # bioguide/fjc entities) carry their L1 claim in the bulk Arrow slice extracted prior to DocSpec execution.
    for key, shas in bulk_holder_shas.items():
        holders[key] |= {source_ids[sha] for sha in shas if sha in source_ids}
    if roster_org_sha is not None:
        roster_source_id = source_ids[roster_org_sha]
        if any(roster_source_id in srcs for srcs in holders.values()):
            raise ValueError("IRS EO BMF BulkRows roster rows must never feed identifier provenance holders")
    entity_sources: dict[str, set[str]] = defaultdict(set)
    for row in rows_by_alias["linked/entity-identifiers"]:
        sources = holders[(row["source_system"], row["source_identifier"])]
        if not sources:
            raise ValueError(f"Identifier {row['source_system']}:{row['source_identifier']} has no L1 record")
        entity_sources[row.get("person_id") or row["org_id"]] |= sources
        alias_sources["linked/entity-identifiers"] |= sources
    for row in rows_by_alias["linked/entity-redirects"]:
        entity_sources[row["superseded_id"]] |= entity_sources[row["current_id"]]
    for alias, key in (("linked/people", "person_id"), ("linked/organizations", "org_id"),
                       ("linked/entity-labels", "entity_id"), ("linked/entity-lifecycle-events", "entity_id"),
                       ("linked/entity-redirects", "superseded_id")):
        for row in rows_by_alias[alias]:
            alias_sources[alias].update(entity_sources[row[key]])
    for row in rows_by_alias["linked/entity-judgements"]:
        for side in ("left", "right"):
            alias_sources["linked/entity-judgements"] |= holders[
                (row[f"{side}_source_system"], row[f"{side}_source_identifier"])]
    source_by_system = {spec["system"]: source_ids[spec["sha256"]] for spec in source_specs}
    # Succession dates on agency records and agency succession events come from the retained events table;
    # the agency columns filled from bridges and fiscal codes come from those members.
    alias_sources["source/federal-agencies"] |= {source_by_system[system] for system in (
        "federal_agency_events", "federal_agency_bridges", "federal_agency_fiscal_codes", "federal_agency_history")}
    if any(str(row["evidence"]).startswith(agency_view.view_id)
           for row in rows_by_alias["linked/entity-lifecycle-events"]):
        alias_sources["linked/entity-lifecycle-events"].add(source_by_system["federal_agency_events"])
    terminations = {f"{fact['source']['url']}#{fact['source']['sha256']}" for fact in load_agency_history()}
    if any(row["evidence"] in terminations for row in rows_by_alias["linked/entity-lifecycle-events"]):
        alias_sources["linked/entity-lifecycle-events"].add(source_by_system["federal_agency_history"])
    for row in rows_by_alias["linked/entity-matches"]:
        alias_sources["linked/entity-matches"].add(source_by_system[row["source_system"]])
    # Inputs that decide a row without carrying an identifier (R8): committee tenure names and FJC court names
    # (labels), GOV-B's era corroboration (committee-mention grades), and the filing evidence and receipts behind
    # the RL4 standing-role file (a sec-dera locator's digest names the derived file, not the publisher records).
    for alias, systems in DECIDING_INPUTS.items():
        alias_sources[alias] |= {source_by_system[system] for system in systems if system in source_by_system}
    for _, batch in batches:
        for alias, recipe in batch.items():
            alias_sources[alias] = set().union(*(alias_sources[path] for path in recipe.inputs.values()))

    versions: list[dict[str, Any]] = []
    representations: list[dict[str, Any]] = []
    representation_ids: dict[str, str] = {}
    for alias, pq_sha in table_digests.items():
        pq_path = parquet_paths[alias]
        pq_size = pq_path.stat().st_size
        pq_rows = row_counts[alias]
        ver_id = bindings[alias]
        rep_id = f"{PROJECT_URN}:representation:{alias.replace('/', ':')}:{pq_sha[:16]}"
        representation_ids[alias] = rep_id
        versions.append(
            {
                "id": ver_id,
                "dataset": alias,
                "reference": {
                    "scheme": "urn:ddk:version:local-file-sha256",
                    "authority": "urn:ddk:local-file",
                    "value": {"location": pq_path.as_uri(), "sha256": pq_sha},
                },
                "retention": "present",
                "scope": f"Illustrative Parquet version for {alias}.",
                "record": owner_record,
                "sources": sorted(alias_sources[alias]),
            }
        )
        representations.append(
            {
                "id": rep_id,
                "version": ver_id,
                "kind": "file",
                "availability": "available",
                "location": pq_path.as_uri(),
                "mediaType": "application/vnd.apache.parquet",
                "byteSize": pq_size,
                "rowCount": pq_rows,
                "record": owner_record,
            }
        )

    run_records = []
    for spec_path, run_started, run_ended, inputs, outputs in runs:
        input_version_ids = [bindings[alias] for alias in inputs]
        output_version_ids = [bindings[alias] for alias in outputs]
        started_at = run_started.isoformat().replace("+00:00", "Z")
        ended_at = run_ended.isoformat().replace("+00:00", "Z")
        run_reference = {"requestSha256": sha256(spec_path.read_bytes()).hexdigest(), "startedAt": started_at}
        run_digest = sha256(_json_bytes(run_reference)).hexdigest()

        run_records.append({
            "id": f"{PROJECT_URN}:run:{run_digest}",
            "reference": {
                "scheme": f"{PROJECT_URN}:seed-run",
                "authority": SEED_AUTHORITY,
                "value": run_reference,
            },
            "inputs": input_version_ids,
            "inputCoverage": {
                "status": "partial",
                "scope": "Selected illustrative rows for derived entity tables.",
            },
            "outputs": output_version_ids,
            "outcome": "succeeded",
            "observedAt": ended_at,
            "startedAt": started_at,
            "endedAt": ended_at,
            "record": owner_record,
        })

    metadata_path = backing_dir / "metadata.json"
    _write_json(
        metadata_path,
        {
            "illustrative": True,
            "sources": source_occurrences,
            "versions": versions,
            "representations": representations,
            "runs": run_records,
            "releases": [
                {
                    "id": release_id,
                    "reference": {
                        "scheme": f"{PROJECT_URN}:release",
                        "authority": SEED_AUTHORITY,
                        "value": membership,
                    },
                    "members": members,
                    "membership": "partial",
                    "record": owner_record,
                }
            ],
            "selections": [
                {
                    "authority": SEED_AUTHORITY,
                    "purpose": "illustrative",
                    "release": release_id,
                    "observedAt": SEED_OBSERVED_AT,
                    "record": owner_record,
                }
            ],
        },
    )

    return _MaterializedSeed(
        release_id=release_id,
        bindings=bindings,
        representation_ids=representation_ids,
        row_counts=row_counts,
        owner_record=owner_record,
        manifest_scope=manifest_scope,
        rows_by_alias=rows_by_alias,
    )


def _finish_seed_release(
    catalog_dir: Path,
    backing_dir: Path,
    proj_file: Path,
    backend: SeedCatalogBackend,
    docspec_bin: str,
    catalog_recipes: Mapping[str, _CatalogRecipe],
    release_id: str,
    bindings: Mapping[str, str],
    row_counts: Mapping[str, int],
    *,
    docspec_limits: Mapping[str, int] = DEFAULT_DOCSPEC_LIMITS,
) -> SeedReleaseResult:
    report = backend.build_catalog(
        proj_file,
        metadata=backing_dir / "metadata.json",
        metadata_adapter="example",
        required_groups=("catalog.recipes",),
        exports=("dcat", "graph"),
        output=catalog_dir,
        current_selection=(SEED_AUTHORITY, "illustrative"),
        permitted_roots=(proj_file.parent, backing_dir, catalog_dir.parent),
        docspec=docspec_bin,
        docspec_limits=docspec_limits,
        docspec_evidence_dir=backing_dir / "evidence/catalog-gates",
    )
    if report["decision"] != "passed":
        raise RuntimeError(f"build_catalog failed for spicyentities: {json.dumps(report, indent=2)}")

    lock_sha = sha256((catalog_dir / "catalog.lock.json").read_bytes()).hexdigest()
    frozen = backend.export_frozen_catalog_release(catalog_dir, expected_lock_sha256=lock_sha, audience="local")
    if frozen.catalog.get("id") != CATALOG_URN:
        raise ValueError(f"Frozen catalog.id must be {CATALOG_URN}")

    published = {recipe["id"]: recipe for recipe in frozen.catalog["recipes"]}
    if published.keys() != catalog_recipes.keys():
        raise ValueError("Catalog recipes differ from the declared recipe set")
    pinned_files = {entry["path"]: entry["sha256"] for entry in frozen.catalog["files"]}
    for recipe_id, recipe in catalog_recipes.items():
        row = published.get(recipe_id)
        if (row is None or row.get("resultDataset") != recipe.result_dataset or row["inputs"] != recipe.inputs
                or pinned_files.get(row["sql"]) != sha256(recipe.sql.encode("utf-8")).hexdigest()):
            raise ValueError(f"Catalog recipe differs from declared recipe: {recipe_id}")

    return SeedReleaseResult(
        catalog_dir=catalog_dir,
        data_dir=backing_dir,
        lock_sha256=frozen.lock_sha256,
        catalog_sha256=frozen.catalog_sha256,
        release_id=release_id,
        bindings=bindings,
        row_counts=row_counts,
        report=report,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-declarations", action="store_true", help="Regenerate datamap/ declarations")
    parser.add_argument("--output", type=Path, help="Output directory for the compiled peer catalog")
    parser.add_argument(
        "--data-dir", type=Path,
        help="Create or update a symlink to the retained generation's data directory beside the catalog",
    )
    parser.add_argument("--docspec", type=Path, help="Explicit path to the DocSpec runtime binary")
    parser.add_argument("--overwrite", action="store_true", help="Replace a builder-owned release after staging and validation")
    parser.add_argument("--history-manifest", type=Path, help="Private external history manifest, requires --history-sha256")
    parser.add_argument("--history-sha256", help="Expected digest of the history manifest")
    parser.add_argument("--retain-history-lock", help="Copy unchanged organization history from this exact previous catalog lock")
    parser.add_argument("--previous-output", type=Path,
                        help="Compare a fresh destination against a prior builder-owned catalog and its -data pair")
    parser.add_argument("--first-release", action="store_true",
                        help="Bootstrap judgement history when no accepted release carries one (recorded in the release)")
    parser.add_argument("--fixture-only", action="store_true",
                        help="Build a compact synthetic fixture catalog with zero dependency on external Phase 2 artifacts or ledger shards")
    parser.add_argument("--max-spine-churn-pct", type=float, default=None,
                        help="Override maximum allowed caused spine churn ratio in [0.0, 1.0] (default 0.02 or SPICYENTITIES_MAX_SPINE_CHURN_PCT)")
    parser.add_argument("--base-snapshot", type=Path, default=None,
                        help="Build incrementally from a frozen base snapshot directory via base_snapshot.load_base_snapshot()")
    parser.add_argument("--connectors", type=str, default=None,
                        help="Comma-separated connector module[:attr] specs to run against --base-snapshot via connector_engine.run_connectors()")
    parser.add_argument("--include-enclave-sources", action="store_true",
                        help="Allow enclave_only connectors when running with --base-snapshot")
    parser.add_argument("--ledger", type=Path, default=None,
                        help="Optional explicit ledger/ directory or entity-ids.jsonl path for --base-snapshot builds")
    args = parser.parse_args(argv)

    if args.write_declarations:
        proj = write_catalog_declarations()
        print(f"Wrote declarations to {proj}")

    if args.output is not None:
        from spicyentities.ddk_backend import DdkSeedCatalogBackend

        connector_list = (
            [c.strip() for c in args.connectors.split(",") if c.strip()]
            if args.connectors is not None
            else None
        )
        res = build_seed_release(
            args.output,
            backend=DdkSeedCatalogBackend(),
            data_dir=args.data_dir,
            docspec=args.docspec,
            overwrite=args.overwrite,
            first_release=args.first_release or args.fixture_only,
            previous_output=args.previous_output,
            retain_history_lock=args.retain_history_lock,
            history_manifest=args.history_manifest,
            history_sha256=args.history_sha256,
            fixture_only=args.fixture_only,
            max_spine_churn_pct=args.max_spine_churn_pct,
            base_snapshot=args.base_snapshot,
            connectors=connector_list,
            include_enclave_sources=args.include_enclave_sources,
            ledger_path=args.ledger,
        )
        print(
            json.dumps(
                {
                    "catalogDir": str(res.catalog_dir),
                    "dataDir": str(res.data_dir),
                    "catalogSelector": str(res.catalog_selector),
                    "dataSelector": str(res.data_selector),
                    "lockSha256": res.lock_sha256,
                    "catalogSha256": res.catalog_sha256,
                    "releaseId": res.release_id,
                    "datasets": len(res.bindings),
                },
                indent=2,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
