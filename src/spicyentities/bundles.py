"""Digest-pinned Phase 2 acquisition bundles: the inputs the landing reads.

`bundles/phase2.pin.json` names each consumed bundle file (a normalized
parquet table or a bundle's receipts file) by path, byte size and SHA-256,
with the upstream URL and capture time its receipts record. The bundles live
outside the repository, under the acquisition folder the pin names
(relative to the repository root; `SPICYENTITIES_BUNDLES_ROOT` overrides it).
Reading a file checks its bytes against the pin: a missing or changed file
refuses, as the RefSpec registry pins do. Replace a bundle file only together
with its pin (`python -m spicyentities.bundles pin`).
"""

from __future__ import annotations

import argparse
import io
import json
import os
import threading
from collections import OrderedDict
from collections.abc import Callable, Hashable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import wraps
from hashlib import sha256
from pathlib import Path
from typing import Any

from spicyentities.paths import REPO_ROOT

PIN_PATH = REPO_ROOT / "bundles/phase2.pin.json"
DEFAULT_ROOT = "../artifacts/spicyentities-phase2-20261204/acquisitions"

# name -> (bundle, path under the root, upstream URL or None, earliest capture its receipts record). None marks a
# file with no publisher endpoint: its origin is OWNER_FILES' provenance, never a guessed URL.
_P1_URL = "https://raw.githubusercontent.com/unitedstates/congress-legislators/feb08e19f01fbdb257645874b700e6f5ed24ccec/"
_P2_URL = "https://voteview.com/static/data/out/members/HSall_members.csv"
_P3_URL = "https://query.wikidata.org/sparql"
_P5_URL = "https://nces.ed.gov/ipeds/datacenter/data/"
_P4_GLEIF_URL = "https://api.gleif.org/api/v1/lei-records"
_P4_STACK_URL = "https://data.spicygov.ai/generations/"
_RL_INDEX_URL = "https://data.spicygov.ai/publication.v2.json"
_RL_OUT = "out-land3"  # LAND-3 re-extraction: E3 section 4 LDA episodes, section 2 committee cycles
_GB_WIKIDATA_URL = "https://qlever.dev/api/wikidata"
_USASPENDING_URL = "https://api.usaspending.gov/api/v2/recipient/"
_SEC_INSIDER_URL = "https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets"
_GB_CONGRESS_URL = "https://data.spicygov.ai/generations/committee-rosters/"
_CT_RELEASE_URL = ("https://congressional-data.spicygov.ai/viewer-publications/releases/"
                   "679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf/")
_GB_COURTS_URL = "https://raw.githubusercontent.com/freelawproject/courts-db/152dd09f55a920c8a176d2c092765521698a228a/"  # the relationship bundle of the latest landed package (each package keeps its own folder)
BUNDLE_FILES: Mapping[str, tuple[str, str, str | None, str]] = {
    "p1-receipts": ("P1", "P1/RECEIPTS.json", _P1_URL, "2026-12-04T19:29:43Z"),
    "p1-people": ("P1", "P1/bundle/people.parquet", _P1_URL, "2026-12-04T19:29:43Z"),
    "p1-identifiers": ("P1", "P1/bundle/entity_identifiers.parquet", _P1_URL, "2026-12-04T19:29:43Z"),
    "p1-judgements": ("P1", "P1/bundle/crosswalk_judgements.parquet", _P1_URL, "2026-12-04T19:29:43Z"),
    "p1-judgements-held": ("P1", "P1/bundle/crosswalk_judgements_held.parquet", _P1_URL, "2026-12-04T19:29:43Z"),
    "p2-receipts": ("P2", "P2/RECEIPTS.json", _P2_URL, "2026-12-04T19:29:44Z"),
    "p2-identifiers": ("P2", "P2/out/entity_identifiers_candidates.parquet", _P2_URL, "2026-12-04T19:29:44Z"),
    "p2-judgements": ("P2", "P2/out/judgement_candidates.parquet", _P2_URL, "2026-12-04T19:29:44Z"),
    # P2's hand check of DIME's ICPSRs against Voteview (the ICPSR issuer): the evidence for the negatives.
    "p2-voteview-dime-flags": ("P2", "P2/out/flag_voteview_vs_dime_icpsr.csv", _P2_URL, "2026-12-04T19:29:44Z"),
    "p3-receipts": ("P3", "P3/RECEIPTS.json", _P3_URL, "2026-12-04T19:35:44Z"),
    "p3-identifiers": ("P3", "P3/bundle/entity_identifiers.parquet", _P3_URL, "2026-12-04T19:35:44Z"),
    "p3-identifiers-held": ("P3", "P3/bundle/entity_identifiers_held.parquet", _P3_URL, "2026-12-04T19:35:44Z"),
    "p3-judgements": ("P3", "P3/bundle/crosswalk_judgements.parquet", _P3_URL, "2026-12-04T19:35:44Z"),
    "p3-judgements-held": ("P3", "P3/bundle/crosswalk_judgements_held.parquet", _P3_URL, "2026-12-04T19:35:44Z"),
    "p5-receipts": ("P5", "P5/receipts.jsonl", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-institutions": ("P5", "P5/tables/institutions.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-identifiers": ("P5", "P5/tables/identifiers.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-aliases": ("P5", "P5/tables/aliases.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-edges": ("P5", "P5/tables/edges.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-lifecycle": ("P5", "P5/tables/lifecycle.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-judgements": ("P5", "P5/tables/crosswalk_judgements.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-transitive": ("P5", "P5/tables/transitive_ror_ipeds_via_wikidata.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-reuse": ("P5", "P5/tables/ipeds_unitid_reuse_candidates.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p4-receipts-edgar": ("P4", "P4/raw/gleif-RA000665-edgar-20261204/receipts.jsonl", _P4_GLEIF_URL,
                          "2026-12-04T19:31:38Z"),
    "p4-receipts-fdic": ("P4", "P4/raw/gleif-RA000744-fdic-20261204/receipts.jsonl", _P4_GLEIF_URL,
                         "2026-12-04T19:31:03Z"),
    "p4-receipts-stack": ("P4", "P4/raw/spicyregs-parquet-20261204/receipts.jsonl", _P4_STACK_URL,
                          "2026-12-04T19:32:29Z"),
    "p4-sam-entities": ("P4", "P4/raw/spicyregs-parquet-20261204/sam_entities.parquet",
                        "https://data.spicygov.ai/generations/sam-entities/"
                        "cefabb0dcf8dcc2b3b8ba929a3d3bb7dac0b18fd62a3c4bcd5552cdce18b9b82/sam_entities.parquet",
                        "2026-12-04T19:32:29Z"),
    "sam-agency-review": ("SAM-REVIEW", "sam-agency-review.json", None, "2026-12-20T16:19:00Z"),
    "p4-fec-master": ("P4", "P4/raw/spicyregs-parquet-20261204/fec_committees.parquet", _P4_STACK_URL,
                      "2026-12-04T19:32:29Z"),
    "p4-fec-history": ("P4", "P4/raw/spicyregs-parquet-20261204/fec_committee_history.parquet", _P4_STACK_URL,
                       "2026-12-04T19:32:30Z"),
    "p4-identifiers": ("P4", "P4/out/entity_identifiers_candidates.parquet", _P4_STACK_URL, "2026-12-04T19:31:03Z"),
    "p4-judgements": ("P4", "P4/out/crosswalk_judgement_candidates.parquet", _P4_GLEIF_URL, "2026-12-04T19:31:03Z"),
    "p4-gleif": ("P4", "P4/out/gleif_records_flat.parquet", _P4_GLEIF_URL, "2026-12-04T19:31:03Z"),
    "p4-ein-irs527": ("P4", "P4/out/ein_entity_identifiers_irs527.parquet", _P4_STACK_URL, "2026-12-04T19:32:29Z"),
    # Standing relationships (RL0-RL3): the spicy-regs publication index and the receipts that tie each
    # consumed table to its index entry, then the extraction's edges and mentions (relationships.extract).
    "rl-publication-index": ("RL0", "RL0/raw/spicyregs-parquet-20261204/publication.v2.json", _RL_INDEX_URL,
                             "2026-12-05T04:11:22Z"),
    "rl-receipts": ("RL0", "RL0/raw/spicyregs-parquet-20261204/receipts.jsonl", _P4_STACK_URL, "2026-12-05T04:11:22Z"),
    "rl-edges": ("RL0", f"RL0/{_RL_OUT}/relationship_edges.parquet", _P4_STACK_URL, "2026-12-05T04:11:22Z"),
    "rl-mentions": ("RL0", f"RL0/{_RL_OUT}/relationship_mentions.parquet", _P4_STACK_URL, "2026-12-05T04:11:22Z"),
    # Pre-resolution review rows (principal-committee conflicts, LDA termination anomalies, unnormalizable names).
    "rl-review": ("RL0", f"RL0/{_RL_OUT}/relationship_review.parquet", _P4_STACK_URL, "2026-12-05T04:11:22Z"),
    # E3 section 2's landing gate: each FEC committee's first and last filing cycle (fec_committee_history).
    "rl-committee-cycles": ("RL0", f"RL0/{_RL_OUT}/committee_cycles.parquet", _P4_STACK_URL, "2026-12-05T04:11:22Z"),
    # Government bodies (GOV-B, plans/gov-bodies.md GB3/GB4): the agency LCNAF batch the view seals 79 of.
    "gb-receipts": ("GOV-B", "GOV-B/RECEIPTS.json", _GB_WIKIDATA_URL, "2026-12-05T01:44:00Z"),
    "gb-agency-lcnaf-batch1": ("GOV-B", "GOV-B/bundle/agency-lcnaf/agency_lcnaf_batch1_top100.parquet",
                               _GB_WIKIDATA_URL, "2026-12-05T01:44:00Z"),
    # Committees (congress.gov systemCodes, D9) and courts (CourtListener ids, D8).
    "gb-committee-entities": ("GOV-B", "GOV-B/bundle/committees/committee_entities.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-labels": ("GOV-B", "GOV-B/bundle/committees/committee_labels.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-judgements": ("GOV-B", "GOV-B/bundle/committees/crosswalk_judgements.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-lcnaf-multi": ("GOV-B", "GOV-B/bundle/committees/lcnaf_multi_id_codes.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-parents": ("GOV-B", "GOV-B/bundle/committees/parent_disagreements.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-queue": ("GOV-B", "GOV-B/bundle/committees/review_queue.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-exceptions": ("GOV-B", "GOV-B/bundle/committees/derivation_exceptions.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-era": ("GOV-B", "GOV-B/bundle/committees/era_corroboration.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-court-entities": ("GOV-B", "GOV-B/bundle/courts/court_entities.parquet", _GB_COURTS_URL, "2026-12-05T01:44:00Z"),
    "gb-court-judgements": ("GOV-B", "GOV-B/bundle/courts/crosswalk_judgements.parquet", _GB_COURTS_URL, "2026-12-05T01:44:00Z"),
    "gov-unit-sources": ("GOV-UNITS", "GOV-UNITS/2026-12-20-v1.json", None, "2026-12-20T17:17:52Z"),
    "official-tenures": ("OFFICIAL-TENURES", "OFFICIAL-TENURES/tenures.parquet", None, "2026-12-20T16:21:35Z"),
    "gb-court-fjc-labels": ("GOV-B", "GOV-B/bundle/courts/fjc_label_mapping.parquet", _GB_COURTS_URL, "2026-12-05T01:44:00Z"),
    "gb-court-queue": ("GOV-B", "GOV-B/bundle/courts/review_queue.parquet", _GB_COURTS_URL, "2026-12-05T01:44:00Z"),
    # ss-bq2g reviewed organization evidence and decisions.
    "comment-organizations": ("ORG-COMMENT-REVIEW", "ORG-COMMENT-REVIEW/2026-12-15-landed.json", None, "2026-12-15T21:29:00Z"),
    "comment-nonprofits": ("ORG-COMMENT-REVIEW", "ORG-COMMENT-REVIEW/2026-12-16-nonprofits-distinct.json", None, "2026-12-16T04:27:51Z"),
    "comment-filer-leads": ("ORG-COMMENT-REVIEW", "ORG-COMMENT-REVIEW/2026-12-16-nonprofit-leads.json", None, "2026-12-16T05:45:46Z"),
    "election-nonprofits": ("ORG-COMMENT-REVIEW", "ORG-COMMENT-REVIEW/2026-12-20-election-nonprofits.json", None, "2026-12-20T16:31:24Z"),
    "approved-filers": ("ORG-COMMENT-REVIEW", "ORG-COMMENT-REVIEW/2026-12-20-approved-filers.json", None, "2026-12-20T18:38:54Z"),
    # R14: the owner's Category A re-verification, the evidence its adjudicated rows cite. F5: an owner
    # adjudication file, not a fetch: it has no publisher URL (the FEC page it once named is one of its citations).
    "est-a-reverify": ("EST", "EST/A-REVERIFY.md", None, "2026-12-05T12:00:00Z"),
    # ss-scgs: the owner's Heffernan ruling (ESTIMATE.md v3, "Owner rulings") and the precision gate's inputs: the
    # estimate artifact and the four label files its per-stratum counts derive from (produced, never fetched).
    "est-estimate-md": ("EST", "EST/ESTIMATE.md", None, "2026-12-05T12:00:00Z"),
    "est-v3": ("EST", "EST/estimate-v3.json", None, "2026-12-06T00:05:38Z"),
    "est-labels-a": ("LBL-A", "LBL-A/labels.jsonl", None, "2026-12-05T12:00:00Z"),
    "est-labels-b": ("LBL-B", "LBL-B/labels.jsonl", None, "2026-12-05T12:00:00Z"),
    "est-b2-labels-a": ("EST", "EST/topup-b2/arm-A-labels.jsonl", None, "2026-12-05T18:35:00Z"),
    "est-b2-labels-b": ("EST", "EST/topup-b2/arm-B-labels.jsonl", None, "2026-12-05T18:18:00Z"),
    # RL5: USAspending ultimate parents (ACQ-RL5 landing bundle; its RECEIPTS.json pins every input and output),
    # rebuilt with the follow-up children's profiles (followup-children, fetched to 2026-12-06T01:56:52Z) as a
    # second profile source into out-followup/; the first build's out/ stays as the earlier releases pinned it.
    "rl5-receipts": ("ACQ-RL5", "ACQ-RL5/out-followup/RECEIPTS.json", _USASPENDING_URL, "2026-12-06T01:56:52Z"),
    "rl5-edges": ("ACQ-RL5", "ACQ-RL5/out-followup/rl5_ultimate_parent_edges.parquet", _USASPENDING_URL, "2026-12-06T01:56:52Z"),
    "rl5-held": ("ACQ-RL5", "ACQ-RL5/out-followup/rl5_held_edges.parquet", _USASPENDING_URL, "2026-12-06T01:56:52Z"),
    "rl5-review": ("ACQ-RL5", "ACQ-RL5/out-followup/rl5_review_queue.parquet", _USASPENDING_URL, "2026-12-06T01:56:52Z"),
    "rl5-endpoints": ("ACQ-RL5", "ACQ-RL5/out-followup/rl5_endpoint_ueis.parquet", _USASPENDING_URL, "2026-12-06T01:56:52Z"),
    "rl5-summary": ("ACQ-RL5", "ACQ-RL5/out-followup/rl5_summary.json", _USASPENDING_URL, "2026-12-06T01:56:52Z"),
    # E3 section 7's landing gate: city and state of each UnitID reuse candidate in every IPEDS HD year, read from
    # the P5 raw HD zips (each verified against P5/receipts.jsonl) by LAND-3/s7/unitid_locations.py.
    "land3-unitid-locations": ("LAND-3", "LAND-3/s7/unitid_locations.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    # RL4: SEC Forms 3/4/5 standing roles, four quarters 2025q4-2026q3 (ACQ-RL4).
    "rl4-receipts": ("ACQ-RL4", "ACQ-RL4/RECEIPTS.json", _SEC_INSIDER_URL, "2026-12-05T04:21:55Z"),
    "rl4-standing-edges": ("ACQ-RL4", "ACQ-RL4/out/rl4_standing_role_edges.parquet", _SEC_INSIDER_URL,
                           "2026-12-05T04:21:55Z"),
    "rl4-issuer-ciks": ("ACQ-RL4", "ACQ-RL4/out/rl4_issuer_ciks.parquet", _SEC_INSIDER_URL, "2026-12-05T04:21:55Z"),
    "rl4-filing-edges": ("ACQ-RL4", "ACQ-RL4/out/rl4_filing_role_edges.parquet", _SEC_INSIDER_URL,
                         "2026-12-05T04:21:55Z"),
    # Witness bridge S1 (plans/witness-s1.md, ss-39zl): spicy-regs' person-identity-decisions generation f6ca49bb, the
    # publication index naming it, the CT release 679a3112 files the witness_key classification reads (the newest
    # release data.spicygov.ai/pins/archive-releases.json lists), and the rule's unpublished quarantined partition.
    "wit-receipts": ("WIT-S1", "WIT-S1/RECEIPTS.json", _P4_STACK_URL, "2026-12-06T07:07:58Z"),
    "wit-decisions": ("WIT-S1", "WIT-S1/raw/person_identity_decisions.parquet", _P4_STACK_URL, "2026-12-06T07:07:58Z"),
    "wit-publication-index": ("WIT-S1", "WIT-S1/raw/publication.v2.json", _RL_INDEX_URL, "2026-12-06T07:07:58Z"),
    "wit-ct-manifest": ("WIT-S1", "WIT-S1/raw/ct-release-679a3112/manifest.json", _CT_RELEASE_URL, "2026-12-06T07:09:14Z"),
    "wit-ct-witnesses": ("WIT-S1", "WIT-S1/raw/ct-release-679a3112/witnesses.parquet", _CT_RELEASE_URL,
                         "2026-12-06T07:09:14Z"),
    "wit-ct-witness-key-map": ("WIT-S1", "WIT-S1/raw/ct-release-679a3112/witness_key_map.parquet", _CT_RELEASE_URL,
                               "2026-12-06T07:09:15Z"),
    "wit-ct-meetings": ("WIT-S1", "WIT-S1/raw/ct-release-679a3112/meetings.parquet", _CT_RELEASE_URL,
                        "2026-12-06T07:09:16Z"),
    # Not a fetch: the ss-39zl run's own quarantined output (spicy-regs never published it); RECEIPTS.json records
    # where it was copied from. Its time is the file's, as produced.
    "wit-quarantine": ("WIT-S1", "WIT-S1/raw/spicy-regs-quarantine/ss-39zl-quarantined-v2.json", None,
                       "2026-11-27T20:09:00Z"),
    # ss-i77f: the owner's 20-pair stratified audit and ratification of person-identity-review/1 (20/20 SAME, 3,370
    # accepted pairs), read by the precision gate to cover the witness stratum.
    "wit-audit-20": ("WIT-AUDIT", "WIT-AUDIT/AUDIT-20.md", None, "2026-12-05T12:00:00Z"),
    # Voteview re-acquisition (ss-djo9, voteview@2026-12-06): pinned additively beside P2 so prior voteview@2026-11-30
    # judgements stay byte-identical while the fresh edition's baseline and identity additions (Tedford, Hern Senate) land.
    "voteview-r2-receipts": ("VOTEVIEW-R2", "VOTEVIEW-R2/RECEIPTS.json", _P2_URL, "2026-12-06T11:39:52Z"),
    "voteview-r2-members": ("VOTEVIEW-R2", "VOTEVIEW-R2/raw/fetch-20261206/HSall_members.csv", _P2_URL,
                            "2026-12-06T11:39:52Z"),
    "voteview-r2-diff": ("VOTEVIEW-R2", "VOTEVIEW-R2/diff-vs-pin.json", _P2_URL, "2026-12-06T11:39:52Z"),
    # Wave 2 (ss-szz0, seed-v32): CourtListener + SCDB judicial identity bridges and non-Article-III federal judges,
    # plus CT release 679a3112 people.parquet and the 50-pair stratified blind audit for person-identity-review/2.
    "cl-scdb-receipts": ("CL-SCDB", "CL-SCDB/RECEIPTS.json", _P4_STACK_URL, "2026-12-08T08:12:18Z"),
    "cl-scdb-fjc-bridge": ("CL-SCDB", "CL-SCDB/out/cl_fjc_bridge.parquet", _P4_STACK_URL, "2026-12-08T08:12:18Z"),
    "cl-scdb-scotus-bridge": ("CL-SCDB", "CL-SCDB/out/scdb_scotus_bridge.parquet", _P4_STACK_URL,
                              "2026-12-08T08:12:18Z"),
    "cl-scdb-non-a3-people": ("CL-SCDB", "CL-SCDB/out/non_a3_people.parquet", _P4_STACK_URL, "2026-12-08T08:12:18Z"),
    "cl-scdb-held": ("CL-SCDB", "CL-SCDB/out/held_candidates.parquet", _P4_STACK_URL, "2026-12-08T08:12:18Z"),
    "wit-ct-people": ("WIT-S1", "WIT-S1/raw/ct-people-679a3112.parquet", _CT_RELEASE_URL, "2026-12-08T08:05:00Z"),
    "wit-audit-v2": ("WIT-S1", "WIT-S1/audit/person-identity-review-v2-audit.json", None, "2026-12-08T08:05:00Z"),
    # Wave 3A (ss-uwj0, seed-v33): Civilian U.S. Senate Presidential Nominations, spine links, executive officials,
    # confirmed appointed_to edges, and 4 blind-audit JSON files.
    "nom-receipts": ("NOMINATIONS", "NOMINATIONS/RECEIPTS.json", _P4_STACK_URL, "2026-12-08T11:20:00Z"),
    "nom-parsed": ("NOMINATIONS", "NOMINATIONS/out/parsed_nominations.parquet", _P4_STACK_URL, "2026-12-08T11:20:00Z"),
    "nom-intra-links": ("NOMINATIONS", "NOMINATIONS/out/nom_intra_links.parquet", _P4_STACK_URL, "2026-12-08T11:20:00Z"),
    "nom-fjc-links": ("NOMINATIONS", "NOMINATIONS/out/nom_fjc_links.parquet", _P4_STACK_URL, "2026-12-08T11:20:00Z"),
    "nom-bio-links": ("NOMINATIONS", "NOMINATIONS/out/nom_bio_links.parquet", _P4_STACK_URL, "2026-12-08T11:20:00Z"),
    "nom-non-a3-links": ("NOMINATIONS", "NOMINATIONS/out/nom_non_a3_links.parquet", _P4_STACK_URL, "2026-12-08T11:20:00Z"),
    "nom-executive-officials": ("NOMINATIONS", "NOMINATIONS/out/executive_officials.parquet", _P4_STACK_URL,
                                "2026-12-08T11:20:00Z"),
    "nom-appointed-to-edges": ("NOMINATIONS", "NOMINATIONS/out/appointed_to_edges.parquet", _P4_STACK_URL,
                               "2026-12-08T11:20:00Z"),
    "nom-appointed-to-mentions": ("NOMINATIONS", "NOMINATIONS/out/appointed_to_mentions.parquet", _P4_STACK_URL,
                                  "2026-12-08T11:20:00Z"),
    "nom-held-candidates": ("NOMINATIONS", "NOMINATIONS/out/held_candidates.parquet", _P4_STACK_URL,
                            "2026-12-08T11:20:00Z"),
    "nom-audit-intra": ("NOMINATIONS", "NOMINATIONS/audit/nom_intra_audit.json", None, "2026-12-08T11:20:00Z"),
    "nom-audit-fjc": ("NOMINATIONS", "NOMINATIONS/audit/nom_fjc_audit.json", None, "2026-12-08T11:20:00Z"),
    "nom-audit-bio": ("NOMINATIONS", "NOMINATIONS/audit/nom_bio_audit.json", None, "2026-12-08T11:20:00Z"),
    "nom-audit-nona3": ("NOMINATIONS", "NOMINATIONS/audit/nom_nona3_audit.json", None, "2026-12-08T11:20:00Z"),
    # Wave 3B (ss-uwj0, seed-v33): Full Registered Senate LDA Lobbyists, revolving-door former_official_of edges,
    # Unchanged outputs keep their sealed paths. ss-kykh writes the reviewed delta beside them.
    "lda-audit-alias": ("LDA-REVIEW", "lda-review.json", None, "2026-12-20T16:10:51Z"),
    "lda-lobbyists-dedupe-alias": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/review-ss-kykh/out/lda_dedupe_alias.parquet",
                                   _P4_STACK_URL, "2026-12-20T16:12:15Z"),
    "lda-lobbyists-receipts": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/review-ss-kykh/RECEIPTS.json", _P4_STACK_URL, "2026-12-20T16:12:15Z"),
    "lda-lobbyists-people": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/review-ss-kykh/out/lda_lobbyist_people.parquet", _P4_STACK_URL,
                             "2026-12-20T16:12:15Z"),
    "lda-lobbyists-memberships": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/review-ss-kykh/out/lda_lobbyist_memberships.parquet",
                                  _P4_STACK_URL, "2026-12-20T16:12:15Z"),
    "lda-lobbyists-dedupe-corrob": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/out/lda_dedupe_corrob.parquet", _P4_STACK_URL,
                                    "2026-12-08T11:17:37Z"),
    "lda-lobbyists-dedupe-midname": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/out/lda_dedupe_midname.parquet", _P4_STACK_URL,
                                     "2026-12-08T11:17:37Z"),
    "lda-lobbyists-bioguide-moc": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/out/lda_bioguide_moc.parquet", _P4_STACK_URL,
                                   "2026-12-08T11:17:37Z"),
    "lda-lobbyists-errors": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/out/error_lobbyists.parquet", _P4_STACK_URL,
                             "2026-12-08T11:17:37Z"),
    "lda-lobbyists-held": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/review-ss-kykh/out/held_candidates.parquet", _P4_STACK_URL,
                           "2026-12-20T16:12:15Z"),
    "lda-lobbyists-former-official-edges": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/out/former_official_edges.parquet",
                                            _P4_STACK_URL, "2026-12-08T11:17:37Z"),
    "lda-lobbyists-former-official-mentions": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/out/former_official_mentions.parquet",
                                               _P4_STACK_URL, "2026-12-08T11:17:37Z"),
    "lda-audit-corrob-high": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/audit/lda_corrob_high_audit.json", None,
                              "2026-12-08T11:17:37Z"),
    "lda-audit-full-mid": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/audit/lda_full_mid_audit.json", None,
                           "2026-12-08T11:17:37Z"),
    "lda-audit-bio-moc": ("LDA-LOBBYISTS", "LDA-LOBBYISTS/audit/lda_bio_moc_audit.json", None,
                          "2026-12-08T11:17:37Z"),
    # Wave 3C (ss-uwj0, seed-v33): Link-only CT Federal Civilian Official Witnesses (+0 new ledger IDs) and
    # 3 blind-audit JSON files.
    "ct-officials-receipts": ("CT-OFFICIALS", "CT-OFFICIALS/RECEIPTS.json", _CT_RELEASE_URL, "2026-12-08T11:02:13Z"),
    "ct-officials-bio-links": ("CT-OFFICIALS", "CT-OFFICIALS/out/ct_bio_links.parquet", _CT_RELEASE_URL,
                               "2026-12-08T11:02:13Z"),
    "ct-officials-fjc-links": ("CT-OFFICIALS", "CT-OFFICIALS/out/ct_fjc_links.parquet", _CT_RELEASE_URL,
                               "2026-12-08T11:02:13Z"),
    "ct-officials-nom-links": ("CT-OFFICIALS", "CT-OFFICIALS/out/ct_nom_links.parquet", _CT_RELEASE_URL,
                               "2026-12-08T11:02:13Z"),
    "ct-officials-bio-audit": ("CT-OFFICIALS", "CT-OFFICIALS/audit/ct_bio_audit.json", None, "2026-12-08T11:02:13Z"),
    "ct-officials-fjc-audit": ("CT-OFFICIALS", "CT-OFFICIALS/audit/ct_fjc_audit.json", None, "2026-12-08T11:02:13Z"),
    "ct-officials-nom-audit": ("CT-OFFICIALS", "CT-OFFICIALS/audit/ct_nom_audit.json", None, "2026-12-08T11:02:13Z"),
    # Wave 4A-1 (ss-si6u, seed-v34): Public FEC Federal Candidates (hard 11-column PII allowlist, Splink +
    # anti-chaining cross-campaign dedupe, seed-v33 spine alignment, and 2 blind-audit JSON files).
    "fec-candidates-receipts": ("FEC-CANDIDATES", "FEC-CANDIDATES/RECEIPTS.json", _P4_STACK_URL, "2026-12-08T14:00:00Z"),
    "fec-candidates-people": ("FEC-CANDIDATES", "FEC-CANDIDATES/out/fec_candidate_people.parquet", _P4_STACK_URL,
                              "2026-12-08T14:00:00Z"),
    "fec-candidates-memberships": ("FEC-CANDIDATES", "FEC-CANDIDATES/out/fec_candidate_memberships.parquet",
                                   _P4_STACK_URL, "2026-12-08T14:00:00Z"),
    "fec-candidates-dedupe-links": ("FEC-CANDIDATES", "FEC-CANDIDATES/out/fec_candidate_dedupe_links.parquet",
                                    _P4_STACK_URL, "2026-12-08T14:00:00Z"),
    "fec-candidates-spine-links": ("FEC-CANDIDATES", "FEC-CANDIDATES/out/fec_candidate_spine_links.parquet",
                                   _P4_STACK_URL, "2026-12-08T14:00:00Z"),
    "fec-candidates-held": ("FEC-CANDIDATES", "FEC-CANDIDATES/out/held_candidates.parquet", _P4_STACK_URL,
                            "2026-12-08T14:00:00Z"),
    "fec-candidates-dedupe-audit": ("FEC-CANDIDATES", "FEC-CANDIDATES/audit/fec-dedupe-audit.json", None,
                                    "2026-12-08T14:00:00Z"),
    "fec-candidates-spine-link-audit": ("FEC-CANDIDATES", "FEC-CANDIDATES/audit/fec-spine-link-audit.json", None,
                                        "2026-12-08T14:00:00Z"),
    # Wave 2A (seed-v35): Link-only 6-stratum CT Witness Expansion (+0 new ledger IDs) and 6 blind-audit JSONs.
    "wl2-receipts": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/RECEIPTS.json", _CT_RELEASE_URL, "2026-12-08T17:35:00Z"),
    "wl2-bioguide-recovery": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/out/wl2_bioguide_recovery.parquet", _CT_RELEASE_URL,
                              "2026-12-08T17:35:00Z"),
    "wl2-former-moc-links": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/out/wl2_former_moc_links.parquet", _CT_RELEASE_URL,
                             "2026-12-08T17:35:00Z"),
    "wl2-nominee-position-links": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/out/wl2_nominee_position_links.parquet",
                                   _CT_RELEASE_URL, "2026-12-08T17:35:00Z"),
    "wl2-courtlistener-links": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/out/wl2_courtlistener_links.parquet",
                                _CT_RELEASE_URL, "2026-12-08T17:35:00Z"),
    "wl2-lda-links": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/out/wl2_lda_links.parquet", _CT_RELEASE_URL,
                      "2026-12-08T17:35:00Z"),
    "wl2-fec-candidate-links": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/out/wl2_fec_candidate_links.parquet",
                                _CT_RELEASE_URL, "2026-12-08T17:35:00Z"),
    "wl2-bioguide-recovery-audit": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/audit/wl2_bioguide_recovery_audit.json", None,
                                    "2026-12-08T17:35:00Z"),
    "wl2-former-moc-audit": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/audit/wl2_former_moc_audit.json", None,
                             "2026-12-08T17:35:00Z"),
    "wl2-nominee-position-audit": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/audit/wl2_nominee_position_audit.json", None,
                                   "2026-12-08T17:35:00Z"),
    "wl2-courtlistener-audit": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/audit/wl2_courtlistener_audit.json", None,
                                "2026-12-08T17:35:00Z"),
    "wl2-lda-audit": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/audit/wl2_lda_audit.json", None,
                      "2026-12-08T17:35:00Z"),
    "wl2-fec-candidate-audit": ("WITNESS-LINKS-V2", "WITNESS-LINKS-V2/audit/wl2_fec_candidate_audit.json", None,
                                "2026-12-08T17:35:00Z"),
    # Wave 2B (seed-v35): Corroborated Public Witness Mint (Tier 2C public officials & Tier 2D repeat/bio witnesses),
    # internal L1 witness_public_mint_admissions table, and 2 blind-audit JSONs.
    "wit-public-mint-receipts": ("WITNESS-PUBLIC-MINT", "WITNESS-PUBLIC-MINT/RECEIPTS.json", _CT_RELEASE_URL,
                                 "2026-12-08T17:55:00Z"),
    "wit-public-mint-people": ("WITNESS-PUBLIC-MINT", "WITNESS-PUBLIC-MINT/out/witness_public_mint_people.parquet",
                               _CT_RELEASE_URL, "2026-12-08T17:55:00Z"),
    "wit-public-mint-memberships": ("WITNESS-PUBLIC-MINT",
                                    "WITNESS-PUBLIC-MINT/out/witness_public_mint_memberships.parquet",
                                    _CT_RELEASE_URL, "2026-12-08T17:55:00Z"),
    "wit-public-mint-dedupe-links": ("WITNESS-PUBLIC-MINT",
                                     "WITNESS-PUBLIC-MINT/out/witness_public_mint_dedupe_links.parquet",
                                     _CT_RELEASE_URL, "2026-12-08T17:55:00Z"),
    "wit-public-mint-admissions": ("WITNESS-PUBLIC-MINT",
                                   "WITNESS-PUBLIC-MINT/out/witness_public_mint_admissions.parquet",
                                   _CT_RELEASE_URL, "2026-12-08T17:55:00Z"),
    "wit-public-mint-held": ("WITNESS-PUBLIC-MINT", "WITNESS-PUBLIC-MINT/out/held_witness_candidates.parquet",
                             _CT_RELEASE_URL, "2026-12-08T17:55:00Z"),
    "wit-public-mint-official-dedupe-audit": ("WITNESS-PUBLIC-MINT",
                                              "WITNESS-PUBLIC-MINT/audit/wpm_official_dedupe_audit.json",
                                              None, "2026-12-08T17:55:00Z"),
    "wit-public-mint-repeat-dedupe-audit": ("WITNESS-PUBLIC-MINT",
                                            "WITNESS-PUBLIC-MINT/audit/wpm_repeat_dedupe_audit.json",
                                            None, "2026-12-08T17:55:00Z"),
    # Wave 3 (seed-v36): Witness Bio-Signal & Verified 3B-A Expansion (Slice 3A link-only bridges + Slice 3B
    # corroborated bio-repeat & 3B-A verified disclosure mints, zero-PII verified, 6 100%-census blind audits).
    "wit-bio-exp-receipts": ("WITNESS-BIO-EXPANSION", "WITNESS-BIO-EXPANSION/RECEIPTS.json", _CT_RELEASE_URL,
                             "2026-12-09T00:00:00Z"),
    "wit-bio-exp-contact-hmac-links": ("WITNESS-BIO-EXPANSION",
                                       "WITNESS-BIO-EXPANSION/out/wbe_contact_hmac_links.parquet",
                                       _CT_RELEASE_URL, "2026-12-09T00:00:00Z"),
    "wit-bio-exp-domain-bar-orcid-links": ("WITNESS-BIO-EXPANSION",
                                           "WITNESS-BIO-EXPANSION/out/wbe_domain_bar_orcid_links.parquet",
                                           _CT_RELEASE_URL, "2026-12-09T00:00:00Z"),
    "wit-bio-exp-3ba-career-org-links": ("WITNESS-BIO-EXPANSION",
                                         "WITNESS-BIO-EXPANSION/out/wbe_3ba_career_org_links.parquet",
                                         _CT_RELEASE_URL, "2026-12-09T00:00:00Z"),
    "wit-bio-exp-mint-people": ("WITNESS-BIO-EXPANSION", "WITNESS-BIO-EXPANSION/out/wbe_mint_people.parquet",
                                _CT_RELEASE_URL, "2026-12-09T00:00:00Z"),
    "wit-bio-exp-mint-memberships": ("WITNESS-BIO-EXPANSION",
                                     "WITNESS-BIO-EXPANSION/out/wbe_mint_memberships.parquet",
                                     _CT_RELEASE_URL, "2026-12-09T00:00:00Z"),
    "wit-bio-exp-hmac-repeat-dedupe-links": ("WITNESS-BIO-EXPANSION",
                                             "WITNESS-BIO-EXPANSION/out/wbe_hmac_repeat_dedupe_links.parquet",
                                             _CT_RELEASE_URL, "2026-12-09T00:00:00Z"),
    "wit-bio-exp-mint-admissions": ("WITNESS-BIO-EXPANSION",
                                    "WITNESS-BIO-EXPANSION/out/wbe_mint_admissions.parquet",
                                    _CT_RELEASE_URL, "2026-12-09T00:00:00Z"),
    "wit-bio-exp-held": ("WITNESS-BIO-EXPANSION", "WITNESS-BIO-EXPANSION/out/wbe_held_candidates.parquet",
                         _CT_RELEASE_URL, "2026-12-09T00:00:00Z"),
    "wit-bio-exp-contact-hmac-audit": ("WITNESS-BIO-EXPANSION",
                                       "WITNESS-BIO-EXPANSION/audit/wbe_contact_hmac_ct_audit.json",
                                       None, "2026-12-09T03:10:00Z"),
    "wit-bio-exp-domain-bar-orcid-ct-audit": ("WITNESS-BIO-EXPANSION",
                                              "WITNESS-BIO-EXPANSION/audit/wbe_domain_bar_orcid_ct_audit.json",
                                              None, "2026-12-09T03:10:00Z"),
    "wit-bio-exp-domain-bar-orcid-lda-audit": ("WITNESS-BIO-EXPANSION",
                                               "WITNESS-BIO-EXPANSION/audit/wbe_domain_bar_orcid_lda_audit.json",
                                               None, "2026-12-09T03:10:00Z"),
    "wit-bio-exp-3ba-career-org-ct-audit": ("WITNESS-BIO-EXPANSION",
                                            "WITNESS-BIO-EXPANSION/audit/wbe_3ba_career_org_ct_audit.json",
                                            None, "2026-12-09T03:10:00Z"),
    "wit-bio-exp-3ba-career-org-lda-audit": ("WITNESS-BIO-EXPANSION",
                                             "WITNESS-BIO-EXPANSION/audit/wbe_3ba_career_org_lda_audit.json",
                                             None, "2026-12-09T03:10:00Z"),
    "wit-bio-exp-hmac-repeat-dedupe-audit": ("WITNESS-BIO-EXPANSION",
                                             "WITNESS-BIO-EXPANSION/audit/wbe_hmac_repeat_dedupe_audit.json",
                                             None, "2026-12-09T03:10:00Z"),
    # Wave 4 (seed-v37): All Clean Human Congressional Witness Public Mint (Pass 1 existing-person links +
    # Pass 2 Louvain/Leiden intra-witness dedupe + Pass 3 clean single-hearing public mint, zero-PII verified,
    # 5 merge-bearing blind audits + 100-row single-hearing hygiene audit).
    "wit-all-mint-receipts": ("WITNESS-ALL-PUBLIC-MINT", "WITNESS-ALL-PUBLIC-MINT/RECEIPTS.json", _CT_RELEASE_URL,
                              "2026-12-09T05:00:00Z"),
    "wit-all-mint-existing-links": ("WITNESS-ALL-PUBLIC-MINT",
                                    "WITNESS-ALL-PUBLIC-MINT/out/wapm_existing_links.parquet",
                                    _CT_RELEASE_URL, "2026-12-09T05:00:00Z"),
    "wit-all-mint-people": ("WITNESS-ALL-PUBLIC-MINT", "WITNESS-ALL-PUBLIC-MINT/out/wapm_mint_people.parquet",
                            _CT_RELEASE_URL, "2026-12-09T05:00:00Z"),
    "wit-all-mint-memberships": ("WITNESS-ALL-PUBLIC-MINT",
                                 "WITNESS-ALL-PUBLIC-MINT/out/wapm_mint_memberships.parquet",
                                 _CT_RELEASE_URL, "2026-12-09T05:00:00Z"),
    "wit-all-mint-dedupe-links": ("WITNESS-ALL-PUBLIC-MINT",
                                  "WITNESS-ALL-PUBLIC-MINT/out/wapm_dedupe_links.parquet",
                                  _CT_RELEASE_URL, "2026-12-09T05:00:00Z"),
    "wit-all-mint-admissions": ("WITNESS-ALL-PUBLIC-MINT",
                                "WITNESS-ALL-PUBLIC-MINT/out/wapm_mint_admissions.parquet",
                                _CT_RELEASE_URL, "2026-12-09T05:00:00Z"),
    "wit-all-mint-held": ("WITNESS-ALL-PUBLIC-MINT", "WITNESS-ALL-PUBLIC-MINT/out/wapm_held_candidates.parquet",
                          _CT_RELEASE_URL, "2026-12-09T05:00:00Z"),
    "wit-all-mint-link-existing-bio-audit": ("WITNESS-ALL-PUBLIC-MINT",
                                             "WITNESS-ALL-PUBLIC-MINT/audit/wapm_link_existing_bio_audit.json",
                                             None, "2026-12-09T05:30:00Z"),
    "wit-all-mint-link-existing-lda-audit": ("WITNESS-ALL-PUBLIC-MINT",
                                             "WITNESS-ALL-PUBLIC-MINT/audit/wapm_link_existing_lda_audit.json",
                                             None, "2026-12-09T05:30:00Z"),
    "wit-all-mint-link-existing-nom-audit": ("WITNESS-ALL-PUBLIC-MINT",
                                             "WITNESS-ALL-PUBLIC-MINT/audit/wapm_link_existing_nom_audit.json",
                                             None, "2026-12-09T05:30:00Z"),
    "wit-all-mint-link-existing-ct-audit": ("WITNESS-ALL-PUBLIC-MINT",
                                            "WITNESS-ALL-PUBLIC-MINT/audit/wapm_link_existing_ct_audit.json",
                                            None, "2026-12-09T05:30:00Z"),
    "wit-all-mint-dedupe-ct-audit": ("WITNESS-ALL-PUBLIC-MINT",
                                     "WITNESS-ALL-PUBLIC-MINT/audit/wapm_dedupe_ct_audit.json",
                                     None, "2026-12-09T05:30:00Z"),
    "wit-all-mint-single-hearing-audit": ("WITNESS-ALL-PUBLIC-MINT",
                                          "WITNESS-ALL-PUBLIC-MINT/audit/wapm_single_hearing_audit.json",
                                          None, "2026-12-09T05:30:00Z"),
    # Wave 5 (seed-v38): Witness Cleanup, Verified Duplicate Consolidation & Dirty-Row Recovery
    # (35 duplicate clusters / 53 1-hop redirects + 340 Pass 1 links + 847 recovered public witness profiles,
    # 12 merge-bearing blind audits + 100-row hygiene audit, zero-PII verified).
    "wit-cleanup-receipts": ("WITNESS-CLEANUP-RECOVERY", "WITNESS-CLEANUP-RECOVERY/RECEIPTS.json",
                             _CT_RELEASE_URL, "2026-12-09T06:00:00Z"),
    "wit-cleanup-merge-redirects": ("WITNESS-CLEANUP-RECOVERY",
                                    "WITNESS-CLEANUP-RECOVERY/out/wcr_merge_redirects.parquet",
                                    _CT_RELEASE_URL, "2026-12-09T06:00:00Z"),
    "wit-cleanup-merge-links": ("WITNESS-CLEANUP-RECOVERY",
                                "WITNESS-CLEANUP-RECOVERY/out/wcr_merge_links.parquet",
                                _CT_RELEASE_URL, "2026-12-09T06:00:00Z"),
    "wit-cleanup-existing-links": ("WITNESS-CLEANUP-RECOVERY",
                                   "WITNESS-CLEANUP-RECOVERY/out/wcr_existing_links.parquet",
                                   _CT_RELEASE_URL, "2026-12-09T06:00:00Z"),
    "wit-cleanup-people": ("WITNESS-CLEANUP-RECOVERY",
                           "WITNESS-CLEANUP-RECOVERY/out/wcr_mint_people.parquet",
                           _CT_RELEASE_URL, "2026-12-09T06:00:00Z"),
    "wit-cleanup-memberships": ("WITNESS-CLEANUP-RECOVERY",
                                "WITNESS-CLEANUP-RECOVERY/out/wcr_mint_memberships.parquet",
                                _CT_RELEASE_URL, "2026-12-09T06:00:00Z"),
    "wit-cleanup-dedupe-links": ("WITNESS-CLEANUP-RECOVERY",
                                 "WITNESS-CLEANUP-RECOVERY/out/wcr_dedupe_links.parquet",
                                 _CT_RELEASE_URL, "2026-12-09T06:00:00Z"),
    "wit-cleanup-admissions": ("WITNESS-CLEANUP-RECOVERY",
                               "WITNESS-CLEANUP-RECOVERY/out/wcr_mint_admissions.parquet",
                               _CT_RELEASE_URL, "2026-12-09T06:00:00Z"),
    "wit-cleanup-held": ("WITNESS-CLEANUP-RECOVERY",
                         "WITNESS-CLEANUP-RECOVERY/out/wcr_held_candidates.parquet",
                         _CT_RELEASE_URL, "2026-12-09T06:00:00Z"),
    "wit-cleanup-link-bio-audit": ("WITNESS-CLEANUP-RECOVERY",
                                   "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_bioguide_ct_witness_appearance_witness_cleanup_link_existing_v1.json",
                                   None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-link-cl-audit": ("WITNESS-CLEANUP-RECOVERY",
                                  "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_courtlistener_person_ct_witness_appearance_witness_cleanup_link_existing_v1.json",
                                  None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-link-fec-audit": ("WITNESS-CLEANUP-RECOVERY",
                                   "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_ct_witness_appearance_fec_candidate_witness_cleanup_link_existing_v1.json",
                                   None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-link-lda-audit": ("WITNESS-CLEANUP-RECOVERY",
                                   "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_ct_witness_appearance_lda_lobbyist_witness_cleanup_link_existing_v1.json",
                                   None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-link-nom-audit": ("WITNESS-CLEANUP-RECOVERY",
                                   "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_ct_witness_appearance_senate_nomination_witness_cleanup_link_existing_v1.json",
                                   None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-link-ct-audit": ("WITNESS-CLEANUP-RECOVERY",
                                  "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_ct_witness_appearance_ct_witness_appearance_witness_cleanup_link_existing_v1.json",
                                  None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-merge-ct-audit": ("WITNESS-CLEANUP-RECOVERY",
                                   "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_ct_witness_appearance_ct_witness_appearance_witness_cleanup_merge_v1.json",
                                   None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-merge-fec-audit": ("WITNESS-CLEANUP-RECOVERY",
                                    "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_ct_witness_appearance_fec_candidate_witness_cleanup_merge_v1.json",
                                    None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-merge-lda-audit": ("WITNESS-CLEANUP-RECOVERY",
                                    "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_ct_witness_appearance_lda_lobbyist_witness_cleanup_merge_v1.json",
                                    None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-merge-nom-audit": ("WITNESS-CLEANUP-RECOVERY",
                                    "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_ct_witness_appearance_senate_nomination_witness_cleanup_merge_v1.json",
                                    None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-merge-lda-nom-audit": ("WITNESS-CLEANUP-RECOVERY",
                                        "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_lda_lobbyist_senate_nomination_witness_cleanup_merge_v1.json",
                                        None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-dedupe-ct-audit": ("WITNESS-CLEANUP-RECOVERY",
                                    "WITNESS-CLEANUP-RECOVERY/audit/wcr_audit_person_ct_witness_appearance_ct_witness_appearance_witness_cleanup_dedupe_v1.json",
                                    None, "2026-12-09T06:00:00Z"),
    "wit-cleanup-single-hearing-audit": ("WITNESS-CLEANUP-RECOVERY",
                                         "WITNESS-CLEANUP-RECOVERY/audit/wcr_single_hearing_audit.json",
                                         None, "2026-12-09T06:00:00Z"),
    # Wave 6 (seed-v39): Catalog-Wide Witness Profile Consolidation & Final Recovery (8,379 1-hop redirects, +439 CT links, +112 ledger IDs)
    "wit-full-consol-receipts": ("WITNESS-FULL-CONSOLIDATION",
                                 "WITNESS-FULL-CONSOLIDATION/RECEIPTS.json",
                                 _CT_RELEASE_URL, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-redirects": ("WITNESS-FULL-CONSOLIDATION",
                                        "WITNESS-FULL-CONSOLIDATION/out/wfc_merge_redirects.parquet",
                                        _CT_RELEASE_URL, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-links": ("WITNESS-FULL-CONSOLIDATION",
                                    "WITNESS-FULL-CONSOLIDATION/out/wfc_merge_links.parquet",
                                    _CT_RELEASE_URL, "2026-12-09T09:00:00Z"),
    "wit-full-consol-existing-links": ("WITNESS-FULL-CONSOLIDATION",
                                       "WITNESS-FULL-CONSOLIDATION/out/wfc_existing_links.parquet",
                                       _CT_RELEASE_URL, "2026-12-09T09:00:00Z"),
    "wit-full-consol-mint-people": ("WITNESS-FULL-CONSOLIDATION",
                                    "WITNESS-FULL-CONSOLIDATION/out/wfc_mint_people.parquet",
                                    _CT_RELEASE_URL, "2026-12-09T09:00:00Z"),
    "wit-full-consol-mint-memberships": ("WITNESS-FULL-CONSOLIDATION",
                                         "WITNESS-FULL-CONSOLIDATION/out/wfc_mint_memberships.parquet",
                                         _CT_RELEASE_URL, "2026-12-09T09:00:00Z"),
    "wit-full-consol-dedupe-links": ("WITNESS-FULL-CONSOLIDATION",
                                     "WITNESS-FULL-CONSOLIDATION/out/wfc_dedupe_links.parquet",
                                     _CT_RELEASE_URL, "2026-12-09T09:00:00Z"),
    "wit-full-consol-mint-admissions": ("WITNESS-FULL-CONSOLIDATION",
                                        "WITNESS-FULL-CONSOLIDATION/out/wfc_mint_admissions.parquet",
                                        _CT_RELEASE_URL, "2026-12-09T09:00:00Z"),
    "wit-full-consol-held-candidates": ("WITNESS-FULL-CONSOLIDATION",
                                        "WITNESS-FULL-CONSOLIDATION/out/wfc_held_candidates.parquet",
                                        _CT_RELEASE_URL, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-bio-bio-ct-audit": ("WITNESS-FULL-CONSOLIDATION",
                                               "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_bioguide_ct_witness_appearance_witness_consolidation_bioguide_v1.json",
                                               None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-link-bio-ct-audit": ("WITNESS-FULL-CONSOLIDATION",
                                          "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_bioguide_ct_witness_appearance_witness_consolidation_link_existing_v1.json",
                                          None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-ext-cl-ct-audit": ("WITNESS-FULL-CONSOLIDATION",
                                              "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_courtlistener_person_ct_witness_appearance_witness_consolidation_external_v1.json",
                                              None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-ctx-ct-ct-audit": ("WITNESS-FULL-CONSOLIDATION",
                                              "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_ct_witness_appearance_witness_consolidation_ctx_v1.json",
                                              None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-dedupe-ct-ct-audit": ("WITNESS-FULL-CONSOLIDATION",
                                           "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_ct_witness_appearance_witness_consolidation_dedupe_v1.json",
                                           None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-link-ct-ct-audit": ("WITNESS-FULL-CONSOLIDATION",
                                         "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_ct_witness_appearance_witness_consolidation_link_existing_v1.json",
                                         None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-rare-ct-ct-audit": ("WITNESS-FULL-CONSOLIDATION",
                                               "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_ct_witness_appearance_witness_consolidation_rare_v1.json",
                                               None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-ext-ct-fec-audit": ("WITNESS-FULL-CONSOLIDATION",
                                               "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_fec_candidate_witness_consolidation_external_v1.json",
                                               None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-ext-ct-fjc-audit": ("WITNESS-FULL-CONSOLIDATION",
                                               "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_fjc_witness_consolidation_external_v1.json",
                                               None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-link-ct-fjc-audit": ("WITNESS-FULL-CONSOLIDATION",
                                          "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_fjc_witness_consolidation_link_existing_v1.json",
                                          None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-ctx-ct-lda-audit": ("WITNESS-FULL-CONSOLIDATION",
                                               "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_lda_lobbyist_witness_consolidation_ctx_v1.json",
                                               None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-ext-ct-lda-audit": ("WITNESS-FULL-CONSOLIDATION",
                                               "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_lda_lobbyist_witness_consolidation_external_v1.json",
                                               None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-link-ct-lda-audit": ("WITNESS-FULL-CONSOLIDATION",
                                          "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_lda_lobbyist_witness_consolidation_link_existing_v1.json",
                                          None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-rare-ct-lda-audit": ("WITNESS-FULL-CONSOLIDATION",
                                                "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_lda_lobbyist_witness_consolidation_rare_v1.json",
                                                None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-ext-ct-nom-audit": ("WITNESS-FULL-CONSOLIDATION",
                                               "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_senate_nomination_witness_consolidation_external_v1.json",
                                               None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-link-ct-nom-audit": ("WITNESS-FULL-CONSOLIDATION",
                                          "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_ct_witness_appearance_senate_nomination_witness_consolidation_link_existing_v1.json",
                                          None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-ext-fjc-lda-audit": ("WITNESS-FULL-CONSOLIDATION",
                                                "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_fjc_lda_lobbyist_witness_consolidation_external_v1.json",
                                                None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-ctx-lda-lda-audit": ("WITNESS-FULL-CONSOLIDATION",
                                                "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_lda_lobbyist_lda_lobbyist_witness_consolidation_ctx_v1.json",
                                                None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-rare-lda-lda-audit": ("WITNESS-FULL-CONSOLIDATION",
                                                 "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_lda_lobbyist_lda_lobbyist_witness_consolidation_rare_v1.json",
                                                 None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-merge-ext-lda-nom-audit": ("WITNESS-FULL-CONSOLIDATION",
                                                "WITNESS-FULL-CONSOLIDATION/audit/wfc_audit_person_lda_lobbyist_senate_nomination_witness_consolidation_external_v1.json",
                                                None, "2026-12-09T09:00:00Z"),
    "wit-full-consol-single-hearing-audit": ("WITNESS-FULL-CONSOLIDATION",
                                             "WITNESS-FULL-CONSOLIDATION/audit/wfc_single_hearing_audit.json",
                                             None, "2026-12-09T09:00:00Z"),
    # Wave 7 (seed-v40): Witness-to-Organization Standing Relationships & Final Cabinet/Exact-Context Consolidation
    "wit-org-consol-receipts": ("WITNESS-ORG-CONSOLIDATION",
                                "WITNESS-ORG-CONSOLIDATION/RECEIPTS.json",
                                _CT_RELEASE_URL, "2026-12-09T13:15:00Z"),
    "wit-org-consol-merge-redirects": ("WITNESS-ORG-CONSOLIDATION",
                                       "WITNESS-ORG-CONSOLIDATION/out/woc_merge_redirects.parquet",
                                       _CT_RELEASE_URL, "2026-12-09T13:15:00Z"),
    "wit-org-consol-merge-links": ("WITNESS-ORG-CONSOLIDATION",
                                   "WITNESS-ORG-CONSOLIDATION/out/woc_merge_links.parquet",
                                   _CT_RELEASE_URL, "2026-12-09T13:15:00Z"),
    "wit-org-consol-witness-org-edges": ("WITNESS-ORG-CONSOLIDATION",
                                         "WITNESS-ORG-CONSOLIDATION/out/woc_witness_org_edges.parquet",
                                         _CT_RELEASE_URL, "2026-12-09T13:15:00Z"),
    "wit-org-consol-merge-bio-ct-audit": ("WITNESS-ORG-CONSOLIDATION",
                                          "WITNESS-ORG-CONSOLIDATION/audit/woc_audit_person_bioguide_ct_witness_appearance_witness_v40_bioguide_v1.json",
                                          None, "2026-12-09T13:15:00Z"),
    "wit-org-consol-merge-ctx-ct-ct-audit": ("WITNESS-ORG-CONSOLIDATION",
                                             "WITNESS-ORG-CONSOLIDATION/audit/woc_audit_person_ct_witness_appearance_ct_witness_appearance_witness_v40_ctx_org_v1.json",
                                             None, "2026-12-09T13:15:00Z"),
    "wit-org-consol-merge-cab-ct-fjc-audit": ("WITNESS-ORG-CONSOLIDATION",
                                              "WITNESS-ORG-CONSOLIDATION/audit/woc_audit_person_ct_witness_appearance_fjc_witness_v40_cabinet_ext_v1.json",
                                              None, "2026-12-09T13:15:00Z"),
    "wit-org-consol-merge-cab-ct-lda-audit": ("WITNESS-ORG-CONSOLIDATION",
                                              "WITNESS-ORG-CONSOLIDATION/audit/woc_audit_person_ct_witness_appearance_lda_lobbyist_witness_v40_cabinet_ext_v1.json",
                                              None, "2026-12-09T13:15:00Z"),
    "wit-org-consol-merge-ctx-ct-lda-audit": ("WITNESS-ORG-CONSOLIDATION",
                                              "WITNESS-ORG-CONSOLIDATION/audit/woc_audit_person_ct_witness_appearance_lda_lobbyist_witness_v40_ctx_org_v1.json",
                                              None, "2026-12-09T13:15:00Z"),
    "wit-org-consol-merge-cab-ct-nom-audit": ("WITNESS-ORG-CONSOLIDATION",
                                              "WITNESS-ORG-CONSOLIDATION/audit/woc_audit_person_ct_witness_appearance_senate_nomination_witness_v40_cabinet_ext_v1.json",
                                              None, "2026-12-09T13:15:00Z"),
    "wit-org-consol-edges-audit": ("WITNESS-ORG-CONSOLIDATION",
                                   "WITNESS-ORG-CONSOLIDATION/audit/woc_witness_org_edges_audit.json",
                                   None, "2026-12-09T13:15:00Z"),
    # Reviewed public-record evidence is small, versioned with the seed, and checked like every bundle.
    **{f"witness-review-{kind}": ("WITNESS-REVIEW", f"witness-review/{kind}.json", None,
                                  "2026-12-13T00:16:58Z") for kind in ("member", "witness")},
    "witness-review-house-oath": ("WITNESS-REVIEW", "witness-review/house-oath-v1.json", None,
                                  "2026-12-20T23:11:39Z"),
    # Wave 8 (seed-v41): Organization Graph Enrichment (incremental witness-org-link@v2 + org-mention-resolve@v1,
    # +0 new ledger IDs, 0.000% spine churn, 150-row edges blind audit + 150-row mentions blind audit).
    "org-graph-enrich-receipts": ("ORG-GRAPH-ENRICHMENT",
                                  "ORG-GRAPH-ENRICHMENT/RECEIPTS.json",
                                  _CT_RELEASE_URL, "2026-12-09T15:10:00Z"),
    "org-graph-enrich-witness-org-edges": ("ORG-GRAPH-ENRICHMENT",
                                           "ORG-GRAPH-ENRICHMENT/out/oge_witness_org_edges.parquet",
                                           _CT_RELEASE_URL, "2026-12-09T15:10:00Z"),
    "org-graph-enrich-org-mention-judgements": ("ORG-GRAPH-ENRICHMENT",
                                                "ORG-GRAPH-ENRICHMENT/out/oge_org_mention_judgements.parquet",
                                                _P4_STACK_URL, "2026-12-09T15:10:00Z"),
    "org-graph-enrich-edges-audit": ("ORG-GRAPH-ENRICHMENT",
                                     "ORG-GRAPH-ENRICHMENT/audit/oge_witness_org_edges_audit.json",
                                     None, "2026-12-09T15:10:00Z"),
    "org-graph-enrich-mentions-audit": ("ORG-GRAPH-ENRICHMENT",
                                        "ORG-GRAPH-ENRICHMENT/audit/oge_org_mention_judgements_audit.json",
                                        None, "2026-12-09T15:10:00Z"),
}


# Pinned files that are not fetches (owner adjudications, produced artifacts, an upstream run's unpublished output),
# by name -> provenance the release records. None has a publisher URL or a fetched_at.
OWNER_FILES: Mapping[str, str] = {
    "comment-organizations": "owner_adjudication_file",
    "comment-nonprofits": "owner_adjudication_file",
    "comment-filer-leads": "owner_adjudication_file",
    "election-nonprofits": "owner_adjudication_file",
    "approved-filers": "owner_adjudication_file",
    "est-a-reverify": "owner_adjudication_file", "est-estimate-md": "owner_adjudication_file",
    "wit-audit-20": "owner_adjudication_file", "wit-audit-v2": "owner_adjudication_file",
    **dict.fromkeys((
        "nom-audit-intra", "nom-audit-fjc", "nom-audit-bio", "nom-audit-nona3",
        "lda-audit-corrob-high", "lda-audit-full-mid", "lda-audit-bio-moc",
        "ct-officials-bio-audit", "ct-officials-fjc-audit", "ct-officials-nom-audit",
        "fec-candidates-dedupe-audit", "fec-candidates-spine-link-audit",
        "wl2-bioguide-recovery-audit", "wl2-former-moc-audit", "wl2-nominee-position-audit",
        "wl2-courtlistener-audit", "wl2-lda-audit", "wl2-fec-candidate-audit",
        "wit-public-mint-official-dedupe-audit", "wit-public-mint-repeat-dedupe-audit",
        "wit-bio-exp-contact-hmac-audit", "wit-bio-exp-domain-bar-orcid-ct-audit",
        "wit-bio-exp-domain-bar-orcid-lda-audit", "wit-bio-exp-3ba-career-org-ct-audit",
        "wit-bio-exp-3ba-career-org-lda-audit", "wit-bio-exp-hmac-repeat-dedupe-audit",
        "wit-all-mint-link-existing-bio-audit", "wit-all-mint-link-existing-lda-audit",
        "wit-all-mint-link-existing-nom-audit", "wit-all-mint-link-existing-ct-audit",
        "wit-all-mint-dedupe-ct-audit", "wit-all-mint-single-hearing-audit",
        "wit-cleanup-link-bio-audit", "wit-cleanup-link-cl-audit",
        "wit-cleanup-link-fec-audit", "wit-cleanup-link-lda-audit",
        "wit-cleanup-link-nom-audit", "wit-cleanup-link-ct-audit",
        "wit-cleanup-merge-ct-audit", "wit-cleanup-merge-fec-audit",
        "wit-cleanup-merge-lda-audit", "wit-cleanup-merge-nom-audit",
        "wit-cleanup-merge-lda-nom-audit", "wit-cleanup-dedupe-ct-audit",
        "wit-cleanup-single-hearing-audit",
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
        "wit-org-consol-merge-bio-ct-audit", "wit-org-consol-merge-ctx-ct-ct-audit",
        "wit-org-consol-merge-cab-ct-fjc-audit", "wit-org-consol-merge-cab-ct-lda-audit",
        "wit-org-consol-merge-ctx-ct-lda-audit", "wit-org-consol-merge-cab-ct-nom-audit",
        "wit-org-consol-edges-audit",
        "org-graph-enrich-edges-audit", "org-graph-enrich-mentions-audit",
    ), "owner_adjudication_file"),
    **dict.fromkeys(("est-v3", "est-labels-a", "est-labels-b", "est-b2-labels-a", "est-b2-labels-b"),
                    "estimation_artifact"),
    "gov-unit-sources": "local_gov_unit_sources",
    "official-tenures": "local_official_tenures",
    "wit-quarantine": "retained_upstream_output",
    "lda-audit-alias": "identity_review",
    "sam-agency-review": "identity_review",
    "witness-review-member": "owner_adjudication_file",
    "witness-review-witness": "owner_adjudication_file",
    "witness-review-house-oath": "house_testimony_review",
}


@dataclass(frozen=True, slots=True)
class BundleFile:
    """One pinned bundle file and the receipt facts the release carries for it."""

    name: str
    bundle: str
    path: Path
    sha256: str
    byte_size: int
    source_url: str | None
    fetched_at: str

    def read_bytes(self) -> bytes:
        try:
            body = self.path.read_bytes()
        except OSError as exc:
            raise ValueError(f"Pinned bundle file {self.name} is missing: {self.path}") from exc
        if len(body) != self.byte_size or sha256(body).hexdigest() != self.sha256:
            raise ValueError(f"Bundle file {self.name} differs from its pin: {self.path}")
        return body


def _root(pin: Mapping[str, Any]) -> Path:
    return Path(os.environ.get("SPICYENTITIES_BUNDLES_ROOT") or (REPO_ROOT / pin["root"])).resolve()


class Pins(Mapping[str, BundleFile]):
    """I1: one read of the pin manifest. Its files and its identity (`key`: the bundles root and the manifest's
    content digest) come from the same bytes, and every bundle read goes through it, so a computation keyed by
    `key` reads exactly the pins that key names: a re-pin while a build runs changes neither its key nor its
    reads. A build loads one snapshot and threads it through every consumer; none re-reads the live manifest."""

    __slots__ = ("_files", "key")

    def __init__(self, files: Mapping[str, BundleFile], key: tuple[str, str]) -> None:
        self._files, self.key = dict(files), key

    def __getitem__(self, name: str) -> BundleFile:
        return self._files[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._files)

    def __len__(self) -> int:
        return len(self._files)

    def bytes(self, name: str) -> bytes:
        """A pinned file's verified bytes, read once per pinned identity (H3: path, digest and size; a re-pin
        re-reads and re-verifies, and replaces the bytes held for that name)."""
        pinned = self[name]
        return _BYTES.setdefault(name, OneSlot()).get((str(pinned.path), pinned.sha256, pinned.byte_size),
                                                      pinned.read_bytes)

    def table(self, name: str, columns: Sequence[str] | None = None, *, systems: Sequence[str] | None = None) -> Any:
        """A pinned parquet table as Arrow, read from its verified bytes (optionally only some `source_system`s)."""
        import pyarrow.parquet as pq

        return pq.read_table(io.BytesIO(self.bytes(name)), columns=list(columns) if columns else None,
                             filters=[("source_system", "in", list(systems))] if systems else None)

    def rows(self, name: str, columns: Sequence[str] | None = None) -> list[dict[str, Any]]:
        """A pinned parquet table's rows, read from its verified bytes."""
        return self.table(name, columns).to_pylist()

    def csv_rows(self, name: str) -> list[dict[str, str]]:
        """A pinned CSV file's rows, read from its verified bytes."""
        import csv

        return list(csv.DictReader(io.StringIO(self.bytes(name).decode("utf-8"))))


def _bundle_root(bundle: str, root: Path) -> Path:
    return PIN_PATH.parent if bundle in {"WITNESS-REVIEW", "LDA-REVIEW", "SAM-REVIEW"} else root


def load_pins(path: Path | None = None) -> Pins:
    """The pin manifest at `path` (default: the one PIN_PATH names now), read once: its files (no bundle bytes
    read yet) and its identity."""
    body = (path or PIN_PATH).read_bytes()
    pin = json.loads(body)
    root = _root(pin)
    return Pins({entry["name"]: BundleFile(entry["name"], entry["bundle"], _bundle_root(entry["bundle"], root) / entry["path"], entry["sha256"],
                                           entry["bytes"], entry["sourceUrl"], entry["fetchedAt"])
                 for entry in pin["files"]}, (str(root), sha256(body).hexdigest()))


class Slots:
    """H3/H5/I4: at most `size` cached values, least recently used evicted first. Check, compute and insert run
    under one lock: concurrent callers never lose theirs between check and lookup, and misses are serialized (one
    computation in flight). A call naming a `scope` (a pin manifest's identity) first drops every value computed
    under another scope, so a re-pin never keeps a prior generation's values alive."""

    def __init__(self, size: int) -> None:
        self._lock = threading.Lock()
        self._size = size
        self._slots: OrderedDict[Hashable, tuple[Hashable, Any]] = OrderedDict()  # key -> (scope, value)

    def get(self, key: Hashable, compute: Callable[[], Any], *, scope: Hashable = None) -> Any:
        with self._lock:
            for stale in [k for k, (s, _) in self._slots.items() if s != scope]:
                del self._slots[stale]
            if key in self._slots:
                self._slots.move_to_end(key)
            else:
                while len(self._slots) >= self._size:
                    self._slots.popitem(last=False)  # release before computing the new value
                self._slots[key] = (scope, compute())
            return self._slots[key][1]

    @property
    def keys(self) -> tuple[Hashable, ...]:
        return tuple(self._slots)


class OneSlot(Slots):
    """H3/H5: one cached value under the key it was computed for. A call with another key (a re-pin, a new ledger
    head) recomputes and replaces it, so a warm process re-checks what changed (never two landings alive)."""

    def __init__(self) -> None:
        super().__init__(1)

    @property
    def key(self) -> Hashable | None:
        return self.keys[0] if self.keys else None


def pinned_once(fn: Callable[[Pins], Any]) -> Callable[..., Any]:
    """H3/I1: fn(pins) cached in one slot under pins.key, computed from that same snapshot (never a second read of
    the manifest). Callers pass the build's snapshot; without one, the manifest is read once for this call."""
    slot = OneSlot()

    @wraps(fn)
    def once(pins: Pins | None = None) -> Any:
        snapshot = load_pins() if pins is None else pins
        return slot.get(snapshot.key, lambda: fn(snapshot))

    once.slot = slot  # type: ignore[attr-defined]
    return once


_BYTES: dict[str, OneSlot] = {}


def write_pin(root: str = DEFAULT_ROOT, path: Path = PIN_PATH) -> Path:
    """Pin every bundle file in BUNDLE_FILES at its current bytes."""
    base = _root({"root": root})
    files = []
    for name, (bundle, rel, url, fetched_at) in BUNDLE_FILES.items():
        body = (_bundle_root(bundle, base) / rel).read_bytes()
        files.append({"name": name, "bundle": bundle, "path": rel, "bytes": len(body),
                      "sha256": sha256(body).hexdigest(), "sourceUrl": url, "fetchedAt": fetched_at})
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"root": root, "ticket": "ss-kssi", "files": files}, indent=2) + "\n")
    return path


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["pin", "verify"])
    args = parser.parse_args(argv)
    if args.command == "pin":
        print(write_pin())
    for name, pinned in load_pins().items():
        pinned.read_bytes()
        print(f"{name}: {pinned.sha256[:16]} {pinned.byte_size}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
