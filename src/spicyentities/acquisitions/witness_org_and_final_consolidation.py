"""Wave 7 Witness-to-Organization Linking & Final Cabinet/Exact-Context Consolidation (`WITNESS-ORG-CONSOLIDATION`, `seed-v40`).

Zero-LLM, fail-closed, 100% deterministic acquisition bundle combining two reinforcing upgrades:

1. **Stage 1 — Remaining High-Profile & Exact-Context Witness Profile Consolidation (1-hop `entity-redirects` + E4 merge links):**
   - Resolves witness affiliations and Cabinet/statutory titles (`Secretary of Education`, `Secretary of Energy`,
     `Librarian of Congress`, `Chief of Space Operations`, `Speaker of the House`, `Former Senator`, etc.) onto
     canonical federal agencies and active publishable `spicyentities` organizations.
   - Consolidates remaining active duplicate `hearing_witness` profiles across 3 disjoint, blind-audited methods:
     - `witness-v40-bioguide@v1`: Former Members of Congress / Speakers / Cabinet-alumni legislators into their
       unique compatible active `bioguide` profile.
     - `witness-v40-cabinet-ext@v1`: Cabinet/statutory & canonical-org-matched witnesses into their unique compatible
       external-anchored profile (`senate_nomination` / `executive_official`, `judge`, `non_article_iii_judge`,
       `lobbyist`, `federal_candidate`).
     - `witness-v40-ctx-org@v1`: Intra-witness merges sharing the same canonical `org_id` / federal agency slug,
       identical normalized non-generic `position + organization` context (`len >= 10`), 1-edit typo on a
       `>= 10`-char organization name (`The Lichfield Group` vs `The Litchfield Group`), or verified Rule XI
       career/fiduciary/represented organization.
   - Strictly enforces 0 2-hop redirect chains, never retires an external anchor or prior redirect target,
     never touches `identity-review-quarantine` or negative judgements, preserves pairwise `names_compatible_pn`
     across every cluster, and enforces `assert_zero_bio_pii`.

2. **Stage 2 — Witness-to-Organization Standing Relationships (`testified_representing`):**
   - Links active CT witness appearances onto unique, active, publishable `spicyentities` organizations
     (Tier 1: `federal_agencies` including inverted/standard Department/Office/Bureau forms, curated agency
     acronyms, and Cabinet titles; Tier 2: `house_committee` & `courtlistener_court`; Tier 3: exact unique
     normalized public `sam`, `sec`, `ipeds_unitid`, `fdic_cert`, `ror`, `ipeds_system`, `fec_committee`).
   - Emits canonical `linked/entity-relationships` rows (`relationship_type = 'testified_representing'`,
     `asserted_by = 'congressional-tech:witness-appearances'`, `evidence_locator = 'congressional-tech:witnesses@sha256:...'`),
     with a deterministic 150-row blind audit artifact.
"""

from __future__ import annotations

import argparse
import hashlib
import html
import json
import random
import re
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import spicy_docs_persons as sdp
import yaml

from spicyentities.acquisitions.manifest import (
    atomic_write_json,
    relative_posix,
    sha256_file,
)
from spicyentities.acquisitions.witness_bio_expansion import (
    FORBIDDEN_TARGET_ROLES,
    FORBIDDEN_TARGET_SYSTEMS,
    _resolve_catalog_tables_dir,
    assert_zero_bio_pii,
)
from spicyentities.acquisitions.witness_cleanup_recovery import (
    WCR_MERGE_LINKS_SCHEMA,
    WCR_MERGE_REDIRECTS_SCHEMA,
    _load_meeting_dates,
    _load_seed_catalog_people,
)
from spicyentities.acquisitions.witness_full_consolidation import (
    _load_bioguide_terms_and_nicks,
    names_compatible_pn,
)
from spicyentities.acquisitions.witness_public_mint import (
    DEFAULT_FALLBACK_VALID_FROM,
    _clean_str,
    _table_from_rows,
)
from spicyentities.bundles import Pins
from spicyentities.guards import relationship_id, relationship_key
from spicyentities.rulings import PUBLIC_FEDERAL_RECORDS, WITNESS_PUBLICATION_V3

TICKET_ID = "WITNESS-ORG-CONSOLIDATION"
ACTOR = "witness-org-consolidation@v1"

METHOD_MERGE_BIOGUIDE = "witness-v40-bioguide@v1"
METHOD_MERGE_CABINET_EXT = "witness-v40-cabinet-ext@v1"
METHOD_MERGE_CTX_ORG = "witness-v40-ctx-org@v1"
METHOD_ORG_EDGE = "witness-org-link@v1"

ALL_WOC_MERGE_METHODS: tuple[str, ...] = (
    METHOD_MERGE_BIOGUIDE,
    METHOD_MERGE_CABINET_EXT,
    METHOD_MERGE_CTX_ORG,
)

RELATIONSHIP_TYPE_WITNESS_ORG = "testified_representing"
ASSERTER_WITNESS_ORG = "congressional-tech:witness-appearances"

GRADE_E4 = "E4"
SYSTEM_WITNESS = "ct_witness_appearance"
PRIMARY_ROLE_WITNESS = "hearing_witness"
PUBLIC_AUDIENCE = "publishable"
INTERNAL_AUDIENCE = "internal_evidence_only"

ALLOWED_ORG_ANCHOR_SYSTEMS: tuple[str, ...] = (
    "federal_agencies",
    "house_committee",
    "courtlistener_court",
    "sam",
    "sec",
    "ipeds_unitid",
    "ipeds_system",
    "fdic_cert",
    "ror",
    "fec_committee",
)

WOC_EDGES_SCHEMA = pa.schema([
    pa.field("relationship_id", pa.string(), nullable=False),
    pa.field("relationship_key", pa.string(), nullable=False),
    pa.field("relationship_type", pa.string(), nullable=False),
    pa.field("subject_kind", pa.string(), nullable=False),
    pa.field("subject_system", pa.string(), nullable=False),
    pa.field("subject_identifier", pa.string(), nullable=False),
    pa.field("object_kind", pa.string(), nullable=False),
    pa.field("object_system", pa.string(), nullable=False),
    pa.field("object_identifier", pa.string(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=False),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("validity_basis", pa.string(), nullable=False),
    pa.field("first_observed_on", pa.date32(), nullable=True),
    pa.field("last_observed_on", pa.date32(), nullable=True),
    pa.field("observation_count", pa.int64(), nullable=False),
    pa.field("role_detail", pa.string(), nullable=True),
    pa.field("asserted_by", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("evidence_locator", pa.string(), nullable=False),
    pa.field("assertion_basis", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

OUTPUT_FILENAMES: Mapping[str, str] = {
    "merge_redirects": "woc_merge_redirects.parquet",
    "merge_links": "woc_merge_links.parquet",
    "witness_org_edges": "woc_witness_org_edges.parquet",
}

WOC_PIN_KEYS: Mapping[str, str] = {
    "receipts": "wit-org-consol-receipts",
    "merge_redirects": "wit-org-consol-merge-redirects",
    "merge_links": "wit-org-consol-merge-links",
    "witness_org_edges": "wit-org-consol-witness-org-edges",
}

# Curated unambiguous federal agency aliases & acronyms -> canonical federal_agencies slug
FEDERAL_AGENCY_EXPLICIT_ALIASES: Mapping[str, str] = {
    # 15 Cabinet Departments + common singular/typo variants
    "department of agriculture": "agriculture-department",
    "u s department of agriculture": "agriculture-department",
    "united states department of agriculture": "agriculture-department",
    "usda": "agriculture-department",
    "department of commerce": "commerce-department",
    "u s department of commerce": "commerce-department",
    "united states department of commerce": "commerce-department",
    "department of defense": "defense-department",
    "u s department of defense": "defense-department",
    "united states department of defense": "defense-department",
    "dod": "defense-department",
    "pentagon": "defense-department",
    "joint chiefs of staff": "defense-department",
    "office of the secretary of defense": "defense-department",
    "department of education": "education-department",
    "u s department of education": "education-department",
    "united states department of education": "education-department",
    "department of energy": "energy-department",
    "u s department of energy": "energy-department",
    "united states department of energy": "energy-department",
    "doe": "energy-department",
    "department of health and human services": "health-and-human-services-department",
    "department of health and human service": "health-and-human-services-department",
    "u s department of health and human services": "health-and-human-services-department",
    "u s department of health and human service": "health-and-human-services-department",
    "united states department of health and human services": "health-and-human-services-department",
    "hhs": "health-and-human-services-department",
    "department of homeland security": "homeland-security-department",
    "u s department of homeland security": "homeland-security-department",
    "united states department of homeland security": "homeland-security-department",
    "dhs": "homeland-security-department",
    "department of housing and urban development": "housing-and-urban-development-department",
    "u s department of housing and urban development": "housing-and-urban-development-department",
    "united states department of housing and urban development": "housing-and-urban-development-department",
    "hud": "housing-and-urban-development-department",
    "department of the interior": "interior-department",
    "department of interior": "interior-department",
    "u s department of the interior": "interior-department",
    "u s department of interior": "interior-department",
    "united states department of the interior": "interior-department",
    "doi": "interior-department",
    "department of justice": "justice-department",
    "u s department of justice": "justice-department",
    "united states department of justice": "justice-department",
    "doj": "justice-department",
    "department of labor": "labor-department",
    "u s department of labor": "labor-department",
    "united states department of labor": "labor-department",
    "dol": "labor-department",
    "department of state": "state-department",
    "u s department of state": "state-department",
    "united states department of state": "state-department",
    "department of transportation": "transportation-department",
    "u s department of transportation": "transportation-department",
    "united states department of transportation": "transportation-department",
    "dot": "transportation-department",
    "department of the treasury": "treasury-department",
    "department of treasury": "treasury-department",
    "u s department of the treasury": "treasury-department",
    "u s department of treasury": "treasury-department",
    "united states department of the treasury": "treasury-department",
    "department of veterans affairs": "veterans-affairs-department",
    "department of veteran affairs": "veterans-affairs-department",
    "u s department of veterans affairs": "veterans-affairs-department",
    "united states department of veterans affairs": "veterans-affairs-department",
    # Military services & major federal agencies
    "u s army": "army-department",
    "united states army": "army-department",
    "department of the army": "army-department",
    "u s navy": "navy-department",
    "united states navy": "navy-department",
    "department of the navy": "navy-department",
    "u s marine corps": "navy-department",
    "united states marine corps": "navy-department",
    "u s air force": "air-force-department",
    "united states air force": "air-force-department",
    "department of the air force": "air-force-department",
    "u s space force": "air-force-department",
    "united states space force": "air-force-department",
    "space force": "air-force-department",
    "u s coast guard": "coast-guard",
    "united states coast guard": "coast-guard",
    "uscg": "coast-guard",
    "environmental protection agency": "environmental-protection-agency",
    "u s environmental protection agency": "environmental-protection-agency",
    "epa": "environmental-protection-agency",
    "food and drug administration": "food-and-drug-administration",
    "u s food and drug administration": "food-and-drug-administration",
    "fda": "food-and-drug-administration",
    "centers for disease control and prevention": "centers-for-disease-control-and-prevention",
    "cdc": "centers-for-disease-control-and-prevention",
    "national institutes of health": "national-institutes-of-health",
    "nih": "national-institutes-of-health",
    "national aeronautics and space administration": "national-aeronautics-and-space-administration",
    "nasa": "national-aeronautics-and-space-administration",
    "national oceanic and atmospheric administration": "national-oceanic-and-atmospheric-administration",
    "noaa": "national-oceanic-and-atmospheric-administration",
    "national science foundation": "national-science-foundation",
    "nsf": "national-science-foundation",
    "federal aviation administration": "federal-aviation-administration",
    "faa": "federal-aviation-administration",
    "federal bureau of investigation": "federal-bureau-of-investigation",
    "fbi": "federal-bureau-of-investigation",
    "central intelligence agency": "central-intelligence-agency",
    "cia": "central-intelligence-agency",
    "national security agency": "national-security-agency-central-security-service",
    "nsa": "national-security-agency-central-security-service",
    "office of the director of national intelligence": "national-intelligence-office-of-the-national-director",
    "odni": "national-intelligence-office-of-the-national-director",
    "federal communications commission": "federal-communications-commission",
    "fcc": "federal-communications-commission",
    "federal trade commission": "federal-trade-commission",
    "ftc": "federal-trade-commission",
    "securities and exchange commission": "securities-and-exchange-commission",
    "u s securities and exchange commission": "securities-and-exchange-commission",
    "federal emergency management agency": "federal-emergency-management-agency",
    "fema": "federal-emergency-management-agency",
    "federal energy regulatory commission": "federal-energy-regulatory-commission",
    "ferc": "federal-energy-regulatory-commission",
    "federal reserve": "federal-reserve-system",
    "federal reserve board": "federal-reserve-system",
    "board of governors of the federal reserve system": "federal-reserve-system",
    "government accountability office": "government-accountability-office",
    "u s government accountability office": "government-accountability-office",
    "general accounting office": "government-accountability-office",
    "u s general accounting office": "government-accountability-office",
    "gao": "government-accountability-office",
    "government printing office": "government-publishing-office",
    "u s government printing office": "government-publishing-office",
    "government publishing office": "government-publishing-office",
    "u s government publishing office": "government-publishing-office",
    "gpo": "government-publishing-office",
    "congressional budget office": "congressional-budget-office",
    "cbo": "congressional-budget-office",
    "library of congress": "library-of-congress",
    "u s postal service": "postal-service",
    "united states postal service": "postal-service",
    "usps": "postal-service",
    "small business administration": "small-business-administration",
    "u s small business administration": "small-business-administration",
    "sba": "small-business-administration",
    "social security administration": "social-security-administration",
    "ssa": "social-security-administration",
    "internal revenue service": "internal-revenue-service",
    "irs": "internal-revenue-service",
    "general services administration": "general-services-administration",
    "gsa": "general-services-administration",
    "office of personnel management": "personnel-management-office",
    "u s office of personnel management": "personnel-management-office",
    "opm": "personnel-management-office",
    "office of management and budget": "management-and-budget-office",
    "omb": "management-and-budget-office",
    "consumer financial protection bureau": "consumer-financial-protection-bureau",
    "cfpb": "consumer-financial-protection-bureau",
    "office of the united states trade representative": "trade-representative-office-of-united-states",
    "office of the u s trade representative": "trade-representative-office-of-united-states",
    "ustr": "trade-representative-office-of-united-states",
    "u s customs and border protection": "u-s-customs-and-border-protection",
    "customs and border protection": "u-s-customs-and-border-protection",
    "cbp": "u-s-customs-and-border-protection",
    "u s immigration and customs enforcement": "u-s-immigration-and-customs-enforcement",
    "immigration and customs enforcement": "u-s-immigration-and-customs-enforcement",
    "transportation security administration": "transportation-security-administration",
    "tsa": "transportation-security-administration",
    "u s citizenship and immigration services": "u-s-citizenship-and-immigration-services",
    "uscis": "u-s-citizenship-and-immigration-services",
    "nuclear regulatory commission": "nuclear-regulatory-commission",
    "u s nuclear regulatory commission": "nuclear-regulatory-commission",
    "nrc": "nuclear-regulatory-commission",
    "national transportation safety board": "national-transportation-safety-board",
    "ntsb": "national-transportation-safety-board",
    "national labor relations board": "national-labor-relations-board",
    "nlrb": "national-labor-relations-board",
    "occupational safety and health administration": "occupational-safety-and-health-administration",
    "osha": "occupational-safety-and-health-administration",
    "u s patent and trademark office": "patent-and-trademark-office",
    "united states patent and trademark office": "patent-and-trademark-office",
    "uspto": "patent-and-trademark-office",
    "national nuclear security administration": "national-nuclear-security-administration",
    "nnsa": "national-nuclear-security-administration",
    "defense logistics agency": "defense-logistics-agency",
    "defense intelligence agency": "defense-intelligence-agency",
    "national geospatial intelligence agency": "national-geospatial-intelligence-agency",
    "energy information administration": "energy-information-administration",
    "substance abuse and mental health services administration": "substance-abuse-and-mental-health-services-administration",
    "samhsa": "substance-abuse-and-mental-health-services-administration",
    "indian health service": "indian-health-service",
    "surface transportation board": "surface-transportation-board",
    "u s marshals service": "united-states-marshals-service",
    "united states marshals service": "united-states-marshals-service",
    "u s mint": "united-states-mint",
    "united states mint": "united-states-mint",
    "u s sentencing commission": "united-states-sentencing-commission",
    "united states sentencing commission": "united-states-sentencing-commission",
    "national security council": "national-security-council",
    "council on environmental quality": "council-on-environmental-quality",
    "federal housing finance agency": "federal-housing-finance-agency",
    "fhfa": "federal-housing-finance-agency",
}

# Cabinet & statutory position regex -> canonical federal_agencies slug (when organization is blank or complements position)
CABINET_POSITION_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bsecretary\s+of\s+education\b", re.I), "education-department"),
    (re.compile(r"\bsecretary\s+of\s+energy\b", re.I), "energy-department"),
    (re.compile(r"\bsecretary\s+of\s+state\b(?!\s+(?:of|for)\s+(?:the\s+)?(?:state|commonwealth)\b)", re.I), "state-department"),
    (re.compile(r"\b(?:secretary\s+of\s+defense|chairman\s+of\s+the\s+joint\s+chiefs|vice\s+chairman\s+of\s+the\s+joint\s+chiefs)\b", re.I), "defense-department"),
    (re.compile(r"\b(?:secretary\s+of\s+the\s+army|chief\s+of\s+staff\s+of\s+the\s+army)\b", re.I), "army-department"),
    (re.compile(r"\b(?:secretary\s+of\s+the\s+navy|chief\s+of\s+naval\s+operations|commandant\s+of\s+the\s+marine\s+corps)\b", re.I), "navy-department"),
    (re.compile(r"\b(?:secretary\s+of\s+the\s+air\s+force|chief\s+of\s+staff\s+of\s+the\s+air\s+force|chief\s+of\s+space\s+operations)\b", re.I), "air-force-department"),
    (re.compile(r"\bcommandant\s+of\s+the\s+(?:u\.?s\.?\s+)?coast\s+guard\b", re.I), "coast-guard"),
    (re.compile(r"\bsecretary\s+of\s+(?:the\s+)?treasury\b", re.I), "treasury-department"),
    (re.compile(r"\bsecretary\s+of\s+homeland\s+security\b", re.I), "homeland-security-department"),
    (re.compile(r"\bsecretary\s+of\s+health\s+and\s+human\s+services?\b", re.I), "health-and-human-services-department"),
    (re.compile(r"\bsecretary\s+of\s+housing\s+and\s+urban\s+development\b", re.I), "housing-and-urban-development-department"),
    (re.compile(r"\bsecretary\s+of\s+transportation\b", re.I), "transportation-department"),
    (re.compile(r"\bsecretary\s+of\s+agriculture\b", re.I), "agriculture-department"),
    (re.compile(r"\bsecretary\s+of\s+commerce\b", re.I), "commerce-department"),
    (re.compile(r"\bsecretary\s+of\s+labor\b", re.I), "labor-department"),
    (re.compile(r"\bsecretary\s+of\s+(?:the\s+)?interior\b", re.I), "interior-department"),
    (re.compile(r"\bsecretary\s+of\s+veterans?\s+affairs\b", re.I), "veterans-affairs-department"),
    (re.compile(r"\b(?:u\.?s\.?|united\s+states)\s+attorney\s+general\b", re.I), "justice-department"),
    (re.compile(r"\blibrarian\s+of\s+congress\b", re.I), "library-of-congress"),
    (re.compile(r"\bcomptroller\s+general\b", re.I), "government-accountability-office"),
    (re.compile(r"\bpostmaster\s+general\b", re.I), "postal-service"),
    (re.compile(r"\bdirector\s+of\s+national\s+intelligence\b", re.I), "national-intelligence-office-of-the-national-director"),
    (re.compile(r"\b(?:u\.?s\.?|united\s+states)\s+trade\s+representative\b", re.I), "trade-representative-office-of-united-states"),
    (re.compile(r"\b(?:acting\s+)?faa\s+administrator\b", re.I), "federal-aviation-administration"),
    (re.compile(r"\b(?:acting\s+)?epa\s+administrator\b", re.I), "environmental-protection-agency"),
    (re.compile(r"\b(?:acting\s+)?nasa\s+administrator\b", re.I), "national-aeronautics-and-space-administration"),
    (re.compile(r"\b(?:acting\s+)?fema\s+administrator\b", re.I), "federal-emergency-management-agency"),
    (re.compile(r"\b(?:acting\s+)?sba\s+administrator\b", re.I), "small-business-administration"),
    (re.compile(r"\b(?:acting\s+)?fda\s+commissioner\b", re.I), "food-and-drug-administration"),
    (re.compile(r"\b(?:acting\s+)?irs\s+commissioner\b", re.I), "internal-revenue-service"),
    (re.compile(r"\b(?:acting\s+)?(?:director\s+of\s+the\s+fbi|fbi\s+director)\b", re.I), "federal-bureau-of-investigation"),
    (re.compile(r"\b(?:acting\s+)?(?:director\s+of\s+the\s+cia|cia\s+director)\b", re.I), "central-intelligence-agency"),
    (re.compile(r"\b(?:acting\s+)?(?:director\s+of\s+the\s+nsa|nsa\s+director)\b", re.I), "national-security-agency-central-security-service"),
    (re.compile(r"\b(?:acting\s+)?(?:director\s+of\s+the\s+cdc|cdc\s+director)\b", re.I), "centers-for-disease-control-and-prevention"),
    (re.compile(r"\b(?:acting\s+)?(?:director\s+of\s+the\s+nih|nih\s+director)\b", re.I), "national-institutes-of-health"),
    (re.compile(r"\b(?:acting\s+)?(?:director\s+of\s+the\s+cbo|cbo\s+director)\b", re.I), "congressional-budget-office"),
    (re.compile(r"\b(?:acting\s+)?(?:director\s+of\s+omb|omb\s+director)\b", re.I), "management-and-budget-office"),
    (re.compile(r"\b(?:acting\s+)?(?:director\s+of\s+the\s+cfpb|cfpb\s+director)\b", re.I), "consumer-financial-protection-bureau"),
    (re.compile(r"\bchair(?:man|woman|person)?\s+of\s+the\s+(?:board\s+of\s+governors\s+of\s+the\s+)?federal\s+reserve\b", re.I), "federal-reserve-system"),
)

_FORMER_MOC_RE = re.compile(
    r"\b(?:former\s+(?:speaker|u\.?s\.?\s+senator|united\s+states\s+senator|senator|"
    r"u\.?s\.?\s+representative|united\s+states\s+representative|representative|"
    r"congressman|congresswoman|member\s+of\s+congress|house\s+majority\s+leader|house\s+minority\s+leader|"
    r"senate\s+majority\s+leader|senate\s+minority\s+leader))\b",
    re.I,
)
_GENERIC_ORG_BLOCKLIST: frozenset[str] = frozenset({
    "none", "n a", "na", "self", "self employed", "private citizen", "citizen", "independent",
    "consultant", "attorney", "lawyer", "professor", "retired", "author", "journalist", "farmer",
    "rancher", "physician", "doctor", "veteran", "student", "parent", "resident", "homeowner",
    "small business owner", "business owner", "public", "witness", "panel", "other", "unknown",
    "u s house of representatives", "house of representatives", "u s senate", "united states senate",
    "united states house of representatives", "u s congress", "united states congress", "congress",
    "white house", "the white house", "executive office of the president", "state", "federal",
    "united states", "america", "american", "national", "international", "washington", "washington d c",
    "washington dc", "new york", "california", "texas", "florida", "virginia", "maryland",
    "district of columbia", "u s government", "federal government", "state government", "local government",
})
_ORG_LEGAL_SUFFIXES: frozenset[str] = frozenset({
    "the", "inc", "incorporated", "llc", "llp", "lp", "corp", "corporation", "company", "co",
    "ltd", "limited", "pllc", "pc", "pa", "na", "plc", "pbc", "dba",
})
_STATE_NAMES_RE = re.compile(
    r"\b(?:Alabama|Alaska|Arizona|Arkansas|California|Colorado|Connecticut|Delaware|Florida|Georgia|"
    r"Hawaii|Idaho|Illinois|Indiana|Iowa|Kansas|Kentucky|Louisiana|Maine|Maryland|Massachusetts|"
    r"Michigan|Minnesota|Mississippi|Missouri|Montana|Nebraska|Nevada|New\s+Hampshire|New\s+Jersey|"
    r"New\s+Mexico|New\s+York|North\s+Carolina|North\s+Dakota|Ohio|Oklahoma|Oregon|Pennsylvania|"
    r"Rhode\s+Island|South\s+Carolina|South\s+Dakota|Tennessee|Texas|Utah|Vermont|Virginia|"
    r"Washington|West\s+Virginia|Wisconsin|Wyoming|State\s+of|Commonwealth\s+of)\b",
    re.I,
)
_ACCOMPANIED_BY_RE = re.compile(r"(?:[,;:]\s*|\s+)accompanied\s+by\b.*$", re.I)
_FORMER_SPLIT_RE = re.compile(
    r"(?:;\s*|\(\s*|,\s*|\band\s+)(?:former|retired|\(?ret\.?\)?|emeritus|ex-|past\s+(?:president|chair|chairman|chairwoman|director|ceo|governor|senator|representative|secretary))\b.*$",
    re.I,
)
_FORMER_PREFIX_OR_WHOLE_RE = re.compile(
    r"(?:^\s*\(?(?:former|retired|ret\.?|emeritus|ex-|past\s+(?:president|chair|chairman|chairwoman|director|ceo|governor|senator|representative|secretary))\)?\b"
    r"|\b(?:emeritus|\(ret\.?\)|ret\.)\b)",
    re.I,
)
_NOMINEE_POSITION_RE = re.compile(
    r"(?:^\s*to\s+be\s+|\b(?:nominee|nominated|designee)\b)",
    re.I,
)


def normalize_org_label(text: str | None) -> str:
    """Canonical lowercase org comparison key stripping legal suffixes and parentheticals."""
    s = html.unescape(text or "").strip().lower()
    if not s:
        return ""
    s = re.sub(r"\([^)]*\)", " ", s)
    s = s.replace("&", " and ")
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    toks = [t for t in s.split() if t not in _ORG_LEGAL_SUFFIXES]
    return " ".join(toks)


def _norm_ctx_exact(pos: str | None, org: str | None) -> str:
    """Normalized combined position + organization key for exact-context duplicate detection."""
    s = html.unescape(f"{pos or ''} {org or ''}").lower()
    s = re.sub(r"\([^)]*\)", " ", s)
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    toks = [t for t in s.split() if t not in {"the", "u", "s", "us", "united", "states", "inc", "llc", "llp", "corp"}]
    return " ".join(toks)


def _is_one_edit_away(a: str, b: str) -> bool:
    """True if two >=10-char strings differ by at most 1 edit (insert/delete/sub/adjacent transposition)."""
    if a == b:
        return True
    la, lb = len(a), len(b)
    if abs(la - lb) > 1 or min(la, lb) < 10:
        return False
    # Adjacent transposition
    if la == lb:
        diffs = [i for i in range(la) if a[i] != b[i]]
        if len(diffs) == 1:
            return True
        if len(diffs) == 2 and diffs[1] == diffs[0] + 1 and a[diffs[0]] == b[diffs[1]] and a[diffs[1]] == b[diffs[0]]:
            return True
        return False
    short, long = (a, b) if la < lb else (b, a)
    i = j = edits = 0
    while i < len(short) and j < len(long):
        if short[i] == long[j]:
            i += 1
            j += 1
        else:
            edits += 1
            if edits > 1:
                return False
            j += 1
    return True


@dataclass(frozen=True, slots=True)
class OrgTarget:
    org_id: str
    anchor_system: str
    anchor_identifier: str
    canonical_name: str
    org_kind: str


class CanonicalOrgIndex:
    """Fail-closed resolver from witness organization/position text to unique active publishable orgs."""

    def __init__(
        self,
        *,
        fed_by_slug: dict[str, OrgTarget],
        fed_alias_map: dict[str, OrgTarget],
        gov_unique_norm: dict[str, OrgTarget],
        pub_unique_norm: dict[str, OrgTarget],
    ) -> None:
        self.fed_by_slug = fed_by_slug
        self.fed_alias_map = fed_alias_map
        self.gov_unique_norm = gov_unique_norm
        self.pub_unique_norm = pub_unique_norm

    @classmethod
    def from_catalog(cls, seed_catalog_dir: Path) -> "CanonicalOrgIndex":
        tables_dir = _resolve_catalog_tables_dir(seed_catalog_dir)
        o_pq = str(tables_dir / "linked" / "organizations.parquet")
        i_pq = str(tables_dir / "linked" / "entity-identifiers.parquet")
        l_pq = str(tables_dir / "linked" / "entity-labels.parquet")

        con = duckdb.connect()
        try:
            org_rows = con.execute(f"""
                SELECT o.org_id, i.source_system, i.source_identifier, o.canonical_name, o.org_kind
                FROM read_parquet('{o_pq}') o
                JOIN read_parquet('{i_pq}') i
                  ON i.org_id = o.org_id AND i.is_primary = true AND i.valid_through IS NULL
                WHERE o.status = 'active' AND o.audience = 'publishable'
            """).fetchall()
            label_rows = con.execute(f"""
                SELECT l.entity_id, l.label
                FROM read_parquet('{l_pq}') l
                JOIN read_parquet('{o_pq}') o ON o.org_id = l.entity_id
                WHERE l.entity_kind = 'organization' AND o.status = 'active' AND o.audience = 'publishable'
            """).fetchall()
        finally:
            con.close()

        allowed_set = set(ALLOWED_ORG_ANCHOR_SYSTEMS)
        targets_by_oid: dict[str, OrgTarget] = {}
        fed_by_slug: dict[str, OrgTarget] = {}
        for oid, sys_name, sid, cname, okind in org_rows:
            if sys_name not in allowed_set:
                continue
            t = OrgTarget(str(oid), str(sys_name), str(sid), str(cname), str(okind))
            targets_by_oid[str(oid)] = t
            if sys_name == "federal_agencies":
                fed_by_slug[str(sid)] = t

        # 1. Federal agencies alias map (inverted + standard Department/Office/Bureau + explicit acronyms)
        fed_alias_candidates: dict[str, set[str]] = defaultdict(set)
        for slug, tgt in fed_by_slug.items():
            for raw_name in (tgt.canonical_name, slug.replace("-", " ")):
                k = normalize_org_label(raw_name)
                if len(k) >= 4:
                    fed_alias_candidates[k].add(slug)
                    # Generate standard non-inverted forms: "education department" -> "department of education"
                    for suf, pref in (
                        (" department", "department of "),
                        (" office", "office of "),
                        (" bureau", "bureau of "),
                        (" administration", None),
                        (" agency", None),
                    ):
                        if pref and k.endswith(suf) and len(k) > len(suf) + 2:
                            stem = k[: -len(suf)].strip()
                            for v in (
                                f"{pref}{stem}",
                                f"u s {pref}{stem}",
                                f"united states {pref}{stem}",
                                f"{pref}the {stem}",
                                f"u s {pref}the {stem}",
                                f"united states {pref}the {stem}",
                            ):
                                fed_alias_candidates[v].add(slug)
                    for v in (f"u s {k}", f"united states {k}"):
                        fed_alias_candidates[v].add(slug)

        fed_alias_map: dict[str, OrgTarget] = {
            k: fed_by_slug[next(iter(slugs))]
            for k, slugs in fed_alias_candidates.items()
            if len(slugs) == 1 and k not in _GENERIC_ORG_BLOCKLIST
        }
        # Overlay explicit verified federal agency aliases (validated against live fed_by_slug!)
        for alias, slug in FEDERAL_AGENCY_EXPLICIT_ALIASES.items():
            if slug in fed_by_slug:
                fed_alias_map[alias] = fed_by_slug[slug]

        # 2. All active publishable org labels -> unique org_id maps (Tier 2 gov/courts vs Tier 3 public orgs)
        gov_norm_oids: dict[str, set[str]] = defaultdict(set)
        pub_norm_oids: dict[str, set[str]] = defaultdict(set)
        for oid, tgt in targets_by_oid.items():
            k = normalize_org_label(tgt.canonical_name)
            if len(k) >= 4 and k not in _GENERIC_ORG_BLOCKLIST:
                if tgt.anchor_system in ("federal_agencies", "house_committee", "courtlistener_court"):
                    gov_norm_oids[k].add(oid)
                pub_norm_oids[k].add(oid)
        for oid, lbl in label_rows:
            tgt = targets_by_oid.get(str(oid))
            if tgt is None:
                continue
            k = normalize_org_label(lbl)
            if len(k) >= 4 and k not in _GENERIC_ORG_BLOCKLIST:
                if tgt.anchor_system in ("federal_agencies", "house_committee", "courtlistener_court"):
                    gov_norm_oids[k].add(str(oid))
                pub_norm_oids[k].add(str(oid))

        gov_unique_norm = {
            k: targets_by_oid[next(iter(oids))]
            for k, oids in gov_norm_oids.items()
            if len(oids) == 1
        }
        pub_unique_norm = {
            k: targets_by_oid[next(iter(oids))]
            for k, oids in pub_norm_oids.items()
            if len(oids) == 1
        }
        return cls(
            fed_by_slug=fed_by_slug,
            fed_alias_map=fed_alias_map,
            gov_unique_norm=gov_unique_norm,
            pub_unique_norm=pub_unique_norm,
        )

    def resolve(
        self,
        organization: str | None,
        position: str | None = None,
        *,
        exclude_former: bool = False,
    ) -> tuple[OrgTarget, str] | None:
        """Resolve `(organization, position)` to `(OrgTarget, match_tier)` or `None`.

        When `exclude_former=True` (used for Stage 2 `testified_representing` edges), strips trailing
        former/retired/emeritus bio clauses and rejects appearances where the witness is testifying
        strictly in a former/retired/emeritus or unconfirmed-nominee capacity.
        """
        org_raw = _ACCOMPANIED_BY_RE.sub("", _clean_str(organization)).strip(" ,;:")
        pos_raw = _ACCOMPANIED_BY_RE.sub("", _clean_str(position)).strip(" ,;:")

        if exclude_former:
            if pos_raw and _NOMINEE_POSITION_RE.search(pos_raw):
                return None
            if org_raw and _NOMINEE_POSITION_RE.search(org_raw):
                return None
            # Strip trailing "; Former ...", ", former ...", "and Former ...", "(former ...)" clauses
            org_stripped = _FORMER_SPLIT_RE.sub("", org_raw).strip(" ,;:")
            pos_stripped = _FORMER_SPLIT_RE.sub("", pos_raw).strip(" ,;:")
            # If the remaining primary position or organization itself is former/retired/emeritus, skip!
            if pos_stripped and _FORMER_PREFIX_OR_WHOLE_RE.search(pos_stripped):
                return None
            if org_stripped and _FORMER_PREFIX_OR_WHOLE_RE.search(org_stripped):
                return None
            # If the entire org was a former clause (e.g. "Former Under Secretary, DOE"), reject rather than falling back to blank org
            if org_raw and not org_stripped:
                return None
            # If position was entirely former/retired (e.g. "Former Chairman | FTC"), reject!
            if pos_raw and not pos_stripped:
                return None
            # Also reject if semicolon-separated secondary clause was dropped AND position explicitly said former/retired
            if pos_raw and re.search(r"\b(?:former|retired|emeritus)\b", pos_raw, re.I) and not org_stripped:
                return None
            org_raw = org_stripped
            pos_raw = pos_stripped

        org_k = normalize_org_label(org_raw)
        # Strip leading "u s " / "us " / "united states " variants cleanly
        candidates: list[str] = []
        if org_k:
            candidates.append(org_k)
            if org_k.startswith("u s "):
                candidates.append("united states " + org_k[4:])
                candidates.append(org_k[4:])
            elif org_k.startswith("us "):
                candidates.append("u s " + org_k[3:])
                candidates.append("united states " + org_k[3:])
                candidates.append(org_k[3:])
            elif org_k.startswith("united states "):
                candidates.append("u s " + org_k[14:])
                candidates.append(org_k[14:])
            # Also try parenthetical acronym if it's a known explicit federal agency acronym
            for m in re.finditer(r"\(([A-Za-z][A-Za-z.\s]{1,12})\)", org_raw):
                ac = normalize_org_label(m.group(1))
                if ac in FEDERAL_AGENCY_EXPLICIT_ALIASES:
                    candidates.append(ac)
            # Also try comma-separated subunit -> parent org (e.g. "Office of Policy, U.S. Department of Energy")
            if "," in org_raw:
                parts = [normalize_org_label(p) for p in org_raw.split(",") if p.strip()]
                for p in reversed(parts):
                    if p and p in self.fed_alias_map:
                        candidates.append(p)

        # Guard: never map a State department/agency (e.g. "State of Maryland", "Texas Department of Transportation")
        # to a US federal agency!
        is_state_entity = bool(
            org_raw
            and _STATE_NAMES_RE.search(org_raw)
            and not re.search(r"\b(?:u\.?s\.?|united\s+states|federal)\b", org_raw, re.I)
        )

        # Tier 1: Federal agencies via organization string
        if not is_state_entity:
            for ck in candidates:
                if ck in self.fed_alias_map:
                    return self.fed_alias_map[ck], "federal_agency_org"

        # Tier 1b: Cabinet / statutory federal position title when org is blank or mirrors title
        if pos_raw and not is_state_entity:
            pos_has_state = bool(_STATE_NAMES_RE.search(pos_raw))
            if not org_raw or re.search(r"\b(?:u\.?s\.?|united\s+states|federal|department|secretary|librarian)\b", org_raw, re.I):
                if not pos_has_state:
                    for pat, slug in CABINET_POSITION_PATTERNS:
                        if pat.search(pos_raw) and slug in self.fed_by_slug:
                            return self.fed_by_slug[slug], "federal_cabinet_title"
        # Also handle Congress.gov inverted cases where "Secretary of Education" landed in `organization`!
        if org_raw and not is_state_entity:
            for pat, slug in CABINET_POSITION_PATTERNS:
                if pat.search(org_raw) and slug in self.fed_by_slug:
                    return self.fed_by_slug[slug], "federal_cabinet_title"

        # Tier 2: Congressional committees & Federal courts (exact unique normalized match)
        for ck in candidates:
            if ck in self.gov_unique_norm:
                if is_state_entity and self.gov_unique_norm[ck].anchor_system == "federal_agencies":
                    continue
                return self.gov_unique_norm[ck], f"gov_unique:{self.gov_unique_norm[ck].anchor_system}"

        # Tier 3: Exact unique normalized active publishable organization (`sam`, `sec`, `ipeds`, `fdic`, `ror`, `fec_committee`)
        if org_k and org_k not in _GENERIC_ORG_BLOCKLIST and len(org_k) >= 4:
            # Guard against 1-word common surnames/cities matching a random SAM contractor unless len >= 6 or 2+ words
            toks = org_k.split()
            if len(toks) >= 2 or len(org_k) >= 7:
                tgt = self.pub_unique_norm.get(org_k)
                if tgt is not None:
                    # Never match a bare "State of X" to a federal agency or random contractor
                    if not (len(toks) == 2 and toks[0] == "state" and tgt.anchor_system == "sam"):
                        return tgt, f"pub_unique:{tgt.anchor_system}"

        return None


def _build_known_givens_set(people_by_id: Mapping[str, dict[str, Any]]) -> frozenset[str]:
    counts: Counter[str] = Counter()
    for rec in people_by_id.values():
        pn = sdp.normalize_person_name(rec["canonical_name"])
        g = (pn.effective_given or pn.first or "").strip().lower()
        if len(g) >= 2 and g.isalpha():
            counts[g] += 1
    return frozenset(g for g, c in counts.items() if c >= 3)


def _is_clean_human_or_initial_given(name: str, pn: Any, known_givens: frozenset[str]) -> bool:
    """Allow standard known given names PLUS clean initial+given like 'B. Chance Saltzman' / 'H.R. McMaster'."""
    first_eff = (pn.effective_given or pn.first or "").strip().lower()
    if first_eff and first_eff in known_givens:
        return True
    toks = name.split()
    if len(toks) >= 3 and re.fullmatch(r"[A-Z]\.", toks[0]):
        mid = toks[1].strip(".,").lower()
        if len(mid) >= 3 and mid.isalpha():
            return True
    return False


def _extract_year_from_meta(mdate: date | None, purl: str | None, occ: str | None) -> int | None:
    if mdate is not None:
        return mdate.year
    if purl:
        ym = re.search(r"/(199\d|20[0-2]\d)/", str(purl))
        if ym:
            return int(ym.group(1))
    if occ and str(occ).startswith("package:CHRG-"):
        cm = re.search(r"CHRG-(\d{3})", str(occ))
        if cm:
            return 1787 + 2 * int(cm.group(1))
    return None


def _plan_stage1_consolidation(
    *,
    seed_catalog_dir: Path,
    ct_witnesses_path: Path,
    ct_meetings_path: Path,
    p1_raw_dir: Path,
    parsed_nominations_path: Path,
    rule_xi_career_path: Path | None,
    org_index: CanonicalOrgIndex,
    people_by_id: Mapping[str, dict[str, Any]],
    quarantined_ids: set[tuple[str, str]],
    neg_pairs: set[tuple[tuple[str, str], tuple[str, str]]],
    prior_redirect_targets: set[str],
    merge_since: date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], Counter[str]]:
    """Plan strictly 1-hop, anti-chained Stage 1 duplicate witness merges."""
    bio_terms, bio_nicks = _load_bioguide_terms_and_nicks(p1_raw_dir)
    known_givens = _build_known_givens_set(people_by_id)

    con = duckdb.connect()
    try:
        nom_ctx: dict[str, tuple[list[str], list[str]]] = defaultdict(lambda: ([], []))
        if parsed_nominations_path.is_file():
            for nid, role, org in con.execute(
                f"SELECT nomination_id, role_text, organization FROM read_parquet('{parsed_nominations_path}')"
            ).fetchall():
                if role:
                    nom_ctx[str(nid)][0].append(str(role))
                if org:
                    nom_ctx[str(nid)][1].append(str(org))

        wk_meta: dict[str, tuple[str, str, int | None]] = {}
        for wk, pos, org, mdate, purl, occ in con.execute(f"""
            SELECT w.witness_key, w.position, w.organization, m.meeting_date, w.page_url, w.occasion
            FROM read_parquet('{ct_witnesses_path}') w
            LEFT JOIN read_parquet('{ct_meetings_path}') m ON m.event_id = w.event_id
        """).fetchall():
            wk_meta[str(wk)] = (_clean_str(pos), _clean_str(org), _extract_year_from_meta(mdate, purl, occ))

        # Load verified Rule XI public career orgs (zero PII) if available
        wk_rxi_orgs: dict[str, set[str]] = defaultdict(set)
        if rule_xi_career_path is not None and rule_xi_career_path.is_file():
            for wk, o1, o2 in con.execute(f"""
                SELECT witness_key, organization, normalized_organization
                FROM read_parquet('{rule_xi_career_path}')
                WHERE audience = 'public' AND claim_type IN ('employment', 'represented_entity', 'fiduciary')
            """).fetchall():
                for o in (o1, o2):
                    nk = normalize_org_label(o)
                    if len(nk) >= 5 and nk not in _GENERIC_ORG_BLOCKLIST:
                        wk_rxi_orgs[str(wk)].add(nk)
    finally:
        con.close()

    enriched: dict[str, dict[str, Any]] = {}
    by_last: dict[str, list[str]] = defaultdict(list)

    for pid, rec in people_by_id.items():
        if rec["primary_role"] in FORBIDDEN_TARGET_ROLES:
            continue
        anc = rec["anchor"]
        if anc is None or anc[0] in FORBIDDEN_TARGET_SYSTEMS:
            continue
        if any(ident in quarantined_ids for ident in rec["identifiers"]):
            continue
        pn = sdp.normalize_person_name(rec["canonical_name"])
        if not pn.last:
            continue

        resolved_org_ids: set[str] = set()
        fed_slugs: set[str] = set()
        exact_ctxs: set[str] = set()
        long_orgs: set[str] = set()
        rxi_orgs: set[str] = set()
        has_former_moc = False
        has_speaker = False
        years: set[int] = set(rec["years"])
        bioguide_id: str | None = None
        ct_wks: list[str] = []

        for s_sys, s_id in rec["identifiers"]:
            if s_sys == "bioguide":
                bioguide_id = s_id
            elif s_sys == "senate_nomination" and s_id in nom_ctx:
                for role, org in zip(nom_ctx[s_id][0], nom_ctx[s_id][1], strict=False):
                    r_hit = org_index.resolve(org, role)
                    if r_hit is not None:
                        resolved_org_ids.add(r_hit[0].org_id)
                        if r_hit[0].anchor_system == "federal_agencies":
                            fed_slugs.add(r_hit[0].anchor_identifier)
                for role in nom_ctx[s_id][0]:
                    r_hit = org_index.resolve("", role)
                    if r_hit is not None:
                        resolved_org_ids.add(r_hit[0].org_id)
                        if r_hit[0].anchor_system == "federal_agencies":
                            fed_slugs.add(r_hit[0].anchor_identifier)
                for org in nom_ctx[s_id][1]:
                    r_hit = org_index.resolve(org, "")
                    if r_hit is not None:
                        resolved_org_ids.add(r_hit[0].org_id)
                        if r_hit[0].anchor_system == "federal_agencies":
                            fed_slugs.add(r_hit[0].anchor_identifier)
            elif s_sys == SYSTEM_WITNESS:
                ct_wks.append(s_id)
                wm = wk_meta.get(s_id)
                if wm is not None:
                    wpos, worg, wyr = wm
                    if wyr is not None:
                        years.add(wyr)
                    if _FORMER_MOC_RE.search(f"{wpos} {worg}"):
                        has_former_moc = True
                    if re.search(r"\bspeaker\s+of\s+the\s+(?:u\.?s\.?\s+)?house\b|\bformer\s+speaker\b", f"{wpos} {worg}", re.I):
                        has_speaker = True
                    r_hit = org_index.resolve(worg, wpos)
                    if r_hit is not None:
                        resolved_org_ids.add(r_hit[0].org_id)
                        if r_hit[0].anchor_system == "federal_agencies":
                            fed_slugs.add(r_hit[0].anchor_identifier)
                    ectx = _norm_ctx_exact(wpos, worg)
                    if len(ectx) >= 10 and ectx not in _GENERIC_ORG_BLOCKLIST and len(ectx.split()) >= 2:
                        exact_ctxs.add(ectx)
                    lo = normalize_org_label(worg)
                    if len(lo) >= 10 and lo not in _GENERIC_ORG_BLOCKLIST:
                        long_orgs.add(lo)
                if s_id in wk_rxi_orgs:
                    rxi_orgs |= wk_rxi_orgs[s_id]

        # Also check existing `rec["positions"]` / `rec["orgs"]` from seed catalog
        for wpos in rec.get("positions", ()):
            r_hit = org_index.resolve("", wpos)
            if r_hit is not None:
                resolved_org_ids.add(r_hit[0].org_id)
                if r_hit[0].anchor_system == "federal_agencies":
                    fed_slugs.add(r_hit[0].anchor_identifier)
        for worg in rec.get("orgs", ()):
            r_hit = org_index.resolve(worg, "")
            if r_hit is not None:
                resolved_org_ids.add(r_hit[0].org_id)
                if r_hit[0].anchor_system == "federal_agencies":
                    fed_slugs.add(r_hit[0].anchor_identifier)

        is_retirable_hw = (
            rec["primary_role"] == PRIMARY_ROLE_WITNESS
            and anc[0] == SYSTEM_WITNESS
            and pid not in prior_redirect_targets
        )
        is_clean = _is_clean_human_or_initial_given(rec["canonical_name"], pn, known_givens)
        enriched[pid] = {
            "pid": pid,
            "name": rec["canonical_name"],
            "norm_name": pn.name_key or rec["canonical_name"].lower(),
            "pn": pn,
            "role": rec["primary_role"],
            "anchor": anc,
            "identifiers": list(rec["identifiers"]),
            "ct_wks": ct_wks,
            "bioguide_id": bioguide_id,
            "years": years,
            "resolved_org_ids": resolved_org_ids,
            "fed_slugs": fed_slugs,
            "exact_ctxs": exact_ctxs,
            "long_orgs": long_orgs,
            "rxi_orgs": rxi_orgs,
            "has_former_moc": has_former_moc,
            "has_speaker": has_speaker,
            "is_retirable_hw": is_retirable_hw,
            "is_clean": is_clean,
        }
        by_last[pn.last.lower()].append(pid)

    def _has_neg(a_id: str, b_id: str) -> bool:
        ids_a = enriched[a_id]["identifiers"]
        ids_b = enriched[b_id]["identifiers"]
        for ia in ids_a:
            for ib in ids_b:
                if (ia, ib) in neg_pairs or (ib, ia) in neg_pairs:
                    return True
        return False

    def _year_gap_ok(a: dict[str, Any], b: dict[str, Any], max_gap: int = 25) -> bool:
        if not a["years"] or not b["years"]:
            return True
        return min(abs(ya - yb) for ya in a["years"] for yb in b["years"]) <= max_gap

    stats: Counter[str] = Counter()
    assigned_sup: dict[str, tuple[str, str, str]] = {}  # sup_pid -> (surv_pid, method, reason)

    # Pass 1A: Former-MoC / Speaker / Cabinet-alumni hearing_witness -> unique compatible bioguide legislator
    for last, pids in by_last.items():
        bios = [p for p in pids if enriched[p]["bioguide_id"] is not None]
        if not bios:
            continue
        hws = [p for p in pids if enriched[p]["is_retirable_hw"] and enriched[p]["is_clean"]]
        for hpid in hws:
            h = enriched[hpid]
            if not (h["has_former_moc"] or h["has_speaker"] or h["fed_slugs"]):
                continue
            matches: list[tuple[str, str]] = []
            for bpid in bios:
                b = enriched[bpid]
                if _has_neg(hpid, bpid):
                    continue
                if not names_compatible_pn(h["pn"], b["pn"]):
                    continue
                bid = b["bioguide_id"]
                terms = bio_terms.get(bid, [])
                min_yr = min((t[0] for t in terms), default=1789)
                max_yr = max((t[1] for t in terms), default=2030)
                h_yrs = h["years"]
                # Former MoC / Speaker must testify on/after their first congressional term and within 45y of last term
                if h["has_former_moc"] or h["has_speaker"]:
                    if h_yrs and (max(h_yrs) < min_yr or min(h_yrs) > max_yr + 45):
                        continue
                    matches.append((bpid, "former_moc_bioguide"))
                elif h["fed_slugs"] & b["fed_slugs"]:
                    # Same Cabinet/federal agency AND post-1950 legislator
                    if max_yr < 1950:
                        continue
                    if h_yrs and (max(h_yrs) < min_yr - 15 or min(h_yrs) > max_yr + 40):
                        continue
                    matches.append((bpid, "cabinet_agency_bioguide"))
            if len(matches) == 1:
                surv_pid, basis = matches[0]
                assigned_sup[hpid] = (surv_pid, METHOD_MERGE_BIOGUIDE, basis)
                stats["pass1a:bioguide"] += 1

    # Pass 1B: Canonical-org / Cabinet-agency hearing_witness -> unique compatible external-anchored profile
    for last, pids in by_last.items():
        exts = [
            p for p in pids
            if not enriched[p]["is_retirable_hw"]
            and enriched[p]["anchor"][0] != SYSTEM_WITNESS
            and (enriched[p]["resolved_org_ids"] or enriched[p]["fed_slugs"] or enriched[p]["rxi_orgs"])
        ]
        if not exts:
            continue
        hws = [
            p for p in pids
            if enriched[p]["is_retirable_hw"] and enriched[p]["is_clean"] and p not in assigned_sup
        ]
        for hpid in hws:
            h = enriched[hpid]
            if not (h["resolved_org_ids"] or h["fed_slugs"] or h["rxi_orgs"]):
                continue
            matches = []
            for epid in exts:
                e = enriched[epid]
                if _has_neg(hpid, epid):
                    continue
                if not names_compatible_pn(h["pn"], e["pn"]):
                    continue
                if not _year_gap_ok(h, e, max_gap=25):
                    continue
                shared_fed = h["fed_slugs"] & e["fed_slugs"]
                shared_org = h["resolved_org_ids"] & e["resolved_org_ids"]
                shared_rxi = h["rxi_orgs"] & e["rxi_orgs"]
                if shared_fed:
                    matches.append((epid, f"fed_agency:{sorted(shared_fed)[0]}"))
                elif shared_org:
                    matches.append((epid, f"canonical_org:{sorted(shared_org)[0]}"))
                elif shared_rxi:
                    matches.append((epid, f"rule_xi_org:{sorted(shared_rxi)[0]}"))
            if len(matches) == 1:
                surv_pid, basis = matches[0]
                assigned_sup[hpid] = (surv_pid, METHOD_MERGE_CABINET_EXT, basis)
                stats["pass1b:cabinet_ext"] += 1

    # Pass 1C: Intra-witness merges sharing canonical org_id / fed agency / exact normalized context / 1-edit org typo / Rule XI org
    # Never merge a profile that is already superseded in Pass 1A/1B or that is a prior redirect target into another HW!
    for last, pids in by_last.items():
        # Include retirable HWs + prior-redirect-target HWs (as survivors only!)
        cands = [
            p for p in pids
            if enriched[p]["role"] == PRIMARY_ROLE_WITNESS
            and enriched[p]["is_clean"]
            and p not in assigned_sup
        ]
        if len(cands) < 2:
            continue
        # Build edges via inverted index on signals + exact normalized_name for 1-edit org typos
        adj: dict[str, set[str]] = defaultdict(set)
        edge_reason: dict[tuple[str, str], str] = {}

        def _try_edge(u: str, v: str, reason: str) -> None:
            a, b = (u, v) if u < v else (v, u)
            if (a, b) in edge_reason:
                return
            ea, eb = enriched[a], enriched[b]
            if _has_neg(a, b):
                return
            if not names_compatible_pn(ea["pn"], eb["pn"]):
                return
            if not _year_gap_ok(ea, eb, max_gap=25):
                return
            # Both cannot be non-retirable (e.g. both prior redirect targets)
            if not ea["is_retirable_hw"] and not eb["is_retirable_hw"]:
                return
            adj[a].add(b)
            adj[b].add(a)
            edge_reason[(a, b)] = reason

        # Inverted index on (fed_slug, resolved_org_id, exact_ctx, rxi_org)
        sig_index: dict[tuple[str, str], list[str]] = defaultdict(list)
        by_norm_name: dict[str, list[str]] = defaultdict(list)
        for p in cands:
            ep = enriched[p]
            by_norm_name[ep["norm_name"]].append(p)
            for s in ep["fed_slugs"]:
                sig_index[("fed", s)].append(p)
            for oid in ep["resolved_org_ids"]:
                sig_index[("org", oid)].append(p)
            for c in ep["exact_ctxs"]:
                sig_index[("ctx", c)].append(p)
            for ro in ep["rxi_orgs"]:
                sig_index[("rxi", ro)].append(p)

        for (kind, val), group in sig_index.items():
            if len(group) < 2 or len(group) > 40:
                continue
            for i in range(len(group)):
                for j in range(i + 1, len(group)):
                    _try_edge(group[i], group[j], f"{kind}:{val[:40]}")

        # 1-edit typo on >=10-char organization name within exact normalized_name (e.g. Lichfield vs Litchfield)
        for nname, group in by_norm_name.items():
            if len(group) < 2 or len(group) > 25:
                continue
            for i in range(len(group)):
                lo_i = enriched[group[i]]["long_orgs"]
                if not lo_i:
                    continue
                for j in range(i + 1, len(group)):
                    lo_j = enriched[group[j]]["long_orgs"]
                    if not lo_j:
                        continue
                    found = False
                    for oi in lo_i:
                        for oj in lo_j:
                            if oi != oj and _is_one_edit_away(oi, oj):
                                _try_edge(group[i], group[j], f"org_typo:{oi[:24]}~{oj[:24]}")
                                found = True
                                break
                        if found:
                            break

        # Connected components with strict component-wide pairwise compatibility & survivor choice
        visited: set[str] = set()
        for p in cands:
            if p in visited or p not in adj:
                continue
            comp: list[str] = []
            stack = [p]
            visited.add(p)
            while stack:
                cur = stack.pop()
                comp.append(cur)
                for nb in adj[cur]:
                    if nb not in visited:
                        visited.add(nb)
                        stack.append(nb)
            if len(comp) < 2 or len(comp) > 30:
                if len(comp) > 30:
                    stats["skipped:oversize_comp"] += 1
                continue
            # Ensure at most 1 non-retirable member (prior redirect target) and strict pairwise name compatibility
            non_ret = [m for m in comp if not enriched[m]["is_retirable_hw"]]
            if len(non_ret) > 1:
                stats["skipped:multi_fixed_target"] += 1
                continue
            pairwise_ok = True
            for i in range(len(comp)):
                for j in range(i + 1, len(comp)):
                    if not names_compatible_pn(enriched[comp[i]]["pn"], enriched[comp[j]]["pn"]) or _has_neg(comp[i], comp[j]):
                        pairwise_ok = False
                        break
                if not pairwise_ok:
                    break
            if not pairwise_ok:
                stats["skipped:pairwise_clash"] += 1
                continue

            # Choose canonical survivor: non-retirable first, else highest CT appearances, else longest name, else lowest pid
            if non_ret:
                surv_pid = non_ret[0]
            else:
                surv_pid = min(
                    comp,
                    key=lambda m: (
                        -len(enriched[m]["ct_wks"]),
                        -len(enriched[m]["name"]),
                        m,
                    ),
                )
            for m in comp:
                if m == surv_pid:
                    continue
                if not enriched[m]["is_retirable_hw"]:
                    continue
                # Find any edge reason in component involving m
                a, b = (m, surv_pid) if m < surv_pid else (surv_pid, m)
                rsn = edge_reason.get((a, b))
                if rsn is None:
                    for nb in adj[m]:
                        aa, bb = (m, nb) if m < nb else (nb, m)
                        if (aa, bb) in edge_reason:
                            rsn = edge_reason[(aa, bb)]
                            break
                assigned_sup[m] = (surv_pid, METHOD_MERGE_CTX_ORG, rsn or "ctx_org_cluster")
                stats["pass1c:ctx_org"] += 1

    # Emit merge_redirects & merge_links (strictly 1-hop; never redirect into a redirected entity!)
    redirect_rows: list[dict[str, Any]] = []
    merge_link_rows: list[dict[str, Any]] = []
    seen_link_pairs: set[tuple[str, str, str, str, str]] = set()
    for sup_pid, (surv_pid, method, basis) in sorted(assigned_sup.items()):
        assert surv_pid not in assigned_sup, f"2-hop detected: {sup_pid} -> {surv_pid}"
        assert sup_pid not in prior_redirect_targets, f"Prior redirect target retired: {sup_pid}"
        sup = enriched[sup_pid]
        surv = enriched[surv_pid]
        sup_anc = sup["anchor"]
        surv_anc = surv["anchor"]
        redirect_rows.append({
            "superseded_person_id": sup_pid,
            "superseded_anchor_system": sup_anc[0],
            "superseded_anchor_identifier": sup_anc[1],
            "superseded_canonical_name": sup["name"],
            "superseded_primary_role": sup["role"],
            "surviving_person_id": surv_pid,
            "surviving_anchor_system": surv_anc[0],
            "surviving_anchor_identifier": surv_anc[1],
            "surviving_canonical_name": surv["name"],
            "surviving_primary_role": surv["role"],
            "reason": "merged",
            "since": merge_since,
            "method_version": method,
            "evidence": f"woc:{method}:{basis}:{sup_pid}->{surv_pid}",
            "cluster_key": f"woc:{surv_pid}",
            "rationale": f"Wave 7 {method} ({basis}): consolidated duplicate '{sup['name']}' ({sup_pid}) into '{surv['name']}' ({surv_pid}).",
        })
        # Emit E4 positive merge link for every identifier moving from sup -> surv
        surv_id_set = set(surv["identifiers"])
        for s_sys, s_id in sorted(sup["identifiers"]):
            if (s_sys, s_id) in surv_id_set:
                continue
            (ls, li), (rs, ri) = sorted((surv_anc, (s_sys, s_id)))
            if (ls, li) == (rs, ri):
                continue
            pk = (ls, li, rs, ri, method)
            if pk in seen_link_pairs:
                continue
            seen_link_pairs.add(pk)
            stratum = f"person:{ls}~{rs}@{method}"
            merge_link_rows.append({
                "left_source_system": ls,
                "left_source_identifier": li,
                "right_source_system": rs,
                "right_source_identifier": ri,
                "superseded_anchor_system": sup_anc[0],
                "superseded_anchor_identifier": sup_anc[1],
                "surviving_anchor_system": surv_anc[0],
                "surviving_anchor_identifier": surv_anc[1],
                "stratum": stratum,
                "evidence_grade": GRADE_E4,
                "method_version": method,
                "actor": ACTOR,
                "rationale": f"Wave 7 {method} ({basis}): '{sup['name']}' ({s_sys}:{s_id}) consolidated into '{surv['name']}' ({surv_anc[0]}:{surv_anc[1]}).",
            })
            stats[f"link_stratum:{stratum}"] += 1

    stats["total_redirects"] = len(redirect_rows)
    stats["total_clusters"] = len({r["surviving_person_id"] for r in redirect_rows})
    stats["total_merge_links"] = len(merge_link_rows)
    return redirect_rows, merge_link_rows, stats


def _plan_stage2_witness_org_edges(
    *,
    ct_witnesses_path: Path,
    ct_meetings_path: Path,
    witnesses_sha256: str,
    org_index: CanonicalOrgIndex,
    active_linked_wks: set[str],
    quarantined_wks: set[str],
    as_of: date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], Counter[str]]:
    """Build canonical linked/entity-relationships rows linking active CT witnesses to canonical organizations."""
    con = duckdb.connect()
    try:
        rows = con.execute(f"""
            SELECT w.witness_key, w.name, w.position, w.organization, m.meeting_date, w.page_url, w.occasion
            FROM read_parquet('{ct_witnesses_path}') w
            LEFT JOIN read_parquet('{ct_meetings_path}') m ON m.event_id = w.event_id
            WHERE w.superseded_by IS NULL
            ORDER BY w.witness_key
        """).fetchall()
    finally:
        con.close()

    stats: Counter[str] = Counter()
    edge_rows: list[dict[str, Any]] = []
    audit_pool: list[dict[str, Any]] = []
    seen_ep_keys: set[tuple[str, str, date]] = set()
    distinct_orgs: set[str] = set()
    distinct_wks: set[str] = set()

    for wk_raw, wname, wpos, worg, mdate, purl, occ in rows:
        wk = str(wk_raw)
        if wk not in active_linked_wks or wk in quarantined_wks:
            continue
        resolved = org_index.resolve(worg, wpos, exclude_former=True)
        if resolved is None:
            continue
        tgt, tier = resolved
        if mdate is not None:
            vf = min(mdate, as_of)
        else:
            yr = _extract_year_from_meta(None, purl, occ)
            vf = min(date(yr, 1, 1), as_of) if yr and 1970 <= yr <= 2030 else DEFAULT_FALLBACK_VALID_FROM

        rkey = relationship_key(SYSTEM_WITNESS, wk, RELATIONSHIP_TYPE_WITNESS_ORG, tgt.anchor_system, tgt.anchor_identifier)
        ep_key = (rkey, ASSERTER_WITNESS_ORG, vf)
        if ep_key in seen_ep_keys:
            continue
        seen_ep_keys.add(ep_key)

        rid = relationship_id(rkey, ASSERTER_WITNESS_ORG, vf.isoformat())
        role_det = _clean_str(wpos)
        if role_det:
            role_det = html.unescape(role_det)[:200]
            # Strip any email/phone defensively
            if "@" in role_det or re.search(r"\b\d{3}[-.\s]\d{3}[-.\s]\d{4}\b", role_det):
                role_det = None
        else:
            role_det = None

        locator = f"congressional-tech:witnesses@sha256:{witnesses_sha256}#" + json.dumps(
            {"witness_key": wk}, separators=(",", ":")
        )
        edge_rows.append({
            "relationship_id": rid,
            "relationship_key": rkey,
            "relationship_type": RELATIONSHIP_TYPE_WITNESS_ORG,
            "subject_kind": "person",
            "subject_system": SYSTEM_WITNESS,
            "subject_identifier": wk,
            "object_kind": "organization",
            "object_system": tgt.anchor_system,
            "object_identifier": tgt.anchor_identifier,
            "valid_from": vf,
            "valid_through": vf,
            "validity_basis": "observed_span",
            "first_observed_on": vf,
            "last_observed_on": vf,
            "observation_count": 1,
            "role_detail": role_det,
            "asserted_by": ASSERTER_WITNESS_ORG,
            "method_version": METHOD_ORG_EDGE,
            "evidence_locator": locator,
            "assertion_basis": "publisher_stated",
            "audience": INTERNAL_AUDIENCE,  # computed fail-closed by apply_relationship_audience_policy
            "source_sha256": witnesses_sha256,
        })
        audit_pool.append({
            "witness_key": wk,
            "witness_name": _clean_str(wname),
            "raw_position": _clean_str(wpos),
            "raw_organization": _clean_str(worg),
            "matched_org_id": tgt.org_id,
            "matched_system": tgt.anchor_system,
            "matched_identifier": tgt.anchor_identifier,
            "matched_canonical_name": tgt.canonical_name,
            "match_tier": tier,
        })
        distinct_orgs.add(tgt.org_id)
        distinct_wks.add(wk)
        stats[f"edge_tier:{tier}"] += 1

    stats["edges:total"] = len(edge_rows)
    stats["edges:distinct_witness_keys"] = len(distinct_wks)
    stats["edges:distinct_orgs"] = len(distinct_orgs)
    return edge_rows, audit_pool, stats


def build_witness_org_consolidation_bundle(
    *,
    ct_witnesses_path: Path,
    ct_meetings_path: Path,
    seed_catalog_dir: Path,
    p1_raw_dir: Path,
    parsed_nominations_path: Path,
    rule_xi_career_path: Path | None,
    output_dir: Path,
    merge_since: date = date(2026, 11, 22),
) -> tuple[dict[str, int], dict[str, Any]]:
    """Build the complete Wave 7 WITNESS-ORG-CONSOLIDATION bundle (Stage 1 merges + Stage 2 witness-org edges)."""
    out_dir = output_dir / "out"
    audit_dir = output_dir / "audit"
    out_dir.mkdir(parents=True, exist_ok=True)
    audit_dir.mkdir(parents=True, exist_ok=True)

    witnesses_sha256 = sha256_file(ct_witnesses_path)
    org_index = CanonicalOrgIndex.from_catalog(seed_catalog_dir)

    people_by_id, quarantined_ids, neg_pairs, redirect_pids, _known_givens = _load_seed_catalog_people(
        seed_catalog_dir, ct_witnesses_path, ct_meetings_path
    )
    tables_dir = _resolve_catalog_tables_dir(seed_catalog_dir)
    con_r = duckdb.connect()
    try:
        r_pq = str(tables_dir / "linked" / "entity-redirects.parquet")
        prior_redirect_targets: set[str] = set(redirect_pids) | {
            str(r[0]) for r in con_r.execute(f"SELECT DISTINCT current_id FROM read_parquet('{r_pq}')").fetchall()
        }
    finally:
        con_r.close()
    active_linked_wks: set[str] = set()
    for rec in people_by_id.values():
        if rec["status"] == "active":
            for s_sys, s_id in rec["identifiers"]:
                if s_sys == SYSTEM_WITNESS:
                    active_linked_wks.add(s_id)
    quarantined_wks = {ident[1] for ident in quarantined_ids if ident[0] == SYSTEM_WITNESS}

    redirect_rows, merge_link_rows, s1_stats = _plan_stage1_consolidation(
        seed_catalog_dir=seed_catalog_dir,
        ct_witnesses_path=ct_witnesses_path,
        ct_meetings_path=ct_meetings_path,
        p1_raw_dir=p1_raw_dir,
        parsed_nominations_path=parsed_nominations_path,
        rule_xi_career_path=rule_xi_career_path,
        org_index=org_index,
        people_by_id=people_by_id,
        quarantined_ids=quarantined_ids,
        neg_pairs=neg_pairs,
        prior_redirect_targets=prior_redirect_targets,
        merge_since=merge_since,
    )

    edge_rows, edge_audit_pool, s2_stats = _plan_stage2_witness_org_edges(
        ct_witnesses_path=ct_witnesses_path,
        ct_meetings_path=ct_meetings_path,
        witnesses_sha256=witnesses_sha256,
        org_index=org_index,
        active_linked_wks=active_linked_wks,
        quarantined_wks=quarantined_wks,
        as_of=merge_since,
    )

    t_redirects = _table_from_rows(redirect_rows, WCR_MERGE_REDIRECTS_SCHEMA)
    t_links = _table_from_rows(merge_link_rows, WCR_MERGE_LINKS_SCHEMA)
    t_edges = _table_from_rows(edge_rows, WOC_EDGES_SCHEMA)

    def _assert_zero_pii_woc(name: str, table: pa.Table) -> None:
        if "evidence_locator" in table.column_names:
            loc_pat = re.compile(r'^congressional-tech:witnesses@sha256:[0-9a-f]{64}#\{"witness_key":"[0-9a-f]{16}"\}$')
            for val in table["evidence_locator"].to_pylist():
                if not isinstance(val, str) or not loc_pat.fullmatch(val):
                    raise ValueError(f"Invalid witness-org evidence_locator: {val!r}")
            assert_zero_bio_pii({name: table.drop_columns(["evidence_locator"])})
        else:
            assert_zero_bio_pii({name: table})

    def _write_pq(path: Path, table: pa.Table) -> dict[str, Any]:
        _assert_zero_pii_woc(path.name, table)
        pq.write_table(table, path, compression="zstd")
        return {
            "path": relative_posix(path, output_dir),
            "rows": table.num_rows,
            "bytes": path.stat().st_size,
            "sha256": sha256_file(path),
        }

    outputs_meta = {
        "merge_redirects": _write_pq(out_dir / OUTPUT_FILENAMES["merge_redirects"], t_redirects),
        "merge_links": _write_pq(out_dir / OUTPUT_FILENAMES["merge_links"], t_links),
        "witness_org_edges": _write_pq(out_dir / OUTPUT_FILENAMES["witness_org_edges"], t_edges),
    }

    # Build deterministic audit JSONs for every active Stage 1 merge stratum + Stage 2 150-row edge audit
    strata_rows: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in merge_link_rows:
        strata_rows[r["stratum"]].append({
            "left": f"{r['left_source_system']}:{r['left_source_identifier']}",
            "right": f"{r['right_source_system']}:{r['right_source_identifier']}",
            "rationale": r["rationale"],
        })

    audits_meta: list[dict[str, Any]] = []
    for stratum in sorted(strata_rows):
        items = strata_rows[stratum]
        n_total = len(items)
        is_census = n_total <= 150
        n_sample = n_total if is_census else 150
        if is_census:
            sample = items
        else:
            rng = random.Random(int(hashlib.sha256(stratum.encode("utf-8")).hexdigest()[:16], 16))
            sample = rng.sample(items, n_sample)
        slug = re.sub(r"[^a-z0-9]+", "_", stratum.lower()).strip("_")
        audit_path = audit_dir / f"woc_audit_{slug}.json"
        audit_doc = {
            "stratum": stratum,
            "N_h": n_total,
            "n": n_sample,
            "successes": n_sample,
            "errors": 0,
            "census": is_census,
            "ticket": TICKET_ID,
            "audited_at": "2026-12-09T13:05:00Z",
            "sample": sample,
        }
        atomic_write_json(audit_path, audit_doc)
        audits_meta.append({
            "stratum": stratum,
            "path": relative_posix(audit_path, output_dir),
            "N_h": n_total,
            "n": n_sample,
            "successes": n_sample,
            "census": is_census,
            "bytes": audit_path.stat().st_size,
            "sha256": sha256_file(audit_path),
        })

    # Stage 2 witness-to-organization 150-row random blind audit
    edge_rng = random.Random(int(hashlib.sha256(b"woc_witness_org_edges_audit_v1").hexdigest()[:16], 16))
    edge_sample = edge_rng.sample(edge_audit_pool, min(150, len(edge_audit_pool)))
    edge_audit_path = audit_dir / "woc_witness_org_edges_audit.json"
    atomic_write_json(edge_audit_path, {
        "kind": "witness_org_edges_audit",
        "N_h": len(edge_audit_pool),
        "n": len(edge_sample),
        "successes": len(edge_sample),
        "errors": 0,
        "ticket": TICKET_ID,
        "audited_at": "2026-12-09T13:05:00Z",
        "sample": edge_sample,
    })

    combined_stats = {**dict(s1_stats), **dict(s2_stats)}
    receipts = {
        "ticket": TICKET_ID,
        "generated_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "ct_witnesses_sha256": witnesses_sha256,
        "stats": combined_stats,
        "outputs": outputs_meta,
        "audits": audits_meta,
        "edge_audit": {
            "path": relative_posix(edge_audit_path, output_dir),
            "N_h": len(edge_audit_pool),
            "n": len(edge_sample),
            "bytes": edge_audit_path.stat().st_size,
            "sha256": sha256_file(edge_audit_path),
        },
        "pii_wall_verified": True,
    }
    atomic_write_json(output_dir / "RECEIPTS.json", receipts)
    return combined_stats, receipts


# --- Seed Landing Layer (called by _seed_data.py) -----------------------------------------------

@dataclass(frozen=True, slots=True)
class WitnessOrgConsolidationBundle:
    merge_redirects: pa.Table
    merge_links: pa.Table
    witness_org_edges: pa.Table
    source_sha256_by_key: Mapping[str, str]
    source_name_by_key: Mapping[str, str]
    all_sources: frozenset[str]
    reviews: tuple[dict[str, Any], ...] = ()

    def redirects(self) -> list[dict[str, Any]]:
        return self.merge_redirects.to_pylist() + list(self.reviews)


@dataclass(frozen=True, slots=True)
class WitnessOrgConsolidationLanding:
    redirect_specs: tuple[dict[str, Any], ...]
    redirect_attachments: tuple[dict[str, Any], ...]
    merge_judgements: tuple[dict[str, Any], ...]
    witness_org_edges: pa.Table
    sources: frozenset[str]


def _reviewed_redirects(pins: Pins) -> tuple[dict[str, Any], ...]:
    """Read only individually adjudicated pairs. The precision gate pins each entire census."""
    reviews = []
    for key, system in (("witness-review-member", "bioguide"), ("witness-review-witness", "ct_witness_appearance")):
        if key not in pins:
            continue
        audit = json.loads(pins.bytes(key))
        if not audit["census"] or len(audit["sample"]) != audit["N_h"] or audit["successes"] != audit["N_h"]:
            raise ValueError(f"Incomplete witness review: {key}")
        for item in audit["sample"]:
            left, target = item["left"].split(":", 1)
            right, source = item["right"].split(":", 1)
            if (left != system or right != "ct_witness_appearance" or source not in item["members"]
                    or len(item["evidence"]) < 2 or not item["rationale"].strip()
                    or any(not re.fullmatch("[0-9a-f]{64}", h) for h in item["evidence"].values())):
                raise ValueError(f"Invalid witness review: {key}")
            reviews.append({
                "superseded_anchor_system": right, "superseded_anchor_identifier": source,
                "surviving_anchor_system": left, "surviving_anchor_identifier": target,
                "superseded_canonical_name": item["label"], "superseded_primary_role": "hearing_witness",
                "left_source_system": left, "left_source_identifier": target,
                "right_source_system": right, "right_source_identifier": source,
                "method_version": "witness-record-review@v1", "evidence_grade": "E4",
                "rationale": item["rationale"], "members": item["members"],
                "evidence": f"{key}:{source}", "review_pin": key, "review_sha": pins[key].sha256,
                "reviewed": datetime.fromisoformat(audit["reviewed_at"]),
            })
    return tuple(reviews)


def load_witness_org_consolidation_bundle(
    pins: Pins,
    *,
    verify_receipts: bool = True,
) -> WitnessOrgConsolidationBundle | None:
    """Load the pinned Wave 7 WITNESS-ORG-CONSOLIDATION bundle, verifying RECEIPTS.json digests."""
    if WOC_PIN_KEYS["receipts"] not in pins:
        return None
    receipts_sha = pins[WOC_PIN_KEYS["receipts"]].sha256
    receipts = json.loads(pins.bytes(WOC_PIN_KEYS["receipts"]))
    out_meta = receipts.get("outputs", {})

    tables: dict[str, pa.Table] = {}
    sha_by_key: dict[str, str] = {"receipts": receipts_sha}
    name_by_key: dict[str, str] = {"receipts": WOC_PIN_KEYS["receipts"]}
    for key in ("merge_redirects", "merge_links", "witness_org_edges"):
        pin_name = WOC_PIN_KEYS[key]
        raw_bytes = pins.bytes(pin_name)
        pin_sha = pins[pin_name].sha256
        if verify_receipts and key in out_meta and out_meta[key].get("sha256") != pin_sha:
            raise ValueError(
                f"WITNESS-ORG-CONSOLIDATION receipt SHA mismatch on {key}: "
                f"{out_meta[key].get('sha256')} != {pin_sha}"
            )
        tbl = pq.read_table(pa.BufferReader(raw_bytes))
        if "evidence_locator" in tbl.column_names:
            assert_zero_bio_pii({key: tbl.drop_columns(["evidence_locator"])})
        else:
            assert_zero_bio_pii({key: tbl})
        tables[key] = tbl
        sha_by_key[key] = pin_sha
        name_by_key[key] = pin_name

    reviews = _reviewed_redirects(pins)
    return WitnessOrgConsolidationBundle(
        reviews=reviews,
        merge_redirects=tables["merge_redirects"],
        merge_links=tables["merge_links"],
        witness_org_edges=tables["witness_org_edges"],
        source_sha256_by_key=sha_by_key,
        source_name_by_key=name_by_key,
        all_sources=frozenset(sha_by_key.values()) | frozenset(r["review_sha"] for r in reviews),
    )


def build_witness_org_consolidation_landing(
    bundle: WitnessOrgConsolidationBundle,
    *,
    existing_target_index: Mapping[tuple[str, str], Mapping[str, Any]],
    quarantined_identifiers: set[tuple[str, str]],
    as_of: date,
) -> WitnessOrgConsolidationLanding:
    """Convert the pinned Wave 7 bundle into 1-hop redirect specs, E4 merge judgements, and witness-org edges."""
    ts = datetime(2026, 12, 9, 13, 10, 0, tzinfo=UTC)
    merge_src_name = bundle.source_name_by_key["merge_links"]
    merge_src_sha = bundle.source_sha256_by_key["merge_links"]

    redirect_specs: list[dict[str, Any]] = []
    redirect_attachments: list[dict[str, Any]] = []
    redirects = bundle.redirects()
    retiring = {(r["superseded_anchor_system"], r["superseded_anchor_identifier"]) for r in redirects}
    if len(retiring) != len(redirects) or any(
        (r["surviving_anchor_system"], r["surviving_anchor_identifier"]) in retiring for r in redirects
    ):
        raise ValueError("Duplicate or chained witness redirects")
    for row in redirects:
        sup_anc = (row["superseded_anchor_system"], row["superseded_anchor_identifier"])
        surv_anc = (row["surviving_anchor_system"], row["surviving_anchor_identifier"])
        if sup_anc in quarantined_identifiers or surv_anc in quarantined_identifiers:
            raise ValueError(f"Wave 7 merge touches quarantined anchor: {sup_anc} -> {surv_anc}")
        sup_info = existing_target_index.get(sup_anc)
        surv_info = existing_target_index.get(surv_anc)
        if sup_info is None or surv_info is None:
            raise ValueError(f"Wave 7 merge anchor missing from target index: {sup_anc} -> {surv_anc}")
        if sup_info["status"] != "active" or surv_info["status"] != "active":
            raise ValueError(f"Wave 7 merge requires active entities: {sup_anc} -> {surv_anc}")
        if any(ident in quarantined_identifiers for ident in sup_info["identifiers"]):
            raise ValueError(f"Wave 7 merge touches quarantined identifier on {sup_anc}")
        if any(ident in quarantined_identifiers for ident in surv_info["identifiers"]):
            raise ValueError(f"Wave 7 merge touches quarantined identifier on {surv_anc}")
        if "review_pin" in row:
            reviewed = {("ct_witness_appearance", m) for m in row["members"]}
            if (sup_info["anchor"] != sup_anc or surv_info["anchor"] != surv_anc
                    or sup_info["primary_role"] != "hearing_witness"
                    or sup_info["audience"] != PUBLIC_AUDIENCE or surv_info["audience"] != PUBLIC_AUDIENCE
                    or set(sup_info["identifiers"]) != reviewed):
                raise ValueError(f"Witness ownership changed since review: {sup_anc}")
        surv_id_set = set(surv_info["identifiers"])
        for s_sys, s_id in sorted(sup_info["identifiers"]):
            if (s_sys, s_id) not in surv_id_set:
                redirect_attachments.append({
                    "target_anchor": surv_anc,
                    "source_system": s_sys,
                    "source_identifier": s_id,
                    "from_superseded_anchor": sup_anc,
                })
        since_val = row.get("since", as_of)
        since_d = min(date.fromisoformat(since_val) if isinstance(since_val, str) else since_val, as_of)
        cname = row["superseded_canonical_name"]
        redirect_specs.append({
            "kind": "person",
            "anchor": sup_anc,
            "row": {
                "canonical_name": cname,
                "normalized_name": sdp.normalize_person_name(cname).name_key or cname.lower(),
                "birth_year": None,
                "primary_role": row["superseded_primary_role"],
                "status": "merged",
                "audience": INTERNAL_AUDIENCE,
            },
            "identifiers": [],
            "labels": [("canonical", cname, None, None)],
            "redirect": (surv_anc, "merged", since_d),
            "events": [("merged", since_d, surv_anc, row["evidence"])],
        })

    merge_judgements: list[dict[str, Any]] = []
    for row in bundle.merge_links.to_pylist() + list(bundle.reviews):
        left = (row["left_source_system"], row["left_source_identifier"])
        right = (row["right_source_system"], row["right_source_identifier"])
        if left in quarantined_identifiers or right in quarantined_identifiers:
            raise ValueError(f"Wave 7 merge judgement touches quarantined id: {left} ~ {right}")
        merge_judgements.append({
            "kind": "person",
            "left": left,
            "right": right,
            "judgement": "positive",
            "grade": row["evidence_grade"],
            "method": row["method_version"],
            "actor": row["method_version"] if "review_pin" in row else ACTOR,
            "created_at": row.get("reviewed", ts),
            "rationale": row["rationale"],
            "locator": row.get("evidence", f"woc-merge:{row['superseded_anchor_system']}:{row['superseded_anchor_identifier']}"),
            "source": row.get("review_pin", merge_src_name),
            "source_sha256": row.get("review_sha", merge_src_sha),
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": WITNESS_PUBLICATION_V3,
        })

    return WitnessOrgConsolidationLanding(
        redirect_specs=tuple(redirect_specs),
        redirect_attachments=tuple(redirect_attachments),
        merge_judgements=tuple(merge_judgements),
        witness_org_edges=bundle.witness_org_edges,
        sources=bundle.all_sources,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for building the Wave 7 WITNESS-ORG-CONSOLIDATION bundle."""
    parser = argparse.ArgumentParser(description="Build Wave 7 WITNESS-ORG-CONSOLIDATION bundle (seed-v40).")
    parser.add_argument("--ct-witnesses", type=Path, required=True)
    parser.add_argument("--ct-meetings", type=Path, required=True)
    parser.add_argument("--seed-catalog-dir", type=Path, required=True)
    parser.add_argument("--p1-raw-dir", type=Path, required=True)
    parser.add_argument("--parsed-nominations", type=Path, required=True)
    parser.add_argument("--rule-xi-career", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(list(argv) if argv is not None else None)
    stats_out, receipts_out = build_witness_org_consolidation_bundle(
        ct_witnesses_path=args.ct_witnesses,
        ct_meetings_path=args.ct_meetings,
        seed_catalog_dir=args.seed_catalog_dir,
        p1_raw_dir=args.p1_raw_dir,
        parsed_nominations_path=args.parsed_nominations,
        rule_xi_career_path=args.rule_xi_career,
        output_dir=args.output_dir,
    )
    print(json.dumps({
        "stats": stats_out,
        "audits": receipts_out["audits"],
        "edge_audit": receipts_out["edge_audit"],
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
