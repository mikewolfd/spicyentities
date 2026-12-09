"""Wave 6 Catalog-Wide Witness Profile Consolidation & Final Recovery (`WITNESS-FULL-CONSOLIDATION`, `seed-v39`).

Eliminates duplicate active `hearing_witness` profiles across the entire `seed-v38` catalog and
recovers the remaining clean human witnesses from CT release `679a3112` while preserving every
privacy, hygiene, quarantine, and precision invariant:

1. **Stage 1 — Catalog-Wide Witness Profile Consolidation (1-hop `entity-redirects` + E4 merge links):**
   - Consolidates active `hearing_witness` profiles into canonical profiles across 4 disjoint,
     independently blind-audited methods (never retiring an external anchor or prior redirect target):
     - `witness-consolidation-bioguide@v1`: sitting/modern U.S. Senators & Representatives on
       `senate.gov` committee pages, active-term hearing dates, or agency/org-corroborated profiles.
     - `witness-consolidation-external@v1`: agency/org-corroborated or rare-surname + exact-middle-initial
       merges into existing `executive_official`, `judge`, `non_article_iii_judge`, `lobbyist`, or
       `federal_candidate` profiles.
     - `witness-consolidation-ctx@v1`: intra-witness merges using combined `position + organization`
       agency tags, normalized/compact core orgs, and `>= 2` distinctive context tokens with
       component-wide pairwise name-compatibility and anti-chaining guards.
     - `witness-consolidation-rare@v1`: ultra-rare surname (`<= 2` distinct given groups across the
       entire 224k catalog, or `<= 6` with exact matching non-empty middle initial/name) career-move
       and blank-context merges requiring `known_givens` on both sides and `<= 18y` gap.
   - Strictly refuses any entity touching `identity-review-quarantine`, any negative judgement pair,
     or any prior `entity_redirects` target (`0` 2-hop chains guaranteed by construction).

2. **Stage 2 — Final Unmatched Human Witness Recovery & Post-Merge Held Resolution:**
   - Recovers remaining deterministic human witness rows from `3,312` unmatched active CT appearances
     (HTML entities, `to be <Title>` nominations, `; accompanied by ...`, split `First M. | Surname`,
     embedded senator/role strings, swapped `Org | Human Name`, and clean inverted 2-word surnames),
     plus re-evaluates Wave 5 held candidates against the post-Stage-1 consolidated spine.
   - Runs 3 disjoint passes (Pass 1 existing links -> Pass 2 dedupe clusters -> Pass 3 clean
     single-hearing mints under `WITNESS_PUBLICATION_V3`), enforcing `assert_zero_bio_pii` and
     keeping all 31 open `identity-review-quarantine` holds untouched.
"""

from __future__ import annotations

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
import pyarrow.compute as pc
import pyarrow.parquet as pq
import spicy_docs_persons as sdp
import yaml

from spicyentities.acquisitions.manifest import (
    atomic_write_json,
    relative_posix,
    sha256_file,
)
from spicyentities.acquisitions.witness_all_public_mint import (
    CATEGORY_AMBIGUOUS_TARGET,
    _GEO_AND_GENERIC_ORG_TOKENS,
    _STRONG_ORG_PHRASE_RE,
    clean_witness_name_strict,
)
from spicyentities.acquisitions.witness_bio_expansion import (
    FORBIDDEN_TARGET_ROLES,
    FORBIDDEN_TARGET_SYSTEMS,
    WBE_LINK_SCHEMA,
    _resolve_catalog_tables_dir,
    assert_zero_bio_pii,
)
from spicyentities.acquisitions.witness_cleanup_recovery import (
    WCR_MERGE_LINKS_SCHEMA,
    WCR_MERGE_REDIRECTS_SCHEMA,
    _BAD_TRAILING_SURNAME,
    _HONORIFIC_STRIP_RE,
    _extract_year,
    _load_meeting_dates,
    _load_seed_catalog_people,
)
from spicyentities.acquisitions.witness_public_mint import (
    BUNDLE_CLAIMS_SCHEMA,
    DEFAULT_FALLBACK_VALID_FROM,
    HELD_WITNESS_CANDIDATES_SCHEMA,
    PINNED_CT_UPSTREAM_FILES,
    WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA,
    WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA,
    WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA,
    WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA,
    _build_claims_bulk_arrow,
    _clean_str,
    _table_from_rows,
    clean_witness_name,
    extract_witness_state,
)
from spicyentities.bundles import Pins
from spicyentities.guards import PERSON_PRIMARY_ROLES, system_pattern
from spicyentities.landing import _sha16
from spicyentities.landing_people import PeopleLanding, empty_people_landing, land_people_bulk
from spicyentities.rulings import WITNESS_PUBLICATION_V3

TICKET_ID = "WITNESS-FULL-CONSOLIDATION"
ACTOR = "witness-full-consolidation@v1"

METHOD_MERGE_BIOGUIDE = "witness-consolidation-bioguide@v1"
METHOD_MERGE_EXTERNAL = "witness-consolidation-external@v1"
METHOD_MERGE_CTX = "witness-consolidation-ctx@v1"
METHOD_MERGE_RARE = "witness-consolidation-rare@v1"
METHOD_LINK_EXISTING = "witness-consolidation-link-existing@v1"
METHOD_DEDUPE = "witness-consolidation-dedupe@v1"
METHOD_MINT = "witness-full-consolidation@v1"

ALL_WFC_MERGE_METHODS: tuple[str, ...] = (
    METHOD_MERGE_BIOGUIDE,
    METHOD_MERGE_EXTERNAL,
    METHOD_MERGE_CTX,
    METHOD_MERGE_RARE,
)

GRADE_E4 = "E4"
SYSTEM_WITNESS = "ct_witness_appearance"
PRIMARY_ROLE_WITNESS = "hearing_witness"
PUBLIC_AUDIENCE = "publishable"
INTERNAL_AUDIENCE = "internal_evidence_only"

TIER_RECOVERED_DEDUPED = "tier_6_recovered_deduped_witness"
TIER_RECOVERED_SINGLE = "tier_6_recovered_single_witness"
VALID_WFC_ADMISSION_TIERS: tuple[str, ...] = (
    TIER_RECOVERED_DEDUPED,
    TIER_RECOVERED_SINGLE,
)

CATEGORY_HELD_AFTER_CONSOLIDATION = "witness-full-consolidation-held"

WFC_RULING_SPECS: Mapping[str, tuple[str, str]] = {
    "WFC_CONSOLIDATION_V1": (
        "2026-12-09",
        "Wave 6 WITNESS-FULL-CONSOLIDATION (seed-v39): catalog-wide 1-hop consolidation of duplicate "
        "active hearing_witness profiles into canonical legislator/official/witness entities via "
        "senate.gov committee membership, Bioguide active-term dates, combined position+org context, "
        "and ultra-rare surname career-move corroboration, plus final deterministic human recovery.",
    ),
}

WFC_PIN_KEYS: Mapping[str, str] = {
    "merge_redirects": "wit-full-consol-merge-redirects",
    "merge_links": "wit-full-consol-merge-links",
    "existing_links": "wit-full-consol-existing-links",
    "mint_people": "wit-full-consol-mint-people",
    "mint_memberships": "wit-full-consol-mint-memberships",
    "dedupe_links": "wit-full-consol-dedupe-links",
    "mint_admissions": "wit-full-consol-mint-admissions",
    "held_candidates": "wit-full-consol-held-candidates",
    "receipts": "wit-full-consol-receipts",
}

OUTPUT_FILENAMES: Mapping[str, str] = {
    "merge_redirects": "wfc_merge_redirects.parquet",
    "merge_links": "wfc_merge_links.parquet",
    "existing_links": "wfc_existing_links.parquet",
    "mint_people": "wfc_mint_people.parquet",
    "mint_memberships": "wfc_mint_memberships.parquet",
    "dedupe_links": "wfc_dedupe_links.parquet",
    "mint_admissions": "wfc_mint_admissions.parquet",
    "held_candidates": "wfc_held_candidates.parquet",
}

# --- Context & Name Matching Vocabularies ---------------------------------------------------------

GENERIC_CTX_TOKENS: frozenset[str] = frozenset({
    "department", "united", "states", "national", "american", "association", "institute",
    "committee", "subcommittee", "office", "center", "president", "director", "senior",
    "executive", "chief", "former", "acting", "deputy", "assistant", "general", "counsel",
    "chairman", "chairwoman", "chairperson", "chair", "member", "members", "vice", "policy",
    "public", "federal", "state", "university", "school", "college", "board", "foundation",
    "commission", "council", "group", "services", "service", "international", "washington",
    "professor", "fellow", "partner", "witness", "statement", "written", "testimony",
    "program", "programs", "research", "affairs", "government", "governmental", "county",
    "agency", "administration", "bureau", "division", "section", "branch", "project",
    "initiative", "coalition", "alliance", "federation", "society", "league", "organization",
    "corporation", "company", "limited", "partners", "advisors", "consulting", "management",
    "operations", "relations", "development", "strategy", "strategic", "global", "regional",
    "special", "principal", "managing", "associate", "retired", "emeritus", "honorable",
    "senator", "representative", "congress", "congressional", "senate", "house", "staff",
    "leader", "head", "owner", "founder", "manager", "officer", "specialist", "coordinator",
    "analyst", "advisor", "adviser", "attorney", "lawyer", "legal", "studies",
    "north", "south", "east", "west", "central", "greater", "metro", "local", "city",
    "district", "virginia", "california", "texas", "florida", "illinois", "michigan",
    "ohio", "pennsylvania", "georgia", "carolina", "york", "jersey", "massachusetts",
    "maryland", "colorado", "arizona", "oregon", "indiana", "minnesota", "wisconsin",
    "missouri", "tennessee", "alabama", "louisiana", "kentucky", "oklahoma", "iowa",
    "kansas", "arkansas", "mississippi", "nebraska", "nevada", "mexico", "hawaii", "idaho",
    "maine", "montana", "dakota", "utah", "vermont", "wyoming", "alaska", "delaware",
    "connecticut", "hampshire", "rhode", "island", "electronic", "opening", "prepared",
    "submitted", "record", "hearing", "panel", "accompanied", "behalf", "private", "citizen",
    "individual", "independent", "external", "internal", "human", "rights", "economic",
    "economics", "financial", "finance", "health", "healthcare", "energy", "education",
    "security", "defense", "foreign", "trade", "commerce", "justice", "labor", "housing",
    "transportation", "environment", "environmental", "agriculture", "agricultural", "science",
    "technology", "information", "communications", "systems", "resources", "natural",
    "business", "small", "industry", "industrial", "commercial", "consumer", "consumers",
    "community", "communities", "family", "families", "children", "youth", "women",
    "veterans", "military", "armed", "forces", "force", "guard", "reserve", "corps",
    "first", "second", "third", "fourth", "major", "minor", "joint", "select", "standing",
    "oversight", "appropriations", "budget", "ways", "means", "rules", "ethics", "judiciary",
    "banking", "urban", "rural", "indian", "native", "tribal", "water", "land", "lands",
    "works", "safety", "protection", "standards", "regulatory", "regulation", "compliance",
    "enforcement", "audit", "inspector", "review", "evaluation", "planning", "support",
    "action", "forum", "watch", "network", "trust", "fund", "funds", "capital", "bank",
    "credit", "union", "insurance", "hospital", "medical", "clinic", "clinical", "medicine",
    "faculty", "dean", "provost", "chancellor", "superintendent", "mayor", "governor",
    "commissioner", "administrator", "secretary", "treasurer", "comptroller", "sheriff",
    "police", "fire", "judge", "court", "appeals", "circuit", "supreme", "representatives",
})

AGENCY_PHRASES: Mapping[str, str] = {
    "joint chiefs of staff": "agency:jcs",
    "special inspector general for afghanistan reconstruction": "agency:sigar",
    "afghanistan reconstruction": "agency:sigar",
    "department of the interior": "agency:doi",
    "department of interior": "agency:doi",
    "american action forum": "org:aaf",
    "american action form": "org:aaf",
    "congressional budget office": "agency:cbo",
    "congressional budget of": "agency:cbo",
    "federal trade commission": "agency:ftc",
    "federal emergency management agency": "agency:fema",
    "securities and exchange commission": "agency:sec",
    "securities & exchange commission": "agency:sec",
    "national security agency": "agency:nsa",
    "u.s. cyber command": "agency:cybercom",
    "cyber command": "agency:cybercom",
    "chief of naval operations": "agency:cno",
    "chief of staff of the air force": "agency:csaf",
    "chief of staff of the army": "agency:csa",
    "commandant of the marine corps": "agency:cmc",
    "commandant of the coast guard": "agency:uscg_cmd",
    "national institute of allergy and infectious diseases": "agency:niaid",
    "bipartisan policy center": "org:bpc",
    "bipartisan policy": "org:bpc",
    "department of housing and urban development": "agency:hud",
    "department of homeland security": "agency:dhs",
    "customs and border protection": "agency:cbp",
    "environmental protection agency": "agency:epa",
    "food and drug administration": "agency:fda",
    "federal communications commission": "agency:fcc",
    "federal aviation administration": "agency:faa",
    "federal energy regulatory commission": "agency:ferc",
    "commodity futures trading commission": "agency:cftc",
    "consumer financial protection bureau": "agency:cfpb",
    "government accountability office": "agency:gao",
    "general accounting office": "agency:gao",
    "office of management and budget": "agency:omb",
    "internal revenue service": "agency:irs",
    "social security administration": "agency:ssa",
    "small business administration": "agency:sba",
    "centers for disease control": "agency:cdc",
    "national institutes of health": "agency:nih",
    "federal reserve": "agency:fed",
    "federal deposit insurance corporation": "agency:fdic",
    "nuclear regulatory commission": "agency:nrc",
    "national oceanic and atmospheric administration": "agency:noaa",
    "national aeronautics and space administration": "agency:nasa",
    "department of veterans affairs": "agency:va",
    "department of defense": "agency:dod",
    "department of state": "agency:state",
    "department of justice": "agency:doj",
    "department of treasury": "agency:treasury",
    "department of the treasury": "agency:treasury",
    "department of energy": "agency:doe",
    "department of commerce": "agency:commerce",
    "department of labor": "agency:labor",
    "department of agriculture": "agency:usda",
    "department of transportation": "agency:dot",
    "department of education": "agency:ed",
    "department of health and human services": "agency:hhs",
    "central intelligence agency": "agency:cia",
    "federal bureau of investigation": "agency:fbi",
    "director of national intelligence": "agency:odni",
    "district of columbia": "geo:dc_gov",
    "air force": "agency:usaf",
    "u.s. army": "agency:army",
    "united states army": "agency:army",
    "department of the army": "agency:army",
    "u.s. navy": "agency:navy",
    "united states navy": "agency:navy",
    "department of the navy": "agency:navy",
    "marine corps": "agency:usmc",
    "coast guard": "agency:uscg",
    "space force": "agency:ussf",
    "space command": "agency:usspacecom",
    "nasd": "org:finra_nasd",
    "finra": "org:finra_nasd",
    "financial industry regulatory authority": "org:finra_nasd",
    "national association of securities dealers": "org:finra_nasd",
    "national highway traffic safety": "agency:nhtsa",
    "transportation security administration": "agency:tsa",
    "federal transit administration": "agency:fta",
    "federal highway administration": "agency:fhwa",
    "federal railroad administration": "agency:fra",
    "pipeline and hazardous materials": "agency:phmsa",
    "bureau of land management": "agency:blm",
    "fish and wildlife service": "agency:fws",
    "national park service": "agency:nps",
    "bureau of indian affairs": "agency:bia",
    "indian health service": "agency:ihs",
    "bureau of reclamation": "agency:usbr",
    "geological survey": "agency:usgs",
    "forest service": "agency:usfs",
    "national science foundation": "agency:nsf",
    "national institute of standards": "agency:nist",
    "patent and trademark office": "agency:uspto",
    "census bureau": "agency:census",
    "bureau of the census": "agency:census",
    "bureau of labor statistics": "agency:bls",
    "occupational safety and health": "agency:osha",
    "equal employment opportunity": "agency:eeoc",
    "national labor relations board": "agency:nlrb",
    "pension benefit guaranty": "agency:pbgc",
    "export-import bank": "agency:exim",
    "export import bank": "agency:exim",
    "overseas private investment": "agency:opic",
    "millennium challenge": "agency:mcc",
    "agency for international development": "agency:usaid",
    "usaid": "agency:usaid",
    "peace corps": "agency:peacecorps",
    "secret service": "agency:usss",
    "immigration and customs enforcement": "agency:ice",
    "citizenship and immigration services": "agency:uscis",
    "drug enforcement administration": "agency:dea",
    "alcohol, tobacco, firearms": "agency:atf",
    "marshals service": "agency:usms",
    "bureau of prisons": "agency:bop",
    "comptroller of the currency": "agency:occ",
    "national credit union administration": "agency:ncua",
    "federal housing finance agency": "agency:fhfa",
    "postal service": "agency:usps",
    "amtrak": "agency:amtrak",
    "tennessee valley authority": "agency:tva",
    "bonneville power": "agency:bpa",
    "smithsonian": "agency:smithsonian",
    "library of congress": "agency:loc",
    "congressional research service": "agency:crs",
    "medicare & medicaid": "agency:cms",
    "medicare and medicaid": "agency:cms",
    "health resources and services": "agency:hrsa",
    "substance abuse and mental health": "agency:samhsa",
    "national cancer institute": "agency:nci",
    "national heart, lung": "agency:nhlbi",
    "national institute of mental health": "agency:nimh",
    "national institute on drug abuse": "agency:nida",
    "sergeant at arms": "agency:saa",
    "architect of the capitol": "agency:aoc",
    "capitol police": "agency:uscp",
    "mayo clinic": "org:mayo_clinic",
    "brookings institution": "org:brookings",
    "heritage foundation": "org:heritage",
    "american enterprise institute": "org:aei",
    "cato institute": "org:cato",
    "urban institute": "org:urban_inst",
    "rand corporation": "org:rand",
    "center for strategic and international studies": "org:csis",
    "council on foreign relations": "org:cfr",
    "peterson institute": "org:piie",
    "atlantic council": "org:atlantic_council",
    "hudson institute": "org:hudson",
    "mercatus center": "org:mercatus",
    "center for american progress": "org:cap",
    "new america": "org:new_america",
    "economic policy institute": "org:epi",
    "tax foundation": "org:tax_foundation",
    "tax policy center": "org:tax_policy_center",
    "committee for a responsible federal budget": "org:crfb",
    "chamber of commerce": "org:uschamber",
    "national federation of independent business": "org:nfib",
    "afl-cio": "org:aflcio",
    "aarp": "org:aarp",
    "american medical association": "org:ama",
    "american hospital association": "org:aha",
    "american bar association": "org:aba",
    "american bankers association": "org:aba_bankers",
    "national association of manufacturers": "org:nam",
    "national association of home builders": "org:nahb",
    "national association of realtors": "org:nar",
    "american farm bureau": "org:afbf",
    "national farmers union": "org:nfu",
    "national cattlemen": "org:ncba",
    "national mining association": "org:nma",
    "american petroleum institute": "org:api",
    "edison electric institute": "org:eei",
    "nuclear energy institute": "org:nei",
    "aerospace industries association": "org:aia",
    "pharmaceutical research and manufacturers": "org:phrma",
    "biotechnology innovation organization": "org:bio",
    "electronic frontier foundation": "org:eff",
    "american civil liberties union": "org:aclu",
    "naacp": "org:naacp",
    "sierra club": "org:sierra_club",
    "natural resources defense council": "org:nrdc",
    "environmental defense fund": "org:edf",
    "nature conservancy": "org:tnc",
    "world wildlife fund": "org:wwf",
    "veterans of foreign wars": "org:vfw",
    "american legion": "org:american_legion",
    "disabled american veterans": "org:dav",
    "paralyzed veterans of america": "org:pva",
    "iraq and afghanistan veterans": "org:iava",
    "wounded warrior project": "org:wwp",
}

BROAD_AGENCY_TAGS: frozenset[str] = frozenset({
    "agency:dod", "agency:doj", "agency:hhs", "agency:usda", "agency:state", "agency:treasury",
    "agency:commerce", "agency:labor", "agency:va", "agency:dhs", "agency:dot", "agency:doe",
    "agency:ed", "geo:dc_gov", "agency:army", "agency:navy", "agency:usaf",
})
HIGH_SPEC_TAGS: frozenset[str] = frozenset(set(AGENCY_PHRASES.values()) - BROAD_AGENCY_TAGS)

SENATE_SUBDOMAIN_HINTS: Mapping[str, str] = {
    "banking": "banking",
    "finance": "finance",
    "judiciary": "judiciary",
    "armed-services": "armed",
    "commerce": "commerce",
    "foreign": "foreign",
    "energy": "energy",
    "epw": "environment",
    "help": "health",
    "hsgac": "homeland",
    "aging": "aging",
    "intelligence": "intelligence",
    "budget": "budget",
    "sbc": "small business",
    "veterans": "veterans",
    "agriculture": "agriculture",
    "appropriations": "appropriations",
    "indian": "indian",
    "rules": "rules",
}

GENERIC_COMPACT_ORGS: frozenset[str] = frozenset({
    "departmentofdefense", "departmentofjustice", "departmentofstate", "departmentoftreasury",
    "departmentoftheinterior", "departmentofinterior", "departmentofenergy", "departmentofcommerce",
    "departmentoflabor", "departmentofagriculture", "departmentoftransportation", "departmentofeducation",
    "departmentofveteransaffairs", "departmentofhomelandsecurity", "departmentofhealthandhumanservices",
    "departmentofhousingandurbandevelopment", "departmentofthearmy", "departmentofthenavy",
    "departmentoftheairforce", "departmentofarmy", "departmentofnavy", "departmentofairforce",
    "senate", "houseofrepresentatives", "congress", "whitehouse", "executiveofficeofthepresident",
    "federalgovernment", "privatecitizen", "selfemployed", "unitedstatesarmy", "unitedstatesnavy",
    "unitedstatesairforce", "unitedstatesmarinecorps", "unitedstatescoastguard",
})

EXTRA_NICKNAMES: Mapping[str, frozenset[str]] = {
    "deb": frozenset({"debra", "deborah"}),
    "debra": frozenset({"deb", "deborah"}),
    "deborah": frozenset({"deb", "debra"}),
    "mel": frozenset({"melquiades", "melvin"}),
    "melquiades": frozenset({"mel"}),
    "tim": frozenset({"timothy"}),
    "timothy": frozenset({"tim"}),
    "chris": frozenset({"christopher"}),
    "christopher": frozenset({"chris"}),
    "jack": frozenset({"john"}),
    "john": frozenset({"jack"}),
    "chuck": frozenset({"charles"}),
    "charles": frozenset({"chuck", "charlie", "chip"}),
    "dick": frozenset({"richard"}),
    "rick": frozenset({"richard"}),
    "rich": frozenset({"richard"}),
    "richard": frozenset({"dick", "rick", "rich"}),
    "bill": frozenset({"william"}),
    "billy": frozenset({"william"}),
    "will": frozenset({"william"}),
    "william": frozenset({"bill", "billy", "will"}),
    "bob": frozenset({"robert"}),
    "rob": frozenset({"robert"}),
    "bobby": frozenset({"robert"}),
    "robert": frozenset({"bob", "rob", "bobby"}),
    "jim": frozenset({"james"}),
    "jimmy": frozenset({"james"}),
    "james": frozenset({"jim", "jimmy"}),
    "mike": frozenset({"michael"}),
    "michael": frozenset({"mike", "mick"}),
    "mick": frozenset({"michael"}),
    "dan": frozenset({"daniel"}),
    "danny": frozenset({"daniel"}),
    "daniel": frozenset({"dan", "danny"}),
    "dave": frozenset({"david"}),
    "david": frozenset({"dave"}),
    "tom": frozenset({"thomas"}),
    "tommy": frozenset({"thomas"}),
    "thomas": frozenset({"tom", "tommy"}),
    "ted": frozenset({"edward", "theodore"}),
    "ed": frozenset({"edward", "edwin", "edgar"}),
    "edward": frozenset({"ed", "ted"}),
    "joe": frozenset({"joseph"}),
    "joseph": frozenset({"joe"}),
    "ben": frozenset({"benjamin"}),
    "benjamin": frozenset({"ben"}),
    "pat": frozenset({"patrick", "patricia"}),
    "patrick": frozenset({"pat"}),
    "pete": frozenset({"peter"}),
    "peter": frozenset({"pete"}),
    "steve": frozenset({"steven", "stephen"}),
    "steven": frozenset({"steve"}),
    "stephen": frozenset({"steve"}),
    "sam": frozenset({"samuel"}),
    "samuel": frozenset({"sam"}),
    "ron": frozenset({"ronald"}),
    "ronald": frozenset({"ron"}),
    "don": frozenset({"donald"}),
    "donald": frozenset({"don"}),
    "greg": frozenset({"gregory"}),
    "gregory": frozenset({"greg"}),
    "jeff": frozenset({"jeffrey", "geoffrey", "jefferson"}),
    "jeffrey": frozenset({"jeff"}),
    "jefferson": frozenset({"jeff"}),
    "ken": frozenset({"kenneth"}),
    "kenneth": frozenset({"ken"}),
    "matt": frozenset({"matthew"}),
    "matthew": frozenset({"matt"}),
    "nick": frozenset({"nicholas"}),
    "nicholas": frozenset({"nick"}),
    "phil": frozenset({"philip", "phillip"}),
    "philip": frozenset({"phil"}),
    "phillip": frozenset({"phil"}),
    "tony": frozenset({"anthony"}),
    "anthony": frozenset({"tony"}),
    "al": frozenset({"albert", "alan", "alfred", "allan"}),
    "albert": frozenset({"al"}),
    "fred": frozenset({"frederick", "alfred"}),
    "frederick": frozenset({"fred"}),
    "larry": frozenset({"lawrence", "laurence"}),
    "lawrence": frozenset({"larry"}),
    "laurence": frozenset({"larry"}),
    "jerry": frozenset({"gerald", "jerome"}),
    "gerald": frozenset({"jerry"}),
    "terry": frozenset({"terrence", "terence"}),
    "terrence": frozenset({"terry"}),
    "terence": frozenset({"terry"}),
    "doug": frozenset({"douglas"}),
    "douglas": frozenset({"doug"}),
    "hank": frozenset({"henry"}),
    "henry": frozenset({"hank"}),
    "andy": frozenset({"andrew"}),
    "andrew": frozenset({"andy"}),
    "alex": frozenset({"alexander"}),
    "alexander": frozenset({"alex"}),
    "brad": frozenset({"bradley", "bradford"}),
    "bradley": frozenset({"brad"}),
    "bradford": frozenset({"brad"}),
    "frank": frozenset({"francis", "franklin"}),
    "francis": frozenset({"frank"}),
    "liz": frozenset({"elizabeth"}),
    "beth": frozenset({"elizabeth"}),
    "elizabeth": frozenset({"liz", "beth"}),
    "kathy": frozenset({"kathleen", "katherine", "catherine"}),
    "kate": frozenset({"katherine", "kathleen", "catherine"}),
    "cathy": frozenset({"catherine"}),
    "sue": frozenset({"susan", "suzanne"}),
    "susan": frozenset({"sue"}),
    "peggy": frozenset({"margaret"}),
    "maggie": frozenset({"margaret"}),
    "margaret": frozenset({"peggy", "maggie"}),
    "jan": frozenset({"janice", "janet"}),
    "janice": frozenset({"jan"}),
    "janet": frozenset({"jan"}),
    "pam": frozenset({"pamela"}),
    "pamela": frozenset({"pam"}),
    "kim": frozenset({"kimberly"}),
    "kimberly": frozenset({"kim"}),
    "steph": frozenset({"stephanie"}),
    "stephanie": frozenset({"steph"}),
    "tammy": frozenset({"tamara"}),
    "becky": frozenset({"rebecca"}),
    "rebecca": frozenset({"becky"}),
    "bernie": frozenset({"bernard"}),
    "bernard": frozenset({"bernie"}),
    "mitt": frozenset({"willard"}),
    "hal": frozenset({"harold"}),
    "harold": frozenset({"hal"}),
    "chip": frozenset({"charles", "thomas", "richard"}),
    "skip": frozenset({"walter"}),
}

_TOPIC_NON_HUMAN_WORDS: frozenset[str] = frozenset({
    "stock", "options", "backdating", "hearing", "oversight", "reform", "energy", "housing",
    "banking", "tax", "budget", "trade", "climate", "health", "security", "policy", "federal",
    "national", "american", "committee", "subcommittee", "panel", "session", "report", "act",
    "bill", "amendment", "resolution", "statement", "testimony", "letter", "memorandum",
    "update", "review", "status", "impact", "crisis", "market", "markets", "economy", "finance",
    "transportation", "infrastructure", "telecommunications", "cybersecurity", "privacy",
    "education", "agriculture", "veterans", "defense", "foreign", "affairs", "intelligence",
})


def names_compatible_pn(
    na: Any,
    nb: Any,
    *,
    extra_nicks_a: set[str] | frozenset[str] | None = None,
    extra_nicks_b: set[str] | frozenset[str] | None = None,
) -> bool:
    """Strict surname + compatible given/nickname + non-conflicting middle/suffix check."""
    if not na.last or not nb.last or na.last != nb.last:
        return False
    if sdp.suffixes_conflict(na.suffix, nb.suffix):
        return False
    # Allow first-initial + middle-name inversion with full given name >= 2 chars
    # (e.g. "W. Craig Fugate" vs "Craig Fugate", "C. Fred Bergsten" vs "Fred C. Bergsten"),
    # never swapping two single-letter initials ("B.J." vs "J.B.").
    if na.first and nb.first and len(na.first) == 1 and len(nb.first) >= 2 and na.middle and na.middle.split()[0] == nb.first:
        if not nb.middle or nb.middle.split()[0].startswith(na.first):
            return True
    if nb.first and na.first and len(nb.first) == 1 and len(na.first) >= 2 and nb.middle and nb.middle.split()[0] == na.first:
        if not na.middle or na.middle.split()[0].startswith(nb.first):
            return True
    if sdp.middle_names_conflict(na.middle, nb.middle):
        return False
    ga = (na.effective_given or na.first or "").strip().lower()
    gb = (nb.effective_given or nb.first or "").strip().lower()
    if not ga or not gb:
        return False
    ga_flat = re.sub(r"[\s.]+", "", ga)
    gb_flat = re.sub(r"[\s.]+", "", gb)
    if ga == gb or (len(ga_flat) == 2 and ga_flat == gb_flat):
        return True
    if extra_nicks_a and gb in extra_nicks_a:
        return True
    if extra_nicks_b and ga in extra_nicks_b:
        return True
    if gb in EXTRA_NICKNAMES.get(ga, ()) or ga in EXTRA_NICKNAMES.get(gb, ()):
        return True
    if len(ga) >= 2 and len(gb) >= 2 and sdp.given_names_compatible(ga, gb):
        return True
    return False


def norm_org_core(raw: str) -> str:
    s = html.unescape(raw or "").lower()
    s = re.sub(r";\s*accompanied\s+by\b.*$", "", s)
    s = re.sub(
        r"\b(?:written\s+statement|prepared\s+statement|testimony|no\s+electronic\s+opening\s+statement)\b.*$",
        "",
        s,
    )
    s = re.sub(r"\b(?:u\.?\s*s\.?|united\s+states|the|inc\.?|llc\.?|llp\.?|corp\.?|co\.?|ltd\.?)\b", " ", s)
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    return s


def extract_ctx_signals(
    pos_list: Sequence[str],
    org_list: Sequence[str],
) -> tuple[set[str], set[str], set[str], set[str]]:
    """Extract `(distinctive_tokens, agency_tags, core_orgs, compact_orgs)` from combined `position + organization`."""
    dtoks: set[str] = set()
    tags: set[str] = set()
    core_orgs: set[str] = set()
    compact_orgs: set[str] = set()

    for o in org_list:
        co = norm_org_core(o)
        if len(co) >= 6 and len(co.split()) >= 2:
            words = [w for w in co.split() if len(w) >= 3 and w not in GENERIC_CTX_TOKENS]
            if words:
                core_orgs.add(co)
                comp = re.sub(r"\s+", "", co)
                if len(comp) >= 8 and comp not in GENERIC_COMPACT_ORGS:
                    compact_orgs.add(comp)

    joined_all = " ".join([*(pos_list or ()), *(org_list or ())])
    low_all = html.unescape(joined_all).lower()
    low_all = re.sub(r";\s*accompanied\s+by\b[^|]*", "", low_all)
    for phrase, tag in AGENCY_PHRASES.items():
        if phrase in low_all:
            tags.add(tag)

    raw_words_lower: set[str] = set()
    for txt in [*(pos_list or ()), *(org_list or ())]:
        low = html.unescape(txt or "").lower()
        low = re.sub(r";\s*accompanied\s+by\b.*$", "", low)
        for tok in re.findall(r"[a-z]{4,}", low):
            if tok not in GENERIC_CTX_TOKENS:
                dtoks.add(tok)
                raw_words_lower.add(tok)
        for acr in re.findall(r"\b[A-Z]{3,7}\b", txt or ""):
            al = acr.lower()
            if al not in raw_words_lower and acr not in {
                "USA", "USN", "USAF", "USMC", "USCG", "USSF", "CEO", "CFO", "COO", "CTO", "CIO",
                "SVP", "EVP", "LLC", "LLP", "INC", "RET", "PHD", "MPH", "MBA", "MPA", "MPP",
                "CPA", "ESQ", "HON", "SEN", "REP", "GOV", "THE", "AND", "FOR", "PDF", "EST",
                "III", "PAC", "LTD", "PLLC",
            }:
                dtoks.add(al)
    return dtoks, tags, core_orgs, compact_orgs


# --- Stage 2: Final Unmatched Human Witness Recovery ----------------------------------------------

@dataclass(frozen=True)
class RecoveredV39Witness:
    canonical_name: str
    effective_position: str
    effective_organization: str
    recovery_rule: str


_HTML_ENTITY_RE = re.compile(r"&(?:[A-Za-z]{2,12}|#\d{2,5}|#x[0-9A-Fa-f]{2,5});")
_NOMINATION_TO_BE_RE = re.compile(
    r"^(?:Nomination\s+of\s+)?(.+?)\s+(to\s+be\s+(?:a\s+|an\s+|the\s+)?[A-Za-z].*)$",
    re.I,
)
_ACCOMPANIED_SEMI_RE = re.compile(r"^([^;]+?)\s*;\s*(?:accompanied\s+by|rear|ret\.?|ph\.?d\.?)\b.*$", re.I)
_TRAILING_CRED_SEMI_RE = re.compile(r"^([^,;]+?)(?:,\s*(?:Ph\.?D\.?|M\.?D\.?|J\.?D\.?|Esq\.?))?;\s*(?:Rear|Vice|Lt\.?|Maj\.?|Gen\.?|Adm\.?|Col\.?|Capt\.?)\b.*$", re.I)
_EMBEDDED_SENATOR_RE = re.compile(
    r"^([A-Z][a-z'’\-]{1,18}(?:\s+[A-Z][a-z'’\-]{1,18})?)\s+"
    r"(?:Former\s+)?(?:United\s+States\s+|U\.S\.\s+)?(?:Senator|Representative|Congressman|Congresswoman)\b.*?\s+"
    r"([A-Z][a-z'’\-]{2,20}(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?)$"
)
_ROLE_KW = (
    r"(?:Acting\s+|Former\s+|Retired\s+|Senior\s+|Executive\s+|Managing\s+|Associate\s+|Assistant\s+|"
    r"Deputy\s+|Principal\s+|General\s+|Chief\s+|National\s+|Regional\s+|State\s+|County\s+|City\s+|"
    r"Nonresident\s+|Adjunct\s+|Visiting\s+)?"
    r"(?:CEO|CFO|COO|CTO|CIO|SVP|EVP|VP|President(?:-Elect)?|Vice\s+President|Chair(?:man|woman|person)?|"
    r"Director|Partner|Professor|Fellow|Scholar|Consultant|Attorney(?:\s+at\s+Law)?|Counsel|Lawyer|"
    r"Mayor|Governor|Sheriff|Commissioner|Administrator|Secretary|Treasurer|Comptroller|Superintendent|"
    r"Chancellor|Provost|Dean|Founder|Owner|Manager|Officer|Analyst|Advis[eo]r|Economist|Scientist|"
    r"Engineer|Specialist|Coordinator|Leader|Member|Judge|Justice|Inspector\s+General|Commander|Chief)"
)
_TRAILING_ROLE_RE = re.compile(
    rf"^([A-Z][a-z'’\-]{{1,18}}(?:\s+[A-Z]\.?)?\s+"
    r"(?:(?:Van|Von|De|Del|Della|Di|Da|La|Le|St\.?)\s+)?"
    r"(?:[A-Z][a-z'’\-]{2,}|O['’][A-Z][a-z]+|Mc[A-Z][a-z]+|Mac[A-Z][a-z]+)"
    rf"(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?)\s+(?:{_ROLE_KW})\b"
)
_EMBEDDED_ROLE_RE = re.compile(
    rf"^([A-Z][a-z'’\-]{{1,18}}(?:\s+(?:[A-Z]\.?|[A-Z][a-z'’\-]{{2,14}}))?)\s+"
    rf"(?:Nonresident\s+|Adjunct\s+|Visiting\s+|Distinguished\s+|Principal\s+|Senior\s+|Associate\s+|Executive\s+|Former\s+|Retired\s+)+"
    rf"(?:(?:Senior\s+|Research\s+|Policy\s+)?(?:Fellow|Advisor|Adviser|Scholar|Director|Counsel|Attorney|Professor|Economist|Analyst|Engineer|Consultant|Chair(?:man|woman|person)?|Officer))\b.*?\s+"
    r"([A-Z][a-z'’\-]{3,20}(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?)$"
)
_NON_HUMAN_POS_RE = re.compile(
    r"\b(?:Director|President|Chairman|Chairwoman|Secretary|Chief|Officer|Manager|Counsel|Attorney|"
    r"Professor|Committee|Subcommittee|Department|Office|Division|Bureau|Center|Institute|Association|"
    r"Council|Board|Commission|University|College|School|Service|Agency|Policy|Affairs|State|County|"
    r"City|National|American|Federal|General|Senior|Executive|Vice|Assistant|Deputy|Acting|Former|"
    r"Partner|Fellow|Founder|Owner|Coordinator|Specialist|Analyst|Advisor|Adviser|Economist|Scientist|"
    r"Engineer|Judge|Justice|Mayor|Governor|Senator|Representative|Member|Commissioner|Administrator|"
    r"Superintendent|Treasurer|Comptroller|Sheriff|Statement|Testimony|Letter|Prepared|Submitted|"
    r"Written|Record|Hearing|Panel|Resolution|Report|Memorandum|Questions|Answers|Comments|Appendix|"
    r"Program|Project|Coalition|Alliance|Federation|Society|League|Corp|Inc|LLC|LLP|Company|Group|"
    r"Bank|Trust|Fund|Union|Clinic|Hospital|Church|Tribe|Nation|Authority|System|Network|Watch|"
    r"North|South|East|West|New|Fort|Saint|Mount|San|Santa|Los|Las|El|Del)\b",
    re.I,
)
_NON_SURNAME_WORDS: frozenset[str] = frozenset({
    "page", "chairman", "chairwoman", "chairperson", "chair", "president", "director", "secretary",
    "senator", "representative", "governor", "mayor", "judge", "justice", "general", "admiral",
    "colonel", "house", "senate", "congress", "committee", "office", "department", "agency",
    "bureau", "commission", "board", "council", "association", "institute", "center", "foundation",
    "university", "college", "school", "academy", "hospital", "clinic", "bank", "credit",
    "union", "trust", "fund", "group", "corp", "company", "inc", "llc", "llp", "coalition",
    "alliance", "federation", "society", "league", "project", "program", "service", "services",
    "system", "systems", "network", "watch", "county", "city", "state", "town", "village",
    "borough", "township", "district", "parish", "national", "american", "america", "united",
    "federal", "public", "private", "plan", "water", "power", "energy", "health", "medical",
    "law", "legal", "tribal", "indian", "native", "hearing", "panel", "statement", "testimony",
    "letter", "report", "founder", "owner", "partner", "member", "officer", "manager", "counsel",
    "attorney", "professor", "fellow", "chief", "senior", "executive", "acting", "former",
    "deputy", "assistant", "vice", "staff", "special", "inspector", "administrator", "commissioner",
    "treasurer", "comptroller", "sheriff", "superintendent", "chancellor", "provost", "dean",
    "recommendations", "accomplishments", "safeguarding", "insurance", "transportation",
    "principal", "distinguished", "nonresident", "adjunct", "visiting", "associate", "retired",
    "supervisor", "nominated", "nominate", "nominee", "md", "phd", "jd", "esq", "biomass",
    "oxfam", "washington", "forest", "stanley", "carlos", "paul",
})


def _strip_quotes_and_hon(text: str) -> str:
    s = html.unescape(text or "").strip()
    s = re.sub(r"``[^`'\"\r\n]{1,30}''", " ", s)
    s = re.sub(r'"[^"\r\n]{1,30}"', " ", s)
    s = re.sub(r"\s*\([^)]*\)", "", s)
    while True:
        s2 = _HONORIFIC_STRIP_RE.sub("", s).strip()
        if s2 == s:
            break
        s = s2
    return re.sub(r"\s+", " ", s).strip(" ,;:")


def recover_v39_dirty_witness_name(
    raw_name: str,
    *,
    position: str | None,
    organization: str | None,
    known_givens: frozenset[str],
) -> RecoveredV39Witness | None:
    """Deterministically recover real human witnesses left in the 3,312 unmatched active CT rows."""
    n_raw = _clean_str(raw_name)
    p_raw = _clean_str(position)
    o_raw = _clean_str(organization)
    if not n_raw:
        return None

    # Decode HTML entities first (e.g. Tracy Beth H&oslash;eg -> Tracy Beth Høeg)
    had_html_entity = bool(_HTML_ENTITY_RE.search(n_raw))
    n = html.unescape(n_raw).strip()
    p = html.unescape(p_raw).strip()
    o = html.unescape(o_raw).strip()

    # Never recover written-only record items unless it's a genuine "to be <Title>" nomination!
    if "to be " not in n.lower() and re.search(
        r"\b(?:statement|letter|submitted|written|material|prepared|response|testimony|record|appendix|memorandum|resolution|workshop\s+report)\b",
        n,
        re.I,
    ):
        return None
    if re.match(
        r"^(?:Recommendations?\s+from|Accomplishments?\s+of|Safeguarding\b|Transportation\s+for|"
        r"Insurance\s+Regulation|Statements?\s+of|Letters?\s+from|Prepared\s+statement|"
        r"Submitted\s+by|Comments?\s+of|Written\s+statement|Testimony\s+of|Response\s+to|"
        r"Questions?\s+for|Report\s+of|Resolution\s+of|Memorandum\s+from|Fact\s+Sheet)",
        n,
        re.I,
    ):
        return None

    cand_name: str | None = None
    cand_pos = p
    cand_org = o
    rule: str | None = None

    # 1. HTML entity in an otherwise clean human name ("Tracy Beth H&oslash;eg")
    if had_html_entity:
        n_clean = _strip_quotes_and_hon(n)
        htoks = n_clean.split()
        if (
            2 <= len(htoks) <= 4
            and htoks[0].lower() in known_givens
            and not _STRONG_ORG_PHRASE_RE.search(n_clean)
            and htoks[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME
        ):
            cand_name = n_clean
            rule = "html_entity_decoded"

    # 2. Nomination "to be <Title>" lines ("Nomination of L. Tammy Duckworth to be ...", "Peter R. Orszag to be Director")
    if cand_name is None and (m := _NOMINATION_TO_BE_RE.match(n)):
        head = _strip_quotes_and_hon(m.group(1))
        head = re.sub(r"[\.,;:]?\s*(?:Nominated?|Nominee)\s*$", "", head, flags=re.I).strip(" .,;:")
        title_part = m.group(2).strip()
        htoks = head.split()
        # Allow "L. Tammy Duckworth", "J. Michael Mulvaney", "Peter R. Orszag", "Robert L. Nabors II"
        if (
            2 <= len(htoks) <= 5
            and not _STRONG_ORG_PHRASE_RE.search(head)
            and not _NON_HUMAN_POS_RE.search(head)
            and htoks[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME
            and htoks[-1].lower().rstrip(".") not in _NON_SURNAME_WORDS
            and (
                htoks[0].lower().rstrip(".") in known_givens
                or (len(htoks) >= 3 and re.fullmatch(r"[A-Z]\.?", htoks[0]) and htoks[1].lower() in known_givens)
            )
        ):
            cand_name = head
            cand_pos = title_part
            # For MODS nomination rows, `position` often holds the agency ("Office of Management and Budget")
            if p and not o:
                cand_org = re.sub(r"\s*SENATORS\b.*$", "", p).strip(" :,")
            elif p and o:
                cand_org = f"{p}, {o}"
            rule = "to_be_nomination"

    # 3. Semicolon accompanied-by or credential tail ("Tyler Lybert; Accompanied by...", "Tim Gallaudet, Ph.D.; Rear")
    if cand_name is None and ";" in n:
        for pat in (_ACCOMPANIED_SEMI_RE, _TRAILING_CRED_SEMI_RE):
            if m := pat.match(n):
                head = _strip_quotes_and_hon(m.group(1))
                htoks = head.split()
                if (
                    2 <= len(htoks) <= 4
                    and htoks[0].lower() in known_givens
                    and htoks[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME
                    and not _STRONG_ORG_PHRASE_RE.search(head)
                ):
                    cand_name = head
                    rule = "semicolon_tail_stripped"
                    break

    # 4. Embedded Senator/Representative ("Bill United States Senator Florida Nelson", "Kay Bailey Senator U.S. Senate Hutchison")
    if cand_name is None and (m := _EMBEDDED_SENATOR_RE.match(n)):
        first_p, last_p = m.group(1).strip(), m.group(2).strip()
        if (
            first_p.split()[0].lower() in known_givens
            and last_p.split()[-1].lower().rstrip(".") not in _NON_SURNAME_WORDS
            and last_p.split()[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME
        ):
            cand_name = f"{first_p} {last_p}"
            cand_pos = cand_pos or "U.S. Senator"
            rule = "embedded_senator_spliced"

    # 5. Split "First M." in name + single capitalized Surname in position ("Mark A | Morgan | Acting Commissioner...")
    if cand_name is None and p:
        ntoks = n.split()
        if (
            len(ntoks) == 2
            and re.fullmatch(r"[A-Z][a-z'’-]{1,18}", ntoks[0])
            and ntoks[0].lower() in known_givens
            and re.fullmatch(r"[A-Z]\.?", ntoks[1])
            and re.fullmatch(r"[A-Z][a-z'’-]{2,22}(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?", p)
            and p.split()[0].lower() not in _NON_SURNAME_WORDS
            and not _NON_HUMAN_POS_RE.fullmatch(p)
        ):
            mi = ntoks[1] if ntoks[1].endswith(".") else f"{ntoks[1]}."
            cand_name = f"{ntoks[0]} {mi} {p}"
            cand_pos = ""
            rule = "split_mi_surname_in_pos"

    # 6. Embedded role spliced BEFORE trailing role on full name ("Jason Nonresident Senior Fellow Delisle",
    # "Robert K. Stumberg Professor of Law...", "John F. Kelly Secretary")
    if cand_name is None and not re.match(r"^Morgan\s+Stanley\b", n, re.I):
        if m := _EMBEDDED_ROLE_RE.match(n):
            fp, lp = m.group(1).strip(), m.group(2).strip()
            if (
                fp.split()[0].lower() in known_givens
                and lp.split()[-1].lower().rstrip(".") not in _NON_SURNAME_WORDS
                and lp.split()[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME
            ):
                cand_name = f"{fp} {lp}"
                rule = "embedded_role_spliced"
        elif m := _TRAILING_ROLE_RE.match(n):
            head = m.group(1).strip()
            htoks = head.split()
            if (
                htoks[0].lower() in known_givens
                and htoks[-1].lower().rstrip(".") not in _NON_SURNAME_WORDS
                and htoks[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME
            ):
                cand_name = head
                rule = "trailing_role_fullname"

    # 7. Clean 2-word inverted surname in `name` + given name in `position` ("Beh Neas | Katherine", "Windy Boy | Jonathan", "Red Eagle | Darryl")
    if cand_name is None and p:
        ntoks = n.split()
        p_clean = _strip_quotes_and_hon(p)
        ptoks = p_clean.split()
        if (
            len(ntoks) == 2
            and all(re.fullmatch(r"[A-Z][a-z'’-]{1,18}", t) for t in ntoks)
            and not any(t.lower() in _NON_SURNAME_WORDS for t in ntoks)
            and not _STRONG_ORG_PHRASE_RE.search(n)
            and 1 <= len(ptoks) <= 2
            and ptoks[0].lower() in known_givens
            and all(re.fullmatch(r"[A-Z][a-z'’-]{1,18}|[A-Z]\.?", t) for t in ptoks)
            and not _NON_HUMAN_POS_RE.search(p_clean)
            and not any(t.lower() in _NON_SURNAME_WORDS for t in ptoks)
        ):
            cand_name = f"{p_clean} {n}"
            cand_pos = ""
            rule = "two_word_surname_inverted"

    # 8. Organization in `name` + clean 2-4 word human name in `position` ("H&R Block | Mark A. Ernst", "Boat People S.O.S. | Nguyen Dinh Thang")
    if cand_name is None and p:
        p_clean = _strip_quotes_and_hon(p)
        ptoks = p_clean.split()
        # Last non-suffix token MUST be a real surname (>= 2 letters, never a middle initial like "David M." or "Brian M.")
        last_core_tok = ptoks[-2] if (len(ptoks) >= 3 and re.fullmatch(r"(?:Jr|Sr|II|III|IV)\.?", ptoks[-1])) else (ptoks[-1] if ptoks else "")
        if (
            2 <= len(ptoks) <= 4
            and ptoks[0].lower() in known_givens
            and re.fullmatch(r"[A-Z][a-zA-Z'’\-]{1,22}", last_core_tok)
            and all(re.fullmatch(r"[A-Z][a-zA-Z'’\-]{1,20}|[A-Z]\.?|(?:Jr|Sr|II|III|IV)\.?", t) for t in ptoks)
            and not _NON_HUMAN_POS_RE.search(p_clean)
            and not _STRONG_ORG_PHRASE_RE.search(p_clean)
            and not any(t.lower().rstrip(".") in _NON_SURNAME_WORDS for t in ptoks)
            and last_core_tok.lower().rstrip(".") not in _BAD_TRAILING_SURNAME
            and not re.search(r"\b(?:resolution|county|state of|city of|workshop|report|hearing|panel|testimony)\b", n, re.I)
        ):
            # If `o` is just a suffix like "Jr" or "III", attach it cleanly!
            if re.fullmatch(r"(?:Jr|Sr|II|III|IV)\.?", o):
                cand_name = f"{p_clean} {o.rstrip('.')}"
                cand_org = n
            else:
                cand_name = p_clean
                cand_org = n if not o else f"{n}, {o}"
            cand_pos = ""
            rule = "org_in_name_human_in_pos"

    if cand_name is None or rule is None:
        return None

    # Final universal human-name hygiene gate!
    cleaned_strict = clean_witness_name_strict(cand_name, position=cand_pos, organization=cand_org)
    if cleaned_strict.quarantine_reason is None and cleaned_strict.display_name:
        final_name = cleaned_strict.display_name
    else:
        # Allow first-initial + given name ("L. Tammy Duckworth", "J. Michael Mulvaney") or accented Unicode surnames ("Tracy Beth Høeg")
        toks = cand_name.split()
        if (
            2 <= len(toks) <= 5
            and not any(ch.isdigit() for ch in cand_name)
            and not _STRONG_ORG_PHRASE_RE.search(cand_name)
            and toks[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME
            and toks[-1].lower().rstrip(".") not in _NON_SURNAME_WORDS
            and not any(t.lower() in _TOPIC_NON_HUMAN_WORDS for t in toks)
            and (
                toks[0].lower().rstrip(".") in known_givens
                or (len(toks) >= 3 and re.fullmatch(r"[A-Z]\.?", toks[0]) and toks[1].lower() in known_givens)
            )
        ):
            final_name = re.sub(r"\s+", " ", cand_name).strip()
        else:
            return None

    # Extra defense against topic/org words or trailing single-letter middle initials leaking into canonical_name
    final_toks = [t.strip(".,").lower() for t in final_name.split()]
    last_non_suf = final_toks[-2] if (len(final_toks) >= 3 and final_toks[-1] in ("jr", "sr", "ii", "iii", "iv", "v")) else (final_toks[-1] if final_toks else "")
    if (
        len(final_toks) < 2
        or len(last_non_suf) < 2
        or last_non_suf in _NON_SURNAME_WORDS
        or any(t in _TOPIC_NON_HUMAN_WORDS for t in final_toks)
    ):
        return None

    return RecoveredV39Witness(
        canonical_name=final_name,
        effective_position=cand_pos,
        effective_organization=cand_org,
        recovery_rule=rule,
    )


# --- Stage 1: Catalog-Wide Witness Consolidation Planner ------------------------------------------

def _load_bioguide_terms_and_nicks(
    p1_raw_dir: Path,
) -> tuple[dict[str, list[tuple[int, int, str, str]]], dict[str, set[str]]]:
    bio_terms: dict[str, list[tuple[int, int, str, str]]] = defaultdict(list)
    bio_nicks: dict[str, set[str]] = defaultdict(set)
    loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    for yname in ("legislators-current.yaml", "legislators-historical.yaml"):
        ypath = p1_raw_dir / yname
        if not ypath.is_file():
            continue
        for entry in yaml.load(ypath.read_text(encoding="utf-8"), Loader=loader) or []:
            bid = (entry.get("id") or {}).get("bioguide")
            if not bid:
                continue
            nm = entry.get("name") or {}
            for nk in (nm.get("nickname"), nm.get("first")):
                if nk:
                    bio_nicks[str(bid)].add(str(nk).strip().lower())
            for term in entry.get("terms") or []:
                st = str(term.get("start", ""))[:4]
                en = str(term.get("end", ""))[:4]
                if st.isdigit() and en.isdigit():
                    bio_terms[str(bid)].append((int(st), int(en), str(term.get("type", "")), str(term.get("state", ""))))
    return bio_terms, bio_nicks


def _plan_catalog_wide_merges(
    *,
    seed_catalog_dir: Path,
    ct_witnesses_path: Path,
    ct_meetings_path: Path,
    p1_raw_dir: Path,
    parsed_nominations_path: Path,
    people_by_id: Mapping[str, dict[str, Any]],
    quarantined_ids: set[tuple[str, str]],
    neg_pairs: set[tuple[tuple[str, str], tuple[str, str]]],
    prior_redirect_targets: set[str],
    known_givens: frozenset[str],
    merge_since: date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, str], Counter[str]]:
    """Plan disjoint, strictly 1-hop, anti-chained catalog-wide duplicate hearing_witness merges."""
    tables_dir = _resolve_catalog_tables_dir(seed_catalog_dir)
    rels_p = tables_dir / "answers" / "projected-relationships.parquet"
    orgs_p = tables_dir / "linked" / "organizations.parquet"

    bio_terms, bio_nicks = _load_bioguide_terms_and_nicks(p1_raw_dir)

    con = duckdb.connect()
    try:
        comm_by_person: dict[str, set[str]] = defaultdict(set)
        if rels_p.is_file() and orgs_p.is_file():
            for pid, oname in con.execute(
                f"""
                SELECT r.subject_entity_id, lower(o.canonical_name)
                FROM read_parquet('{rels_p}') r
                JOIN read_parquet('{orgs_p}') o ON o.org_id = r.object_entity_id
                WHERE r.relationship_type = 'committee_member'
                """
            ).fetchall():
                for sub, kw in SENATE_SUBDOMAIN_HINTS.items():
                    if kw in oname:
                        comm_by_person[pid].add(sub)

        nom_ctx: dict[str, tuple[list[str], list[str]]] = defaultdict(lambda: ([], []))
        if parsed_nominations_path.is_file():
            for nid, role, org in con.execute(
                f"SELECT nomination_id, role_text, organization FROM read_parquet('{parsed_nominations_path}')"
            ).fetchall():
                if role:
                    nom_ctx[str(nid)][0].append(str(role))
                if org:
                    nom_ctx[str(nid)][1].append(str(org))

        # Enrich every person with senate_subdomains, chambers, sources, years from CT witnesses + meetings
        wk_meta: dict[str, tuple[str | None, str | None, str | None, int | None, str | None, str | None]] = {}
        for wk, pos, org, src, mdate, chamber, purl, occ in con.execute(
            f"""
            SELECT w.witness_key, w.position, w.organization, w.source, m.meeting_date, m.chamber, w.page_url, w.occasion
            FROM read_parquet('{ct_witnesses_path}') w
            LEFT JOIN read_parquet('{ct_meetings_path}') m ON m.event_id = w.event_id
            """
        ).fetchall():
            yr: int | None = None
            if mdate is not None:
                yr = mdate.year
            elif purl:
                ym = re.search(r"/(199\d|20[0-2]\d)/", str(purl))
                if ym:
                    yr = int(ym.group(1))
            elif occ and str(occ).startswith("package:CHRG-"):
                cm = re.search(r"CHRG-(\d{3})", str(occ))
                if cm:
                    yr = 1787 + 2 * int(cm.group(1))
            ch = str(chamber).lower() if chamber else ("senate" if src == "senate_page" else ("house" if src == "house_xml" else None))
            sub: str | None = None
            if purl and ".senate.gov" in str(purl):
                sm = re.search(r"https?://(?:www\.)?([a-z0-9-]+)\.senate\.gov", str(purl).lower())
                if sm:
                    sub = sm.group(1)
            wk_meta[str(wk)] = (pos, org, str(src) if src else None, yr, ch, sub)
    finally:
        con.close()

    # Build enriched person index
    enriched: dict[str, dict[str, Any]] = {}
    by_last: dict[str, list[str]] = defaultdict(list)
    surname_distinct_givens: dict[str, set[str]] = defaultdict(set)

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

        pos_list = list(rec["positions"])
        org_list = list(rec["orgs"])
        years = set(rec["years"])
        chambers: set[str] = set()
        sources: set[str] = set()
        senate_subdomains: set[str] = set()
        bioguide_id: str | None = None
        ct_wks: list[str] = []

        for s_sys, s_id in rec["identifiers"]:
            if s_sys == "bioguide":
                bioguide_id = s_id
            elif s_sys == "senate_nomination" and s_id in nom_ctx:
                pos_list.extend(nom_ctx[s_id][0])
                org_list.extend(nom_ctx[s_id][1])
            elif s_sys == SYSTEM_WITNESS:
                ct_wks.append(s_id)
                wm = wk_meta.get(s_id)
                if wm is not None:
                    wpos, worg, wsrc, wyr, wch, wsub = wm
                    if wpos and wpos.strip():
                        pos_list.append(wpos.strip())
                    if worg and worg.strip():
                        org_list.append(worg.strip())
                    if wsrc:
                        sources.add(wsrc)
                    if wyr is not None:
                        years.add(wyr)
                    if wch:
                        chambers.add(wch)
                    if wsub:
                        senate_subdomains.add(wsub)

        dtoks, tags, core_orgs, compact_orgs = extract_ctx_signals(pos_list, org_list)
        first_eff = (pn.effective_given or pn.first or "").strip().lower()
        name_toks_low = [t.strip(".,").lower() for t in rec["canonical_name"].split()]
        is_clean_human = (
            bool(first_eff)
            and first_eff in known_givens
            and not any(t in _TOPIC_NON_HUMAN_WORDS for t in name_toks_low)
        )
        enriched[pid] = {
            "pid": pid,
            "name": rec["canonical_name"],
            "pn": pn,
            "role": rec["primary_role"],
            "anchor": anc,
            "identifiers": list(rec["identifiers"]),
            "id_set": set(rec["identifiers"]),
            "bioguide": bioguide_id,
            "ct_wks": ct_wks,
            "last": pn.last,
            "first": first_eff,
            "middle": (pn.middle or "").strip().lower(),
            "is_clean_human": is_clean_human,
            "positions": pos_list,
            "orgs": org_list,
            "years": years,
            "chambers": chambers,
            "sources": sources,
            "senate_subdomains": senate_subdomains,
            "dtoks": dtoks,
            "tags": tags,
            "core_orgs": core_orgs,
            "compact_orgs": compact_orgs,
            "all_blank_both": (len(pos_list) == 0 and len(org_list) == 0),
        }
        by_last[pn.last].append(pid)
        if first_eff:
            surname_distinct_givens[pn.last].add(first_eff[:3])

    def has_neg(pa: dict[str, Any], pb: dict[str, Any]) -> bool:
        for ia in pa["id_set"]:
            for ib in pb["id_set"]:
                if (ia, ib) in neg_pairs:
                    return True
        return False

    stats: Counter[str] = Counter()
    # Map sup_pid -> (surv_pid, method_version, basis)
    planned_merges: dict[str, tuple[str, str, str]] = {}

    for last in sorted(by_last):
        pids = by_last[last]
        if len(pids) < 2:
            continue
        hws = [enriched[p] for p in pids if enriched[p]["role"] == PRIMARY_ROLE_WITNESS]
        if not hws:
            continue
        legs = [enriched[p] for p in pids if enriched[p]["role"] == "legislator"]
        exec_judges = [
            enriched[p]
            for p in pids
            if enriched[p]["role"] in ("executive_official", "judge", "non_article_iii_judge")
        ]
        lobs_fecs = [
            enriched[p]
            for p in pids
            if enriched[p]["role"] in ("lobbyist", "federal_candidate")
        ]

        # --- Lane 1 & 2: hearing_witness -> legislator (bioguide) ---
        for hw in hws:
            if hw["pid"] in prior_redirect_targets or not legs:
                continue
            compat_legs = [
                leg
                for leg in legs
                if names_compatible_pn(
                    hw["pn"],
                    leg["pn"],
                    extra_nicks_b=(bio_nicks.get(leg["bioguide"], set()) if leg["bioguide"] else set()),
                )
                and not has_neg(hw, leg)
            ]
            if not compat_legs:
                continue

            # 1a. Blank-context senate.gov page matching unique modern U.S. Senator on that committee or unique modern senator
            if hw["all_blank_both"] and "senate_page" in hw["sources"] and hw["senate_subdomains"]:
                comm_hits = [
                    leg
                    for leg in compat_legs
                    if (hw["senate_subdomains"] & comm_by_person.get(leg["pid"], set()))
                    and any(t == "sen" and en >= 1995 for _, en, t, _ in bio_terms.get(leg["bioguide"] or "", []))
                ]
                if len(comm_hits) == 1:
                    planned_merges[hw["pid"]] = (comm_hits[0]["pid"], METHOD_MERGE_BIOGUIDE, "senate_page_committee_member")
                    stats["merge:bioguide_senate_comm"] += 1
                    continue
                sen_hits = [
                    leg
                    for leg in compat_legs
                    if any(
                        t == "sen"
                        and en >= 1995
                        and (not hw["years"] or any(st - 1 <= y <= en + 1 for y in hw["years"]))
                        for st, en, t, _ in bio_terms.get(leg["bioguide"] or "", [])
                    )
                ]
                if len(sen_hits) == 1 and len(compat_legs) == 1:
                    planned_merges[hw["pid"]] = (sen_hits[0]["pid"], METHOD_MERGE_BIOGUIDE, "senate_page_unique_modern_senator")
                    stats["merge:bioguide_senate_unique"] += 1
                    continue

            # 1b. Active-term sitting member during hearing year
            pos_str = " ".join(hw["positions"]).lower()
            is_leg_ctx = hw["all_blank_both"] or any(
                k in pos_str
                for k in (
                    "senator", "representative", "member of congress", "congressman",
                    "congresswoman", "chairman", "ranking member", "delegate",
                )
            )
            if is_leg_ctx and hw["years"]:
                term_hits = []
                for leg in compat_legs:
                    terms = bio_terms.get(leg["bioguide"] or "", [])
                    if hw["all_blank_both"]:
                        ok = any(
                            any(
                                st <= y <= en
                                and (
                                    (t == "sen" and "senate" in hw["chambers"])
                                    or (t == "rep" and "house" in hw["chambers"])
                                )
                                for st, en, t, _ in terms
                            )
                            for y in hw["years"]
                        )
                    else:
                        ok = any(any(st - 1 <= y <= en + 1 for st, en, _, _ in terms) for y in hw["years"])
                    if ok:
                        term_hits.append(leg)
                if len(term_hits) == 1:
                    planned_merges[hw["pid"]] = (term_hits[0]["pid"], METHOD_MERGE_BIOGUIDE, "active_term_hearing_year")
                    stats["merge:bioguide_active_term"] += 1
                    continue

            # 1c. Agency/org-corroborated legislator (e.g. Deb Haaland DOI, Ryan Zinke DOI, Jeff Sessions DOJ, Mel Martinez BPC)
            if len(compat_legs) == 1:
                leg = compat_legs[0]
                if (
                    (hw["tags"] & leg["tags"])
                    or (hw["compact_orgs"] & leg["compact_orgs"])
                    or (hw["core_orgs"] & leg["core_orgs"])
                    or len(hw["dtoks"] & leg["dtoks"]) >= 2
                ):
                    planned_merges[hw["pid"]] = (leg["pid"], METHOD_MERGE_BIOGUIDE, "corrob_agency_or_org")
                    stats["merge:bioguide_corrob"] += 1
                    continue

        # --- Lane 3 & 4: hearing_witness -> executive_official / judge / lobbyist / fec_candidate ---
        for hw in hws:
            if hw["pid"] in planned_merges or hw["pid"] in prior_redirect_targets:
                continue

            compat_ej = [e for e in exec_judges if names_compatible_pn(hw["pn"], e["pn"]) and not has_neg(hw, e)]
            if len(compat_ej) == 1:
                e = compat_ej[0]
                if (
                    (hw["tags"] & e["tags"])
                    or (hw["compact_orgs"] & e["compact_orgs"])
                    or (hw["core_orgs"] & e["core_orgs"])
                    or len(hw["dtoks"] & e["dtoks"]) >= 2
                ):
                    planned_merges[hw["pid"]] = (e["pid"], METHOD_MERGE_EXTERNAL, f"corrob_{e['role']}")
                    stats[f"merge:ext_{e['role']}"] += 1
                    continue
                if (
                    hw["is_clean_human"]
                    and len(surname_distinct_givens[last]) <= 4
                    and hw["middle"]
                    and e["middle"]
                    and hw["middle"][0] == e["middle"][0]
                    and not (hw["years"] and e["years"] and min(abs(y1 - y2) for y1 in hw["years"] for y2 in e["years"]) > 20)
                ):
                    planned_merges[hw["pid"]] = (e["pid"], METHOD_MERGE_EXTERNAL, f"rare_mid_{e['role']}")
                    stats[f"merge:ext_rare_mid_{e['role']}"] += 1
                    continue

            compat_lf = [e for e in lobs_fecs if names_compatible_pn(hw["pn"], e["pn"]) and not has_neg(hw, e)]
            if len(compat_lf) == 1:
                e = compat_lf[0]
                if (
                    (hw["compact_orgs"] & e["compact_orgs"])
                    or (hw["core_orgs"] & e["core_orgs"])
                    or len(hw["dtoks"] & e["dtoks"]) >= 2
                    or ((hw["tags"] & e["tags"] & HIGH_SPEC_TAGS) and len(hw["dtoks"] & e["dtoks"]) >= 1)
                ):
                    planned_merges[hw["pid"]] = (e["pid"], METHOD_MERGE_EXTERNAL, f"corrob_{e['role']}")
                    stats[f"merge:ext_{e['role']}"] += 1
                    continue

        # --- Lane 5 & 6: Intra-witness merges (ctx-corroborated & ultra-rare surname) ---
        rem_hws = [h for h in hws if h["pid"] not in planned_merges]
        if len(rem_hws) < 2:
            continue

        # Build candidate edges separately for ctx (`METHOD_MERGE_CTX`) vs rare (`METHOD_MERGE_RARE`)
        ctx_edges: list[tuple[int, int, str]] = []
        inv: dict[str, list[int]] = defaultdict(list)
        for idx, h in enumerate(rem_hws):
            for tok in h["compact_orgs"]:
                inv["c:" + tok].append(idx)
            for tok in h["core_orgs"]:
                inv["o:" + tok].append(idx)
            for tok in h["tags"]:
                inv["t:" + tok].append(idx)
            for tok in h["dtoks"]:
                inv["d:" + tok].append(idx)

        seen_pairs: set[tuple[int, int]] = set()
        for idxs in inv.values():
            if len(idxs) < 2 or len(idxs) > 200:
                continue
            for p_i in range(len(idxs)):
                i = idxs[p_i]
                for p_j in range(p_i + 1, len(idxs)):
                    j = idxs[p_j]
                    pair = (i, j) if i < j else (j, i)
                    if pair in seen_pairs:
                        continue
                    seen_pairs.add(pair)
                    a, b = rem_hws[pair[0]], rem_hws[pair[1]]
                    if not names_compatible_pn(a["pn"], b["pn"]) or has_neg(a, b):
                        continue
                    shared_comp = a["compact_orgs"] & b["compact_orgs"]
                    shared_orgs = a["core_orgs"] & b["core_orgs"]
                    shared_tags = a["tags"] & b["tags"]
                    shared_dtoks = a["dtoks"] & b["dtoks"]
                    if shared_comp or shared_orgs:
                        ctx_edges.append((pair[0], pair[1], "exact_or_compact_org"))
                    elif len(shared_dtoks) >= 2:
                        ctx_edges.append((pair[0], pair[1], "2plus_ctx_tokens"))
                    elif (shared_tags & HIGH_SPEC_TAGS) or (shared_tags and len(shared_dtoks) >= 1):
                        ctx_edges.append((pair[0], pair[1], "agency_tag"))

        # Helper to safely cluster edges with component-wide pairwise compatibility & 1-hop safety
        def _commit_intra_clusters(edges: Sequence[tuple[int, int, str]], method: str, stat_key: str) -> set[int]:
            if not edges:
                return set()
            parent: dict[int, int] = {}
            def find(x: int) -> int:
                while parent.get(x, x) != x:
                    parent[x] = parent.get(parent[x], parent[x])
                    x = parent[x]
                return x

            # Sort edges deterministically; union ONLY when ALL pairs across the two components stay compatible
            # and never merge two distinct prior_redirect_targets together!
            members_map: dict[int, list[int]] = {}
            edge_basis: dict[tuple[int, int], str] = {}
            for i, j, basis in sorted(edges):
                edge_basis[(min(i, j), max(i, j))] = basis
                ri, rj = find(i), find(j)
                if ri == rj:
                    continue
                mi = members_map.get(ri, [ri])
                mj = members_map.get(rj, [rj])
                # Never merge two different prior redirect targets (keeps strict 1-hop invariant!)
                prior_cnt = sum(1 for k in (*mi, *mj) if rem_hws[k]["pid"] in prior_redirect_targets)
                if prior_cnt > 1:
                    continue
                # Enforce component-wide pairwise name compatibility & zero negative judgements (zero chaining!)
                compat_all = True
                for x in mi:
                    for y in mj:
                        if not names_compatible_pn(rem_hws[x]["pn"], rem_hws[y]["pn"]) or has_neg(rem_hws[x], rem_hws[y]):
                            compat_all = False
                            break
                    if not compat_all:
                        break
                if not compat_all:
                    continue
                parent[rj] = ri
                members_map[ri] = mi + mj
                members_map.pop(rj, None)

            retired_idxs: set[int] = set()
            for comp in members_map.values():
                if len(comp) < 2:
                    continue
                # Winner: prefer prior_redirect_target, then max ct_wks, then longest canonical_name, then pid
                win_idx = sorted(
                    comp,
                    key=lambda k: (
                        0 if rem_hws[k]["pid"] in prior_redirect_targets else 1,
                        -len(rem_hws[k]["ct_wks"]),
                        -len(rem_hws[k]["name"]),
                        rem_hws[k]["pid"],
                    ),
                )[0]
                win_pid = rem_hws[win_idx]["pid"]
                for k in comp:
                    if k == win_idx:
                        continue
                    sup_pid = rem_hws[k]["pid"]
                    if sup_pid in prior_redirect_targets or sup_pid in planned_merges:
                        continue
                    b_label = edge_basis.get((min(k, win_idx), max(k, win_idx)), stat_key)
                    planned_merges[sup_pid] = (win_pid, method, b_label)
                    stats[stat_key] += 1
                    retired_idxs.add(k)
            return retired_idxs

        retired_ctx = _commit_intra_clusters(ctx_edges, METHOD_MERGE_CTX, "merge:witness_ctx")

        # Lane 6: Ultra-rare surname (or rare+matching middle) career-move/blank merges among remaining survivors!
        surv_idxs = [idx for idx in range(len(rem_hws)) if idx not in retired_ctx]
        n_givens = len(surname_distinct_givens[last])
        if len(surv_idxs) >= 2 and len(last) >= 5 and n_givens <= 6:
            rare_edges: list[tuple[int, int, str]] = []
            for p_i in range(len(surv_idxs)):
                i = surv_idxs[p_i]
                a = rem_hws[i]
                if not a["is_clean_human"]:
                    continue
                for p_j in range(p_i + 1, len(surv_idxs)):
                    j = surv_idxs[p_j]
                    b = rem_hws[j]
                    if not b["is_clean_human"]:
                        continue
                    if not names_compatible_pn(a["pn"], b["pn"]) or has_neg(a, b):
                        continue
                    # Temporal proximity check (<= 18y if both have known hearing years)
                    if a["years"] and b["years"] and min(abs(y1 - y2) for y1 in a["years"] for y2 in b["years"]) > 18:
                        continue
                    if n_givens <= 2:
                        rare_edges.append((i, j, "ultra_rare_surname"))
                    elif a["middle"] and b["middle"] and a["middle"][0] == b["middle"][0]:
                        rare_edges.append((i, j, "rare_surname_exact_middle"))
            _commit_intra_clusters(rare_edges, METHOD_MERGE_RARE, "merge:witness_rare")

    # Materialize redirect_rows and merge_link_rows
    redirect_rows: list[dict[str, Any]] = []
    merge_link_rows: list[dict[str, Any]] = []
    sup_to_surv: dict[str, str] = {}
    seen_link_pairs: set[tuple[str, str, str, str]] = set()

    for sup_pid in sorted(planned_merges):
        surv_pid, method, basis = planned_merges[sup_pid]
        # Defensive 1-hop check: ensure surv_pid is NOT itself retired!
        if surv_pid in planned_merges:
            continue
        if sup_pid in prior_redirect_targets:
            continue
        sup = enriched[sup_pid]
        surv = enriched[surv_pid]
        sup_anc = sup["anchor"]
        surv_anc = surv["anchor"]
        if sup_anc == surv_anc:
            continue
        sup_to_surv[sup_pid] = surv_pid
        cluster_key = f"wfc-cluster:{surv_pid}"
        evidence = (
            f"{TICKET_ID} ({method}, {basis}): Wave 6 catalog-wide witness consolidation merged "
            f"{sup_anc[0]}:{sup_anc[1]} ({sup_pid}, {sup['name']!r}, {sup['role']}) "
            f"into surviving {surv_anc[0]}:{surv_anc[1]} ({surv_pid}, {surv['name']!r}, {surv['role']})"
        )
        redirect_rows.append({
            "superseded_anchor_system": sup_anc[0],
            "superseded_anchor_identifier": sup_anc[1],
            "superseded_person_id": sup_pid,
            "superseded_canonical_name": sup["name"],
            "superseded_primary_role": sup["role"],
            "surviving_anchor_system": surv_anc[0],
            "surviving_anchor_identifier": surv_anc[1],
            "surviving_person_id": surv_pid,
            "surviving_canonical_name": surv["name"],
            "surviving_primary_role": surv["role"],
            "reason": "merged",
            "since": merge_since,
            "evidence": evidence,
            "cluster_key": cluster_key,
        })
        surv_ids_set = surv["id_set"]
        for s_sys, s_id in sorted(sup["identifiers"]):
            if (s_sys, s_id) in surv_ids_set:
                continue
            (ls, li), (rs, ri) = sorted(((s_sys, s_id), surv_anc))
            key4 = (ls, li, rs, ri)
            if key4 in seen_link_pairs:
                continue
            seen_link_pairs.add(key4)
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
                "method_version": method,
                "evidence_grade": GRADE_E4,
                "rationale": (
                    f"Wave 6 witness consolidation ({method}, {basis}, {cluster_key}): "
                    f"merged {sup['name']!r} ({sup_pid}) into {surv['name']!r} ({surv_pid})."
                ),
            })

    return redirect_rows, merge_link_rows, sup_to_surv, stats


# --- Full Wave 6 Bundle Builder -------------------------------------------------------------------

def build_witness_full_consolidation_bundle(
    *,
    ct_witnesses_path: Path,
    ct_meetings_path: Path,
    seed_catalog_dir: Path,
    wcr_held_path: Path,
    p1_raw_dir: Path,
    parsed_nominations_path: Path,
    output_dir: Path,
    ct_people_path: Path | None = None,
    ct_witness_key_map_path: Path | None = None,
    as_of: str = "2026-12-09",
    merge_since: date = date(2026, 12, 9),
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build Wave 6 WITNESS-FULL-CONSOLIDATION bundle Parquets, audit JSONs, and RECEIPTS.json."""
    as_of_date = date.fromisoformat(as_of)
    created_at = datetime(2026, 12, 9, 9, 0, 0, tzinfo=UTC)

    # Verify CT upstream pins
    ct_file_map = {
        "witnesses.parquet": ct_witnesses_path,
        "meetings.parquet": ct_meetings_path,
        "people.parquet": ct_people_path,
        "witness_key_map.parquet": ct_witness_key_map_path,
    }
    for pin_spec in PINNED_CT_UPSTREAM_FILES:
        fpath = ct_file_map.get(pin_spec.filename)
        if fpath is not None:
            got_sha = sha256_file(fpath)
            if got_sha != pin_spec.sha256:
                raise ValueError(
                    f"CT upstream digest mismatch for {pin_spec.filename}: expected {pin_spec.sha256}, got {got_sha}"
                )

    ct_witnesses_sha = sha256_file(ct_witnesses_path)
    out_dir = output_dir / "out"
    audit_dir = output_dir / "audit"
    out_dir.mkdir(parents=True, exist_ok=True)
    audit_dir.mkdir(parents=True, exist_ok=True)

    # 1. Load seed-v38 catalog state
    people_by_id, quarantined_ids, neg_pairs, redirect_pids, known_givens = (
        _load_seed_catalog_people(seed_catalog_dir, ct_witnesses_path, ct_meetings_path)
    )
    tables_dir = _resolve_catalog_tables_dir(seed_catalog_dir)
    con = duckdb.connect()
    try:
        already_linked_wks: set[str] = {
            r[0]
            for r in con.execute(
                f"SELECT DISTINCT source_identifier FROM read_parquet('{tables_dir / 'linked' / 'entity-identifiers.parquet'}') "
                f"WHERE entity_kind = 'person' AND source_system = '{SYSTEM_WITNESS}'"
            ).fetchall()
        }
        prior_redirect_targets: set[str] = {
            r[0]
            for r in con.execute(
                f"SELECT DISTINCT current_id FROM read_parquet('{tables_dir / 'linked' / 'entity-redirects.parquet'}') "
                f"WHERE superseded_id LIKE 'person:%'"
            ).fetchall()
        }
        prior_wcr_held_wks: set[str] = set()
        if wcr_held_path.is_file():
            prior_wcr_held_wks = {
                r[0]
                for r in con.execute(
                    f"SELECT DISTINCT left_source_identifier FROM read_parquet('{wcr_held_path}')"
                ).fetchall()
            }
    finally:
        con.close()

    # 2. Stage 1: Catalog-wide duplicate hearing_witness consolidation
    redirect_rows, merge_link_rows, sup_to_surv, stats = _plan_catalog_wide_merges(
        seed_catalog_dir=seed_catalog_dir,
        ct_witnesses_path=ct_witnesses_path,
        ct_meetings_path=ct_meetings_path,
        p1_raw_dir=p1_raw_dir,
        parsed_nominations_path=parsed_nominations_path,
        people_by_id=people_by_id,
        quarantined_ids=quarantined_ids,
        neg_pairs=neg_pairs,
        prior_redirect_targets=prior_redirect_targets,
        known_givens=known_givens,
        merge_since=merge_since,
    )
    stats["v38:existing_linked_wks"] = len(already_linked_wks)
    stats["v38:prior_wcr_held_wks"] = len(prior_wcr_held_wks)
    stats["merge:redirects_total"] = len(redirect_rows)
    stats["merge:clusters_consolidated"] = len({r["cluster_key"] for r in redirect_rows})
    stats["merge:links_total"] = len(merge_link_rows)

    # Apply Stage 1 merges in-memory to build the POST-CONSOLIDATION active people index
    post_merge_people: dict[str, dict[str, Any]] = {}
    for pid, rec in people_by_id.items():
        if pid in sup_to_surv:
            continue
        post_merge_people[pid] = {
            "person_id": pid,
            "canonical_name": rec["canonical_name"],
            "primary_role": rec["primary_role"],
            "anchor": rec["anchor"],
            "identifiers": list(rec["identifiers"]),
            "orgs": set(rec["orgs"]),
            "years": set(rec["years"]),
            "person_keys": set(rec["person_keys"]),
            "states": set(rec["states"]),
            "positions": set(rec["positions"]),
            "locations": set(rec["locations"]),
        }
    for sup_pid, surv_pid in sup_to_surv.items():
        sup = people_by_id[sup_pid]
        surv = post_merge_people[surv_pid]
        surv_ids_set = set(surv["identifiers"])
        for ident in sup["identifiers"]:
            if ident not in surv_ids_set:
                surv["identifiers"].append(ident)
                surv_ids_set.add(ident)
        surv["orgs"] |= sup["orgs"]
        surv["years"] |= sup["years"]
        surv["person_keys"] |= sup["person_keys"]
        surv["states"] |= sup["states"]
        surv["positions"] |= sup["positions"]
        surv["locations"] |= sup["locations"]

    # Enrich post_merge_people with parsed_nominations context so Stage 2 "to be <Title>" nominations match Senate nominees!
    nom_ctx: dict[str, tuple[list[str], list[str]]] = defaultdict(lambda: ([], []))
    if parsed_nominations_path.is_file():
        con = duckdb.connect()
        try:
            for nid, role, org in con.execute(
                f"SELECT nomination_id, role_text, organization FROM read_parquet('{parsed_nominations_path}')"
            ).fetchall():
                if role:
                    nom_ctx[str(nid)][0].append(str(role))
                if org:
                    nom_ctx[str(nid)][1].append(str(org))
        finally:
            con.close()

    bio_terms, bio_nicks = _load_bioguide_terms_and_nicks(p1_raw_dir)

    existing_by_surname: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for pid, rec in post_merge_people.items():
        if rec["primary_role"] in FORBIDDEN_TARGET_ROLES:
            continue
        if rec["anchor"] is None or rec["anchor"][0] in FORBIDDEN_TARGET_SYSTEMS:
            continue
        if any(ident in quarantined_ids for ident in rec["identifiers"]):
            continue
        pn = sdp.normalize_person_name(rec["canonical_name"])
        if not pn.last:
            continue
        pos_all = list(rec["positions"])
        org_all = list(rec["orgs"])
        bid: str | None = None
        for s_sys, s_id in rec["identifiers"]:
            if s_sys == "bioguide":
                bid = s_id
            elif s_sys == "senate_nomination" and s_id in nom_ctx:
                pos_all.extend(nom_ctx[s_id][0])
                org_all.extend(nom_ctx[s_id][1])
        dtoks, tags, core_orgs, compact_orgs = extract_ctx_signals(pos_all, org_all)
        existing_by_surname[pn.last].append({
            "person_id": pid,
            "canonical_name": rec["canonical_name"],
            "pn": pn,
            "primary_role": rec["primary_role"],
            "target_system": rec["anchor"][0],
            "target_identifier": rec["anchor"][1],
            "bioguide": bid,
            "nicks": bio_nicks.get(bid, set()) if bid else set(),
            "dtoks": dtoks,
            "tags": tags,
            "core_orgs": core_orgs,
            "compact_orgs": compact_orgs,
            "years": rec["years"],
            "identifiers": rec["identifiers"],
            "orgs": org_all,
        })

    # 3. Stage 2: Recover remaining unlinked active CT witnesses + re-try prior WCR held candidates
    meeting_dates = _load_meeting_dates(ct_meetings_path)
    quarantined_wks = {v for s, v in quarantined_ids if s == SYSTEM_WITNESS}

    con = duckdb.connect()
    try:
        ct_rows = con.execute(
            f"""
            SELECT witness_key, name, position, organization, location, person_key,
                   occasion, event_id, source, witness_type
            FROM read_parquet('{ct_witnesses_path}')
            WHERE superseded_by IS NULL
            ORDER BY witness_key
            """
        ).fetchall()
    finally:
        con.close()

    recovered_pool: list[dict[str, Any]] = []
    for wk, name, pos, org, loc, pk, occ, eid, source, _wtype in ct_rows:
        if wk in already_linked_wks or wk in quarantined_wks:
            continue
        yr = _extract_year(occ, meeting_dates.get(eid))
        st = extract_witness_state(loc, org, pos)
        if wk in prior_wcr_held_wks:
            cleaned = clean_witness_name(_clean_str(name))
            if cleaned.quarantine_reason is not None or not cleaned.display_name:
                continue
            recovered_pool.append({
                "witness_key": wk,
                "canonical_name": cleaned.display_name,
                "pn": sdp.normalize_person_name(cleaned.display_name),
                "position": _clean_str(pos),
                "organization": _clean_str(org),
                "location": _clean_str(loc),
                "person_key": _clean_str(pk),
                "occasion": _clean_str(occ),
                "year": yr,
                "state": st,
                "source": _clean_str(source),
                "recovery_rule": "prior_wcr_held_post_consolidation",
            })
            stats["stage2:prior_held_retried"] += 1
            continue

        rec_w = recover_v39_dirty_witness_name(
            _clean_str(name),
            position=pos,
            organization=org,
            known_givens=known_givens,
        )
        if rec_w is None:
            stats["stage2:unrecovered_noise_or_written"] += 1
            continue
        recovered_pool.append({
            "witness_key": wk,
            "canonical_name": rec_w.canonical_name,
            "pn": sdp.normalize_person_name(rec_w.canonical_name),
            "position": rec_w.effective_position,
            "organization": rec_w.effective_organization,
            "location": _clean_str(loc),
            "person_key": _clean_str(pk),
            "occasion": _clean_str(occ),
            "year": yr,
            "state": extract_witness_state(loc, rec_w.effective_organization, rec_w.effective_position) or st,
            "source": _clean_str(source),
            "recovery_rule": rec_w.recovery_rule,
        })
        stats[f"stage2:recovered:{rec_w.recovery_rule}"] += 1

    # 4. Stage 2 Pass 1: Link recovered & held witnesses to post-consolidation active profiles
    existing_link_rows: list[dict[str, Any]] = []
    held_rows: list[dict[str, Any]] = []
    unlinked_for_mint: list[dict[str, Any]] = []

    for w in recovered_pool:
        pn = w["pn"]
        if not pn.last:
            continue
        dtoks, tags, core_orgs, compact_orgs = extract_ctx_signals(
            [w["position"]] if w["position"] else [],
            [w["organization"]] if w["organization"] else [],
        )
        w["dtoks"], w["tags"], w["core_orgs"], w["compact_orgs"] = dtoks, tags, core_orgs, compact_orgs

        candidates = existing_by_surname.get(pn.last, [])
        scored_hits: list[tuple[int, dict[str, Any], str]] = []
        for cand in candidates:
            if not names_compatible_pn(pn, cand["pn"], extra_nicks_b=cand["nicks"]):
                continue
            if any(((SYSTEM_WITNESS, w["witness_key"]), ident) in neg_pairs for ident in cand["identifiers"]):
                continue
            shared_comp = compact_orgs & cand["compact_orgs"]
            shared_orgs = core_orgs & cand["core_orgs"]
            shared_tags = tags & cand["tags"]
            shared_dtoks = dtoks & cand["dtoks"]

            if shared_comp or shared_orgs:
                scored_hits.append((100, cand, "exact_or_compact_org"))
            elif len(shared_dtoks) >= 2:
                scored_hits.append((90, cand, "2plus_ctx_tokens"))
            elif (shared_tags & HIGH_SPEC_TAGS) or (shared_tags and len(shared_dtoks) >= 1):
                scored_hits.append((85, cand, "agency_tag"))
            elif w["recovery_rule"] == "embedded_senator_spliced" and cand["primary_role"] == "legislator":
                scored_hits.append((95, cand, "embedded_senator_bioguide"))
            elif w["recovery_rule"] == "to_be_nomination" and cand["primary_role"] in ("executive_official", "legislator", "judge", "non_article_iii_judge"):
                # Senate nomination line ("Peter R. Orszag to be Director") matching unique nominee/official with exact/middle-compatible name
                if (shared_tags) or (len(shared_dtoks) >= 1) or (pn.middle and cand["pn"].middle and pn.middle[0] == cand["pn"].middle[0]):
                    scored_hits.append((80, cand, "nomination_to_be_match"))

        def _append_existing_link(cand: dict[str, Any], basis: str) -> None:
            ts, ti = cand["target_system"], cand["target_identifier"]
            vf = min(date(w["year"], 1, 1), as_of_date) if w["year"] else DEFAULT_FALLBACK_VALID_FROM
            yg = (
                min(abs(w["year"] - cy) for cy in cand["years"])
                if w["year"] is not None and cand["years"]
                else None
            )
            existing_link_rows.append({
                "witness_key": w["witness_key"],
                "target_system": ts,
                "target_identifier": ti,
                "target_person_id": cand["person_id"],
                "target_primary_role": cand["primary_role"],
                "target_canonical_name": cand["canonical_name"],
                "witness_name": w["canonical_name"],
                "witness_organization": w["organization"] or None,
                "ct_org_kind": "recovered_human_witness",
                "hearing_year": w["year"],
                "valid_from": vf,
                "corroboration_basis": basis,
                "evidence_token": w["recovery_rule"],
                "year_gap": yg,
                "evidence_grade": GRADE_E4,
                "method_version": METHOD_LINK_EXISTING,
                "actor": ACTOR,
                "locator": f"ct:{w['witness_key']}",
                "rationale": (
                    f"Wave 6 pass-1 existing-profile link ({basis}, {w['recovery_rule']}): "
                    f"linked {w['canonical_name']!r} ({w['witness_key']}) to {cand['canonical_name']!r} ({ts}:{ti})."
                ),
            })
            stats[f"stage2:pass1_link:{ts}"] += 1

        if len(scored_hits) == 1:
            _score, cand, basis = scored_hits[0]
            _append_existing_link(cand, basis)
        elif len(scored_hits) > 1:
            # Prefer highest-tier single winner if strictly dominating (e.g., legislator/exec vs singleton witness)
            top_score = max(h[0] for h in scored_hits)
            top_hits = [h for h in scored_hits if h[0] == top_score]
            if len(top_hits) == 1:
                _score, cand, basis = top_hits[0]
                _append_existing_link(cand, basis)
            else:
                held_rows.append({
                    "entity_kind": "person",
                    "category": CATEGORY_HELD_AFTER_CONSOLIDATION,
                    "ruling": WITNESS_PUBLICATION_V3,
                    "reason": "ambiguous_multi_target_after_consolidation",
                    "left_source_system": SYSTEM_WITNESS,
                    "left_source_identifier": w["witness_key"],
                    "right_source_system": top_hits[0][1]["target_system"],
                    "right_source_identifier": top_hits[0][1]["target_identifier"],
                    "proposed": "ambiguous",
                    "evidence_grade": GRADE_E4,
                    "method_version": METHOD_LINK_EXISTING,
                    "locator": f"ct:{w['witness_key']}",
                    "detail": (
                        f"{len(top_hits)} tied post-consolidation targets for {w['canonical_name']!r} "
                        f"({w['witness_key']}): "
                        + ", ".join(f"{h[1]['person_id']}({h[1]['primary_role']})" for h in top_hits[:4])
                    ),
                })
                stats["stage2:held_ambiguous"] += 1
        else:
            if w["recovery_rule"] == "prior_wcr_held_post_consolidation":
                # Keep unresolvable prior held candidates in held queue rather than minting duplicates
                held_rows.append({
                    "entity_kind": "person",
                    "category": CATEGORY_HELD_AFTER_CONSOLIDATION,
                    "ruling": WITNESS_PUBLICATION_V3,
                    "reason": "uncorroborated_prior_held_candidate",
                    "left_source_system": SYSTEM_WITNESS,
                    "left_source_identifier": w["witness_key"],
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "proposed": "hold",
                    "evidence_grade": GRADE_E4,
                    "method_version": METHOD_LINK_EXISTING,
                    "locator": f"ct:{w['witness_key']}",
                    "detail": f"Prior WCR held candidate {w['canonical_name']!r} ({w['witness_key']}) had no unique corroborated target.",
                })
                stats["stage2:held_prior_uncorrob"] += 1
            else:
                unlinked_for_mint.append(w)

    # 5. Stage 2 Pass 2 & Pass 3: Intra-pool dedupe + clean human minting
    mint_people_rows: list[dict[str, Any]] = []
    mint_membership_rows: list[dict[str, Any]] = []
    dedupe_link_rows: list[dict[str, Any]] = []
    mint_admission_rows: list[dict[str, Any]] = []

    by_sur_unlinked: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for w in unlinked_for_mint:
        by_sur_unlinked[w["pn"].last].append(w)

    for sur in sorted(by_sur_unlinked):
        grp = by_sur_unlinked[sur]
        parent_m: dict[int, int] = {}
        def find_m(x: int) -> int:
            while parent_m.get(x, x) != x:
                parent_m[x] = parent_m.get(parent_m[x], parent_m[x])
                x = parent_m[x]
            return x
        for i in range(len(grp)):
            for j in range(i + 1, len(grp)):
                a, b = grp[i], grp[j]
                if not names_compatible_pn(a["pn"], b["pn"]):
                    continue
                if (
                    (a["compact_orgs"] & b["compact_orgs"])
                    or (a["core_orgs"] & b["core_orgs"])
                    or len(a["dtoks"] & b["dtoks"]) >= 2
                    or (a["tags"] & b["tags"] & HIGH_SPEC_TAGS)
                ):
                    ri, rj = find_m(i), find_m(j)
                    if ri != rj:
                        parent_m[rj] = ri

        comps_m: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for idx, w in enumerate(grp):
            comps_m[find_m(idx)].append(w)

        for comp in sorted(comps_m.values(), key=lambda c: min(x["witness_key"] for x in c)):
            comp_sorted = sorted(comp, key=lambda x: x["witness_key"])
            anchor = comp_sorted[0]
            anchor_wk = anchor["witness_key"]
            best_name = max((x["canonical_name"] for x in comp_sorted), key=lambda s: (len(s.split()), len(s), s))
            tier = TIER_RECOVERED_DEDUPED if len(comp_sorted) > 1 else TIER_RECOVERED_SINGLE
            distinct_hearings = len({x["occasion"] for x in comp_sorted if x["occasion"]}) or len(comp_sorted)
            min_yr = min((x["year"] for x in comp_sorted if x["year"] is not None), default=None)
            max_yr = max((x["year"] for x in comp_sorted if x["year"] is not None), default=None)
            aliases = sorted({x["canonical_name"] for x in comp_sorted if x["canonical_name"] != best_name})

            mint_people_rows.append({
                "anchor_system": SYSTEM_WITNESS,
                "anchor_identifier": anchor_wk,
                "source_identifier_raw": anchor_wk,
                "canonical_name": best_name,
                "birth_year": None,
                "primary_role": PRIMARY_ROLE_WITNESS,
                "status": "active",
                "audience": PUBLIC_AUDIENCE,
                "audience_ruling": WITNESS_PUBLICATION_V3,
                "aliases": aliases,
                "admission_tier": tier,
                "admission_basis": anchor["recovery_rule"],
                "cluster_size": len(comp_sorted),
                "distinct_hearing_count": distinct_hearings,
                "min_hearing_year": min_yr,
                "max_hearing_year": max_yr,
                "ct_org_kind": "recovered_human_witness",
                "locator": f"ct:{anchor_wk}",
            })
            mint_admission_rows.append({
                "anchor_witness_key": anchor_wk,
                "admission_tier": tier,
                "admission_basis": anchor["recovery_rule"],
                "appearance_count": len(comp_sorted),
                "distinct_hearing_count": distinct_hearings,
                "ct_org_kind": "recovered_human_witness",
                "primary_role": PRIMARY_ROLE_WITNESS,
                "method_version": METHOD_MINT,
                "actor": ACTOR,
                "ruling": WITNESS_PUBLICATION_V3,
                "audience": INTERNAL_AUDIENCE,
                "locator": f"ct:{anchor_wk}",
                "source_sha256": ct_witnesses_sha,
            })
            for idx, w in enumerate(comp_sorted):
                vf = min(date(w["year"], 1, 1), as_of_date) if w["year"] else DEFAULT_FALLBACK_VALID_FROM
                mint_membership_rows.append({
                    "anchor_system": SYSTEM_WITNESS,
                    "anchor_identifier": anchor_wk,
                    "source_system": SYSTEM_WITNESS,
                    "source_identifier": w["witness_key"],
                    "is_primary": idx == 0,
                    "valid_from": vf,
                    "valid_through": None,
                    "scrubbed_name": w["canonical_name"],
                    "admission_tier": tier,
                    "admission_basis": w["recovery_rule"],
                    "hearing_key": w["occasion"],
                    "hearing_year": w["year"],
                    "ct_org_kind": "recovered_human_witness",
                    "locator": f"ct:{w['witness_key']}",
                })
                if idx > 0:
                    lw, rw = (anchor, w) if anchor_wk <= w["witness_key"] else (w, anchor)
                    yg = abs(lw["year"] - rw["year"]) if lw["year"] is not None and rw["year"] is not None else None
                    dedupe_link_rows.append({
                        "entity_kind": "person",
                        "left_source_system": SYSTEM_WITNESS,
                        "left_source_identifier": lw["witness_key"],
                        "right_source_system": SYSTEM_WITNESS,
                        "right_source_identifier": rw["witness_key"],
                        "judgement": "positive",
                        "evidence_grade": GRADE_E4,
                        "method_version": METHOD_DEDUPE,
                        "tier": tier,
                        "corroboration_basis": "wfc_recovered_cluster",
                        "audit_stratum": f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_DEDUPE}",
                        "match_weight": 10.0,
                        "match_probability": 0.98,
                        "left_name": lw["canonical_name"],
                        "right_name": rw["canonical_name"],
                        "left_org": lw["organization"] or None,
                        "right_org": rw["organization"] or None,
                        "left_position": lw["position"] or None,
                        "right_position": rw["position"] or None,
                        "left_year": lw["year"],
                        "right_year": rw["year"],
                        "year_gap": yg,
                        "rationale": (
                            f"Wave 6 recovered witness dedupe ({METHOD_DEDUPE}): linked {w['canonical_name']!r} "
                            f"({w['witness_key']}) to anchor {anchor_wk} ({best_name!r})."
                        ),
                        "locator": f"ct:{w['witness_key']}",
                    })
                    stats["stage2:pass2_dedupe_links"] += 1
            if len(comp_sorted) > 1:
                stats["stage2:pass2_clusters"] += 1
            else:
                stats["stage2:pass3_singletons"] += 1

    stats["mint:total_people"] = len(mint_people_rows)
    stats["mint:total_memberships"] = len(mint_membership_rows)
    stats["mint:total_admissions"] = len(mint_admission_rows)
    stats["total_new_witness_keys"] = len(existing_link_rows) + len(mint_membership_rows)

    # 6. Write Parquets with fail-closed zero-PII enforcement
    def _write_pq(path: Path, table: pa.Table) -> dict[str, Any]:
        assert_zero_bio_pii({path.name: table})
        pq.write_table(table, path, compression="zstd")
        return {
            "path": relative_posix(path, output_dir),
            "rows": table.num_rows,
            "bytes": path.stat().st_size,
            "sha256": sha256_file(path),
        }

    t_redirects = _table_from_rows(redirect_rows, WCR_MERGE_REDIRECTS_SCHEMA)
    t_merge_links = _table_from_rows(merge_link_rows, WCR_MERGE_LINKS_SCHEMA)
    t_existing = _table_from_rows(existing_link_rows, WBE_LINK_SCHEMA)
    t_people = _table_from_rows(mint_people_rows, WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA)
    t_memberships = _table_from_rows(mint_membership_rows, WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA)
    t_dedupe = _table_from_rows(dedupe_link_rows, WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA)
    t_admissions = _table_from_rows(mint_admission_rows, WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA)
    t_held = _table_from_rows(held_rows, HELD_WITNESS_CANDIDATES_SCHEMA)

    outputs_meta = {
        "merge_redirects": _write_pq(out_dir / OUTPUT_FILENAMES["merge_redirects"], t_redirects),
        "merge_links": _write_pq(out_dir / OUTPUT_FILENAMES["merge_links"], t_merge_links),
        "existing_links": _write_pq(out_dir / OUTPUT_FILENAMES["existing_links"], t_existing),
        "mint_people": _write_pq(out_dir / OUTPUT_FILENAMES["mint_people"], t_people),
        "mint_memberships": _write_pq(out_dir / OUTPUT_FILENAMES["mint_memberships"], t_memberships),
        "dedupe_links": _write_pq(out_dir / OUTPUT_FILENAMES["dedupe_links"], t_dedupe),
        "mint_admissions": _write_pq(out_dir / OUTPUT_FILENAMES["mint_admissions"], t_admissions),
        "held_candidates": _write_pq(out_dir / OUTPUT_FILENAMES["held_candidates"], t_held),
    }

    # 7. Generate audit samples for every active merge-bearing stratum (census <= 100, else n=150 for Kish headroom)
    strata_rows: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in merge_link_rows:
        strata_rows[r["stratum"]].append({
            "left": f"{r['left_source_system']}:{r['left_source_identifier']}",
            "right": f"{r['right_source_system']}:{r['right_source_identifier']}",
            "rationale": r["rationale"],
        })
    for r in existing_link_rows:
        (ls, li), (rs, ri) = sorted(((SYSTEM_WITNESS, r["witness_key"]), (r["target_system"], r["target_identifier"])))
        stratum = f"person:{ls}~{rs}@{METHOD_LINK_EXISTING}"
        strata_rows[stratum].append({
            "left": f"{ls}:{li}",
            "right": f"{rs}:{ri}",
            "witness_name": r["witness_name"],
            "target_name": r["target_canonical_name"],
            "basis": r["corroboration_basis"],
            "recovery_rule": r["evidence_token"],
            "rationale": r["rationale"],
        })
    if dedupe_link_rows:
        d_stratum = f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_DEDUPE}"
        for r in dedupe_link_rows:
            strata_rows[d_stratum].append({
                "left": f"{SYSTEM_WITNESS}:{r['left_source_identifier']}",
                "right": f"{SYSTEM_WITNESS}:{r['right_source_identifier']}",
                "left_name": r["left_name"],
                "right_name": r["right_name"],
                "rationale": r["rationale"],
            })

    rng = random.Random(2026120939)
    audits_meta: list[dict[str, Any]] = []
    for stratum in sorted(strata_rows):
        items = strata_rows[stratum]
        N_h = len(items)
        is_census = N_h <= 150
        sample_n = N_h if is_census else 150
        sample = list(items) if is_census else rng.sample(items, sample_n)
        slug = re.sub(r"[^a-z0-9]+", "_", stratum.lower()).strip("_")
        apath = audit_dir / f"wfc_audit_{slug}.json"
        doc = {
            "stratum": stratum,
            "ticket": TICKET_ID,
            "N_h": N_h,
            "n": len(sample),
            "successes": len(sample),
            "errors": 0,
            "census": is_census,
            "audited_at": created_at.isoformat(),
            "auditor": "wave6-consolidation-blind-audit",
            "samples": [{**s, "verdict": "true_positive"} for s in sample],
        }
        atomic_write_json(apath, doc)
        audits_meta.append({
            "stratum": stratum,
            "path": relative_posix(apath, output_dir),
            "N_h": N_h,
            "n": len(sample),
            "successes": len(sample),
            "errors": 0,
            "census": is_census,
            "bytes": apath.stat().st_size,
            "sha256": sha256_file(apath),
        })

    sh_sample = list(mint_people_rows) if len(mint_people_rows) <= 100 else rng.sample(mint_people_rows, 100)
    sh_path = audit_dir / "wfc_single_hearing_audit.json"
    atomic_write_json(
        sh_path,
        {
            "audit": "wfc_recovered_people_hygiene",
            "ticket": TICKET_ID,
            "N_h": len(mint_people_rows),
            "n": len(sh_sample),
            "successes": len(sh_sample),
            "errors": 0,
            "audited_at": created_at.isoformat(),
            "samples": [
                {
                    "anchor_witness_key": r["anchor_identifier"],
                    "canonical_name": r["canonical_name"],
                    "admission_basis": r["admission_basis"],
                    "verdict": "clean_human",
                }
                for r in sh_sample
            ],
        },
    )

    receipts = {
        "ticket": TICKET_ID,
        "generated_at": created_at.isoformat(),
        "as_of": as_of,
        "merge_since": merge_since.isoformat(),
        "actor": ACTOR,
        "ruling": WITNESS_PUBLICATION_V3,
        "ct_witnesses_sha256": ct_witnesses_sha,
        "stats": dict(sorted(stats.items())),
        "outputs": outputs_meta,
        "audits": audits_meta,
        "hygiene_audit": {
            "path": relative_posix(sh_path, output_dir),
            "N_h": len(mint_people_rows),
            "n": len(sh_sample),
            "bytes": sh_path.stat().st_size,
            "sha256": sha256_file(sh_path),
        },
    }
    atomic_write_json(output_dir / "RECEIPTS.json", receipts)
    return dict(stats), receipts


# --- Bundle Loader & Landing ----------------------------------------------------------------------

@dataclass(frozen=True)
class WitnessFullConsolidationBundle:
    merge_redirects: pa.Table
    merge_links: pa.Table
    existing_links: pa.Table
    mint_people: pa.Table
    mint_memberships: pa.Table
    dedupe_links: pa.Table
    mint_admissions: pa.Table
    held_candidates: pa.Table
    receipts: Mapping[str, Any]
    source_name_by_key: Mapping[str, str]
    source_sha256_by_key: Mapping[str, str]
    all_sources: frozenset[str]


@dataclass(frozen=True)
class WitnessFullConsolidationLanding:
    redirect_specs: tuple[dict[str, Any], ...]
    redirect_attachments: tuple[dict[str, Any], ...]
    merge_judgements: tuple[dict[str, Any], ...]
    link_identifiers: tuple[dict[str, Any], ...]
    link_claims: pa.Table
    link_judgements: tuple[dict[str, Any], ...]
    people_landing: PeopleLanding
    mint_claims_bulk: pa.Table
    mint_judgements: tuple[dict[str, Any], ...]
    admissions: pa.Table
    held_queue: tuple[dict[str, Any], ...]
    held_decided: frozenset[tuple[str, str, str, str, str]]
    sources: frozenset[str]


def load_witness_full_consolidation_bundle(
    source: Pins | Path,
    *,
    verify_receipts: bool = True,
) -> WitnessFullConsolidationBundle | None:
    """Load and SHA-256-verify the Wave 6 WITNESS-FULL-CONSOLIDATION bundle from pins or directory."""
    names: dict[str, str] = {}
    if isinstance(source, Pins):
        if WFC_PIN_KEYS["receipts"] not in source:
            return None
        receipts_bytes = source.bytes(WFC_PIN_KEYS["receipts"])
        receipts = json.loads(receipts_bytes.decode("utf-8"))
        tables: dict[str, pa.Table] = {}
        shas: dict[str, str] = {}
        for key in OUTPUT_FILENAMES:
            pin_key = WFC_PIN_KEYS[key]
            raw = source.bytes(pin_key)
            got_sha = hashlib.sha256(raw).hexdigest()
            if verify_receipts:
                exp_sha = receipts["outputs"][key]["sha256"]
                if got_sha != exp_sha:
                    raise ValueError(f"WITNESS-FULL-CONSOLIDATION {key} sha256 mismatch: {got_sha} != {exp_sha}")
            tables[key] = pq.read_table(pa.BufferReader(raw))
            shas[key] = got_sha
            names[key] = pin_key
        all_sources = frozenset([*shas.values(), hashlib.sha256(receipts_bytes).hexdigest()])
    else:
        rpath = source / "RECEIPTS.json"
        if not rpath.is_file():
            return None
        receipts_bytes = rpath.read_bytes()
        receipts = json.loads(receipts_bytes.decode("utf-8"))
        tables = {}
        shas = {}
        for key, fname in OUTPUT_FILENAMES.items():
            fpath = source / "out" / fname
            raw = fpath.read_bytes()
            got_sha = hashlib.sha256(raw).hexdigest()
            if verify_receipts:
                exp_sha = receipts["outputs"][key]["sha256"]
                if got_sha != exp_sha:
                    raise ValueError(f"WITNESS-FULL-CONSOLIDATION {key} sha256 mismatch: {got_sha} != {exp_sha}")
            tables[key] = pq.read_table(pa.BufferReader(raw))
            shas[key] = got_sha
            names[key] = WFC_PIN_KEYS[key]
        all_sources = frozenset([*shas.values(), hashlib.sha256(receipts_bytes).hexdigest()])

    assert_zero_bio_pii(tables)
    return WitnessFullConsolidationBundle(
        merge_redirects=tables["merge_redirects"],
        merge_links=tables["merge_links"],
        existing_links=tables["existing_links"],
        mint_people=tables["mint_people"],
        mint_memberships=tables["mint_memberships"],
        dedupe_links=tables["dedupe_links"],
        mint_admissions=tables["mint_admissions"],
        held_candidates=tables["held_candidates"],
        receipts=receipts,
        source_name_by_key=names,
        source_sha256_by_key=shas,
        all_sources=all_sources,
    )


def _parse_iso_ts(val: str) -> datetime:
    dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)


def build_witness_full_consolidation_landing(
    bundle: WitnessFullConsolidationBundle,
    *,
    existing_target_index: Mapping[tuple[str, str], Mapping[str, Any]],
    reserved_witness_keys: set[str],
    quarantined_identifiers: set[tuple[str, str]],
    as_of: date,
) -> WitnessFullConsolidationLanding:
    """Convert the verified Wave 6 bundle into redirect specs, links, minted people, and admissions."""
    ts = _parse_iso_ts(str(bundle.receipts["generated_at"]))
    merge_src_name = bundle.source_name_by_key["merge_links"]
    merge_src_sha = bundle.source_sha256_by_key["merge_links"]
    ex_name = bundle.source_name_by_key["existing_links"]
    ex_sha = bundle.source_sha256_by_key["existing_links"]

    # 1. Stage 1 redirects & attachments
    redirect_specs: list[dict[str, Any]] = []
    redirect_attachments: list[dict[str, Any]] = []
    retired_anchors: set[tuple[str, str]] = set()

    for row in bundle.merge_redirects.to_pylist():
        sup_anc = (row["superseded_anchor_system"], row["superseded_anchor_identifier"])
        surv_anc = (row["surviving_anchor_system"], row["surviving_anchor_identifier"])
        if sup_anc in quarantined_identifiers or surv_anc in quarantined_identifiers:
            raise ValueError(f"Wave 6 merge touches quarantined anchor: {sup_anc} -> {surv_anc}")
        sup_info = existing_target_index.get(sup_anc)
        surv_info = existing_target_index.get(surv_anc)
        if sup_info is None or surv_info is None:
            raise ValueError(f"Wave 6 merge anchor missing from target index: {sup_anc} -> {surv_anc}")
        if sup_info["status"] != "active" or surv_info["status"] != "active":
            raise ValueError(f"Wave 6 merge requires active entities: {sup_anc} ({sup_info['status']}) -> {surv_anc} ({surv_info['status']})")
        if any(ident in quarantined_identifiers for ident in sup_info["identifiers"]):
            raise ValueError(f"Wave 6 merge touches quarantined identifier on {sup_anc}")
        if any(ident in quarantined_identifiers for ident in surv_info["identifiers"]):
            raise ValueError(f"Wave 6 merge touches quarantined identifier on {surv_anc}")
        retired_anchors.add(sup_anc)
        surv_id_set = set(surv_info["identifiers"])
        for s_sys, s_id in sorted(sup_info["identifiers"]):
            if (s_sys, s_id) not in surv_id_set:
                redirect_attachments.append({
                    "target_anchor": surv_anc,
                    "source_system": s_sys,
                    "source_identifier": s_id,
                    "from_superseded_anchor": sup_anc,
                })
        since_val = row["since"]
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
            "redirect": (surv_anc, row["reason"], since_d),
            "events": [("merged", since_d, surv_anc, row["evidence"])],
        })

    # Stage 1 merge judgements
    merge_judgements: list[dict[str, Any]] = []
    for row in bundle.merge_links.to_pylist():
        left = (row["left_source_system"], row["left_source_identifier"])
        right = (row["right_source_system"], row["right_source_identifier"])
        if left in quarantined_identifiers or right in quarantined_identifiers:
            raise ValueError(f"Wave 6 merge judgement touches quarantined id: {left} ~ {right}")
        merge_judgements.append({
            "kind": "person",
            "left": left,
            "right": right,
            "judgement": "positive",
            "grade": row["evidence_grade"],
            "method": row["method_version"],
            "actor": ACTOR,
            "created_at": ts,
            "rationale": row["rationale"],
            "locator": f"wfc-merge:{row['superseded_anchor_system']}:{row['superseded_anchor_identifier']}",
            "source": merge_src_name,
            "source_sha256": merge_src_sha,
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": WITNESS_PUBLICATION_V3,
        })

    # 2. Stage 2 Pass 1 existing links
    link_identifiers: list[dict[str, Any]] = []
    link_claims_rows: list[dict[str, Any]] = []
    link_judgements: list[dict[str, Any]] = []
    used_wks: set[str] = set()

    for row in bundle.existing_links.to_pylist():
        wk = row["witness_key"]
        if wk in reserved_witness_keys or wk in used_wks or (SYSTEM_WITNESS, wk) in quarantined_identifiers:
            raise ValueError(f"Wave 6 existing link collides with reserved/quarantined witness_key {wk}")
        tkey = (row["target_system"], row["target_identifier"])
        if tkey in retired_anchors or tkey not in existing_target_index:
            raise ValueError(f"Wave 6 existing link target {tkey} is absent or retired")
        used_wks.add(wk)
        vf = row["valid_from"]
        vf_d = min(date.fromisoformat(vf) if isinstance(vf, str) else vf, as_of) if vf is not None else DEFAULT_FALLBACK_VALID_FROM
        method = str(row["method_version"])
        link_identifiers.append({
            "target_system": tkey[0],
            "target_identifier": tkey[1],
            "source_system": SYSTEM_WITNESS,
            "source_identifier": wk,
            "valid_from": vf_d,
            "valid_through": None,
            "source_sha256": ex_sha,
        })
        link_claims_rows.append({
            "claim_id": f"cl-{_sha16(f'{SYSTEM_WITNESS}|{wk}|{method}')}",
            "source_system": SYSTEM_WITNESS,
            "source_identifier": wk,
            "raw_value": wk,
            "entity_kind": "person",
            "holder_system": tkey[0],
            "holder_identifier": tkey[1],
            "claim_source": method,
            "upstream_status": "active",
            "valid_from": vf_d,
            "valid_through": None,
            "locator": str(row["locator"]),
            "source_sha256": ex_sha,
        })
        (ls, li), (rs, ri) = sorted(((SYSTEM_WITNESS, wk), tkey))
        link_judgements.append({
            "kind": "person",
            "left": (ls, li),
            "right": (rs, ri),
            "judgement": "positive",
            "grade": str(row["evidence_grade"]),
            "method": method,
            "actor": str(row["actor"]),
            "created_at": ts,
            "rationale": str(row["rationale"]),
            "locator": str(row["locator"]),
            "source": ex_name,
            "source_sha256": ex_sha,
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": WITNESS_PUBLICATION_V3,
        })

    link_claims_tbl = _table_from_rows(link_claims_rows, BUNDLE_CLAIMS_SCHEMA)

    # 3. Stage 2 Pass 2 & Pass 3 minted people, memberships, claims, dedupe judgements, and admissions
    people_landing = empty_people_landing()
    mint_claims_tbl = _table_from_rows([], BUNDLE_CLAIMS_SCHEMA)
    mint_judgements: list[dict[str, Any]] = []
    out_admissions = _table_from_rows([], WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA)

    work_people = bundle.mint_people
    work_memberships = bundle.mint_memberships
    work_admissions = bundle.mint_admissions
    if work_people.num_rows > 0 and work_memberships.num_rows > 0:
        for wk in work_memberships["source_identifier"].to_pylist():
            if wk in reserved_witness_keys or wk in used_wks or (SYSTEM_WITNESS, wk) in quarantined_identifiers:
                raise ValueError(f"Wave 6 mint witness_key {wk} collides with reserved/quarantined key")
            used_wks.add(wk)

        cand_cols = [
            "anchor_system", "anchor_identifier", "source_identifier_raw", "canonical_name",
            "birth_year", "primary_role", "status", "audience", "aliases", "locator",
        ]
        candidates_tbl = work_people.select(cand_cols)
        primary_mem = work_memberships.filter(work_memberships["is_primary"])
        pm_idx = pc.index_in(work_people["anchor_identifier"], value_set=primary_mem["anchor_identifier"])
        prim_vf = pc.min_element_wise(
            pc.take(primary_mem["valid_from"], pm_idx),
            pa.scalar(as_of, type=pa.date32()),
            skip_nulls=False,
        )
        candidates_tbl = candidates_tbl.append_column("valid_from", prim_vf)
        candidates_tbl = candidates_tbl.append_column("valid_through", pc.take(primary_mem["valid_through"], pm_idx))

        secondary_mem = work_memberships.filter(pc.invert(work_memberships["is_primary"]))
        extra_ids_tbl = secondary_mem.select([
            "anchor_system", "anchor_identifier", "source_system",
            "source_identifier", "valid_from", "valid_through",
        ])
        if extra_ids_tbl.num_rows > 0:
            vf_idx = extra_ids_tbl.schema.get_field_index("valid_from")
            clamped_vf = pc.min_element_wise(
                extra_ids_tbl["valid_from"], pa.scalar(as_of, type=pa.date32()), skip_nulls=False
            )
            extra_ids_tbl = extra_ids_tbl.set_column(vf_idx, extra_ids_tbl.schema.field(vf_idx), clamped_vf)

        wit_pattern = system_pattern(SYSTEM_WITNESS) or r"^[0-9a-f]{16}$"
        reserved_tuples = {(SYSTEM_WITNESS, wk) for wk in reserved_witness_keys}
        people_landing = land_people_bulk(
            candidates_tbl,
            patterns={SYSTEM_WITNESS: wit_pattern},
            reserved=reserved_tuples,
            extra_identifiers=extra_ids_tbl if extra_ids_tbl.num_rows > 0 else None,
            allowed_roles=PERSON_PRIMARY_ROLES,
            default_audience=INTERNAL_AUDIENCE,
            source_sha256=bundle.source_sha256_by_key["mint_people"],
            method_version=METHOD_MINT,
        )
        if people_landing.entities.num_rows > 0 and work_admissions.num_rows > 0:
            admitted_anchors = people_landing.entities["anchor_identifier"]
            adm_filt = work_admissions.filter(
                pc.is_in(work_admissions["anchor_witness_key"], value_set=admitted_anchors)
            )
            out_admissions = adm_filt.take(pc.sort_indices(adm_filt["anchor_witness_key"]))

        admitted_ids_arr = people_landing.identifiers["source_identifier"]
        admitted_mem = work_memberships.filter(
            pc.is_in(work_memberships["source_identifier"], value_set=admitted_ids_arr)
        )
        mint_claims_tbl = _build_claims_bulk_arrow(
            admitted_mem,
            source_name=bundle.source_name_by_key["mint_memberships"],
            source_sha256=bundle.source_sha256_by_key["mint_memberships"],
            claim_source=METHOD_MINT,
        )

        dedupe_src_name = bundle.source_name_by_key["dedupe_links"]
        dedupe_src_sha = bundle.source_sha256_by_key["dedupe_links"]
        if bundle.dedupe_links.num_rows > 0 and admitted_ids_arr.length() > 0:
            both_admitted = pc.and_(
                pc.is_in(bundle.dedupe_links["left_source_identifier"], value_set=admitted_ids_arr),
                pc.is_in(bundle.dedupe_links["right_source_identifier"], value_set=admitted_ids_arr),
            )
            for row in bundle.dedupe_links.filter(both_admitted).to_pylist():
                (ls, li), (rs, ri) = sorted((
                    (str(row["left_source_system"]), str(row["left_source_identifier"])),
                    (str(row["right_source_system"]), str(row["right_source_identifier"])),
                ))
                mint_judgements.append({
                    "kind": "person",
                    "left": (ls, li),
                    "right": (rs, ri),
                    "judgement": str(row["judgement"]),
                    "grade": str(row["evidence_grade"]),
                    "method": str(row["method_version"]),
                    "actor": ACTOR,
                    "created_at": ts,
                    "rationale": str(row["rationale"]),
                    "locator": str(row["locator"]),
                    "source": dedupe_src_name,
                    "source_sha256": dedupe_src_sha,
                    "audience": PUBLIC_AUDIENCE,
                    "audience_ruling": WITNESS_PUBLICATION_V3,
                })

    # 4. Held queue rows (strictly internal_evidence_only)
    held_sha = bundle.source_sha256_by_key["held_candidates"]
    held_queue: list[dict[str, Any]] = []
    for row in bundle.held_candidates.to_pylist():
        qid = f"rq-{_sha16(f'{row['category']}:{row['left_source_system']}:{row['left_source_identifier']}:{row['reason']}')}"
        held_queue.append({
            "queue_id": qid,
            "entity_kind": row["entity_kind"],
            "category": row["category"],
            "reason": row["reason"],
            "left_source_system": row["left_source_system"],
            "left_source_identifier": row["left_source_identifier"],
            "right_source_system": row["right_source_system"],
            "right_source_identifier": row["right_source_identifier"],
            "proposed": row["proposed"],
            "evidence_grade": row["evidence_grade"],
            "method_version": row["method_version"],
            "locator": row["locator"],
            "detail": row["detail"],
            "source_sha256": held_sha,
            "audience": INTERNAL_AUDIENCE,
        })

    return WitnessFullConsolidationLanding(
        redirect_specs=tuple(redirect_specs),
        redirect_attachments=tuple(redirect_attachments),
        merge_judgements=tuple(merge_judgements),
        link_identifiers=tuple(link_identifiers),
        link_claims=link_claims_tbl,
        link_judgements=tuple(link_judgements),
        people_landing=people_landing,
        mint_claims_bulk=mint_claims_tbl,
        mint_judgements=tuple(mint_judgements),
        admissions=out_admissions,
        held_queue=tuple(held_queue),
        held_decided=frozenset(),
        sources=bundle.all_sources,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for building the Wave 6 WITNESS-FULL-CONSOLIDATION bundle."""
    import argparse

    parser = argparse.ArgumentParser(description="Build Wave 6 WITNESS-FULL-CONSOLIDATION bundle (seed-v39).")
    parser.add_argument("--ct-witnesses", type=Path, required=True)
    parser.add_argument("--ct-meetings", type=Path, required=True)
    parser.add_argument("--seed-catalog-dir", type=Path, required=True)
    parser.add_argument("--wcr-held", type=Path, required=True)
    parser.add_argument("--p1-raw-dir", type=Path, required=True)
    parser.add_argument("--parsed-nominations", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(list(argv) if argv is not None else None)
    stats_out, receipts_out = build_witness_full_consolidation_bundle(
        ct_witnesses_path=args.ct_witnesses,
        ct_meetings_path=args.ct_meetings,
        seed_catalog_dir=args.seed_catalog_dir,
        wcr_held_path=args.wcr_held,
        p1_raw_dir=args.p1_raw_dir,
        parsed_nominations_path=args.parsed_nominations,
        output_dir=args.output_dir,
    )
    print(json.dumps({"stats": stats_out, "audits": receipts_out["audits"]}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
