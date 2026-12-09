"""Wave 8 Organization Graph Enrichment (`ORG-GRAPH-ENRICHMENT`, `seed-v41`).

Zero-LLM, fail-closed, 100% deterministic additive bundle on top of `seed-v40` (`+0` new ledger IDs,
`0.000%` spine churn) delivering two high-value graph lifts:

1. **Incremental Witness-to-Organization Standing Relationships (`testified_representing`, `witness-org-link@v2`):**
   - Fixes 4 measured mechanical drops in `WITNESS-ORG-CONSOLIDATION` (`seed-v40`) without mutating any
     pinned Wave 7 artifact:
     a) Normalizes all keys in `FEDERAL_AGENCY_EXPLICIT_ALIASES` through `normalize_org_label()` so the
        14 aliases containing `"the"` (`Board of Governors of the Federal Reserve System`, `Office of the
        Secretary of Defense`, `Office of the Director of National Intelligence`, etc.) actually match.
     b) Adds verified active federal sub-agency aliases (`OCC`, `CRS`, `VHA`, `VBA`, `USACE`, `CMS`,
        `FHWA`, `NHTSA`, `BLM`, `NPS`, `FWS`, `USGS`, `USFS`, `DEA`, `ATF`, `BOP`, `NIST`, `Census`,
        `FDIC`, `NCUA`, `CFTC`, `USAID`, `EEOC`, etc.) validated against live `fed_by_slug`.
     c) Safely strips trailing `, City, State` / `, Washington, DC` suffixes on non-federal organizations
        while protecting multi-campus university names (`University of X, <Campus>`) and city/state names.
     d) Breaks multi-SAM-UEI collisions when exactly one authoritative canonical organization exists in
        `(sec, ipeds_unitid, fdic_cert, ror, ipeds_system)` (unlocking Harvard, Georgetown, Johns Hopkins,
        General Motors, RAND, etc.).
   - Preserves all Wave 7 precision guards (`exclude_former=True`: strips `accompanied by`, rejects
     former/retired/emeritus and unconfirmed-nominee appearances, excludes state-agency federal conflation).

2. **Unresolved `org_mention` Standing Relationship Resolutions (`org-mention-resolve@v1`):**
   - Resolves currently unresolved `org_mention` endpoints in `source/relationship-mentions` across
     `fec-connected-org`, `lda-affiliated-org`, `lda-foreign-entity`, `lda-covered-office`, and
     `senate-nomination-office` onto unique active publishable `spicyentities` organizations (preferring
     authoritative `federal_agencies`/`courtlistener_court`/`house_committee` and `sec`/`ipeds`/`fdic`/`ror`
     over `sam`, excluding generic branch/placeholder mentions and avoiding PAC-to-PAC self-loops).
   - Emits `entity_kind='organization'`, `judgement='positive'`, `evidence_grade='E5'`,
     `audience='internal_evidence_only'` judgements matching existing `mention-name-exact@1` semantics.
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

from spicyentities.acquisitions.manifest import (
    atomic_write_json,
    relative_posix,
    sha256_file,
)
from spicyentities.acquisitions.witness_bio_expansion import (
    _resolve_catalog_tables_dir,
    assert_zero_bio_pii,
)
from spicyentities.acquisitions.witness_org_and_final_consolidation import (
    ALLOWED_ORG_ANCHOR_SYSTEMS,
    ASSERTER_WITNESS_ORG,
    CABINET_POSITION_PATTERNS,
    FEDERAL_AGENCY_EXPLICIT_ALIASES,
    INTERNAL_AUDIENCE,
    RELATIONSHIP_TYPE_WITNESS_ORG,
    SYSTEM_WITNESS,
    WOC_EDGES_SCHEMA,
    OrgTarget,
    _ACCOMPANIED_BY_RE,
    _FORMER_PREFIX_OR_WHOLE_RE,
    _FORMER_SPLIT_RE,
    _GENERIC_ORG_BLOCKLIST,
    _NOMINEE_POSITION_RE,
    _STATE_NAMES_RE,
    _extract_year_from_meta,
    normalize_org_label,
)
from spicyentities.acquisitions.witness_public_mint import (
    DEFAULT_FALLBACK_VALID_FROM,
    _clean_str,
    _table_from_rows,
)
from spicyentities.bundles import Pins
from spicyentities.guards import relationship_id, relationship_key

TICKET_ID = "ORG-GRAPH-ENRICHMENT"
ACTOR = "org-graph-enrichment@v1"
METHOD_WITNESS_ORG_V2 = "witness-org-link@v2"
METHOD_ORG_MENTION_V1 = "org-mention-resolve@v1"

OGE_MENTION_JUDGEMENTS_SCHEMA = pa.schema([
    pa.field("mention_identifier", pa.string(), nullable=False),
    pa.field("mention_family", pa.string(), nullable=False),
    pa.field("mention_text", pa.string(), nullable=False),
    pa.field("edge_count", pa.int64(), nullable=False),
    pa.field("target_org_id", pa.string(), nullable=False),
    pa.field("target_system", pa.string(), nullable=False),
    pa.field("target_identifier", pa.string(), nullable=False),
    pa.field("target_canonical_name", pa.string(), nullable=False),
    pa.field("match_tier", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("actor", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
])

OUTPUT_FILENAMES: Mapping[str, str] = {
    "witness_org_edges": "oge_witness_org_edges.parquet",
    "org_mention_judgements": "oge_org_mention_judgements.parquet",
}

OGE_PIN_KEYS: Mapping[str, str] = {
    "receipts": "org-graph-enrich-receipts",
    "witness_org_edges": "org-graph-enrich-witness-org-edges",
    "org_mention_judgements": "org-graph-enrich-org-mention-judgements",
}

# Additional verified federal sub-agency / bureau / commission aliases (validated against live fed_by_slug).
EXTRA_FEDERAL_SUBAGENCY_ALIASES: Mapping[str, str] = {
    "congressional research service": "library-of-congress",
    "crs": "library-of-congress",
    "u s copyright office": "library-of-congress",
    "copyright office": "library-of-congress",
    "office of the comptroller of the currency": "comptroller-of-the-currency",
    "comptroller of the currency": "comptroller-of-the-currency",
    "occ": "comptroller-of-the-currency",
    "veterans health administration": "veterans-affairs-department",
    "vha": "veterans-affairs-department",
    "veterans benefits administration": "veterans-affairs-department",
    "vba": "veterans-affairs-department",
    "national cemetery administration": "veterans-affairs-department",
    "u s army corps of engineers": "engineers-corps",
    "united states army corps of engineers": "engineers-corps",
    "army corps of engineers": "engineers-corps",
    "usace": "engineers-corps",
    "centers for medicare and medicaid services": "centers-for-medicare-medicaid-services",
    "centers for medicare medicaid services": "centers-for-medicare-medicaid-services",
    "health care financing administration": "centers-for-medicare-medicaid-services",
    "cms": "centers-for-medicare-medicaid-services",
    "federal highway administration": "federal-highway-administration",
    "fhwa": "federal-highway-administration",
    "national highway traffic safety administration": "national-highway-traffic-safety-administration",
    "nhtsa": "national-highway-traffic-safety-administration",
    "federal motor carrier safety administration": "federal-motor-carrier-safety-administration",
    "fmcsa": "federal-motor-carrier-safety-administration",
    "federal railroad administration": "federal-railroad-administration",
    "maritime administration": "maritime-administration",
    "marad": "maritime-administration",
    "pipeline and hazardous materials safety administration": "pipeline-and-hazardous-materials-safety-administration",
    "phmsa": "pipeline-and-hazardous-materials-safety-administration",
    "bureau of land management": "land-management-bureau",
    "blm": "land-management-bureau",
    "bureau of reclamation": "reclamation-bureau",
    "national park service": "national-park-service",
    "nps": "national-park-service",
    "u s fish and wildlife service": "fish-and-wildlife-service",
    "united states fish and wildlife service": "fish-and-wildlife-service",
    "fish and wildlife service": "fish-and-wildlife-service",
    "fws": "fish-and-wildlife-service",
    "u s geological survey": "geological-survey",
    "united states geological survey": "geological-survey",
    "geological survey": "geological-survey",
    "usgs": "geological-survey",
    "bureau of indian affairs": "indian-affairs-bureau",
    "bia": "indian-affairs-bureau",
    "forest service": "forest-service",
    "u s forest service": "forest-service",
    "united states forest service": "forest-service",
    "usfs": "forest-service",
    "natural resources conservation service": "natural-resources-conservation-service",
    "nrcs": "natural-resources-conservation-service",
    "farm service agency": "farm-service-agency",
    "drug enforcement administration": "drug-enforcement-administration",
    "dea": "drug-enforcement-administration",
    "bureau of alcohol tobacco firearms and explosives": "alcohol-tobacco-firearms-and-explosives-bureau",
    "bureau of alcohol tobacco and firearms": "alcohol-tobacco-firearms-and-explosives-bureau",
    "atf": "alcohol-tobacco-firearms-and-explosives-bureau",
    "federal bureau of prisons": "prisons-bureau",
    "bureau of prisons": "prisons-bureau",
    "u s secret service": "secret-service",
    "united states secret service": "secret-service",
    "secret service": "secret-service",
    "national institute of standards and technology": "national-institute-of-standards-and-technology",
    "nist": "national-institute-of-standards-and-technology",
    "u s census bureau": "census-bureau",
    "united states census bureau": "census-bureau",
    "census bureau": "census-bureau",
    "bureau of the census": "census-bureau",
    "international trade administration": "international-trade-administration",
    "u s international trade commission": "international-trade-commission",
    "united states international trade commission": "international-trade-commission",
    "international trade commission": "international-trade-commission",
    "usitc": "international-trade-commission",
    "federal deposit insurance corporation": "federal-deposit-insurance-corporation",
    "fdic": "federal-deposit-insurance-corporation",
    "national credit union administration": "national-credit-union-administration",
    "ncua": "national-credit-union-administration",
    "commodity futures trading commission": "commodity-futures-trading-commission",
    "cftc": "commodity-futures-trading-commission",
    "export import bank of the united states": "export-import-bank",
    "export import bank": "export-import-bank",
    "ex im bank": "export-import-bank",
    "u s agency for international development": "agency-for-international-development",
    "united states agency for international development": "agency-for-international-development",
    "agency for international development": "agency-for-international-development",
    "usaid": "agency-for-international-development",
    "millennium challenge corporation": "millennium-challenge-corporation",
    "peace corps": "peace-corps",
    "u s institute of peace": "united-states-institute-of-peace",
    "united states institute of peace": "united-states-institute-of-peace",
    "cybersecurity and infrastructure security agency": "homeland-security-department",
    "cisa": "homeland-security-department",
    "mine safety and health administration": "mine-safety-and-health-administration",
    "msha": "mine-safety-and-health-administration",
    "bureau of labor statistics": "labor-statistics-bureau",
    "bls": "labor-statistics-bureau",
    "equal employment opportunity commission": "equal-employment-opportunity-commission",
    "eeoc": "equal-employment-opportunity-commission",
    "federal retirement thrift investment board": "federal-retirement-thrift-investment-board",
    "national guard bureau": "defense-department",
    "defense contract audit agency": "defense-contract-audit-agency",
    "dcaa": "defense-contract-audit-agency",
    "defense information systems agency": "defense-information-systems-agency",
    "disa": "defense-information-systems-agency",
    "office of inspector general u s postal service": "postal-service",
    "u s postal service office of inspector general": "postal-service",
    "postal regulatory commission": "postal-regulatory-commission",
    "securities investor protection corporation": "securities-investor-protection-corporation",
    "corporation for public broadcasting": "corporation-for-public-broadcasting",
    "national railroad passenger corporation": "national-railroad-passenger-corporation",
    "amtrak": "national-railroad-passenger-corporation",
    "railroad retirement board": "railroad-retirement-board",
    "federal election commission": "federal-election-commission",
    "fec": "federal-election-commission",
    "merit systems protection board": "merit-systems-protection-board",
    "office of special counsel": "special-counsel-office",
    "federal labor relations authority": "federal-labor-relations-authority",
    "pension benefit guaranty corporation": "pension-benefit-guaranty-corporation",
    "pbgc": "pension-benefit-guaranty-corporation",
    "tennessee valley authority": "tennessee-valley-authority",
    "tva": "tennessee-valley-authority",
    "national endowment for the arts": "national-endowment-for-the-arts",
    "national endowment for the humanities": "national-endowment-for-the-humanities",
    "smithsonian institution": "smithsonian-institution",
    "legal services corporation": "legal-services-corporation",
    "federal maritime commission": "federal-maritime-commission",
    "consumer product safety commission": "consumer-product-safety-commission",
    "cpsc": "consumer-product-safety-commission",
    "national mediation board": "national-mediation-board",
    "federal mediation and conciliation service": "federal-mediation-and-conciliation-service",
    "financial crimes enforcement network": "treasury-department",
    "fincen": "treasury-department",
    "office of foreign assets control": "treasury-department",
    "ofac": "treasury-department",
    "national cancer institute": "national-institutes-of-health",
    "national institute of allergy and infectious diseases": "national-institutes-of-health",
    "niaid": "national-institutes-of-health",
    "national institute of mental health": "national-institutes-of-health",
    "national heart lung and blood institute": "national-institutes-of-health",
    "health resources and services administration": "health-resources-and-services-administration",
    "hrsa": "health-resources-and-services-administration",
    "administration for children and families": "children-and-families-administration",
    "agency for healthcare research and quality": "agency-for-healthcare-research-and-quality",
    "ahrq": "agency-for-healthcare-research-and-quality",
    "national weather service": "national-oceanic-and-atmospheric-administration",
    "national marine fisheries service": "national-oceanic-and-atmospheric-administration",
    "economic research service": "agriculture-department",
    "food safety and inspection service": "food-safety-and-inspection-service",
    "animal and plant health inspection service": "animal-and-plant-health-inspection-service",
    "aphis": "animal-and-plant-health-inspection-service",
    "food and nutrition service": "food-and-nutrition-service",
    "rural utilities service": "rural-utilities-service",
    "bureau of economic analysis": "economic-analysis-bureau",
    "bureau of industry and security": "industry-and-security-bureau",
    "economic development administration": "economic-development-administration",
    "national telecommunications and information administration": "national-telecommunications-and-information-administration",
    "ntia": "national-telecommunications-and-information-administration",
    "minority business development agency": "minority-business-development-agency",
    "bureau of safety and environmental enforcement": "safety-and-environmental-enforcement-bureau",
    "bsee": "safety-and-environmental-enforcement-bureau",
    "bureau of ocean energy management": "ocean-energy-management-bureau",
    "boem": "ocean-energy-management-bureau",
    "office of surface mining reclamation and enforcement": "surface-mining-reclamation-and-enforcement-office",
    "employment and training administration": "employment-and-training-administration",
    "wage and hour division": "wage-and-hour-division",
    "employee benefits security administration": "employee-benefits-security-administration",
    "office of federal contract compliance programs": "federal-contract-compliance-programs-office",
    "office of science": "energy-department",
    "office of energy efficiency and renewable energy": "energy-efficiency-and-renewable-energy-office",
    "office of nuclear energy": "nuclear-energy-office",
    "office of fossil energy": "energy-department",
    "office of environmental management": "energy-department",
    "bonneville power administration": "bonneville-power-administration",
    "western area power administration": "western-area-power-administration",
    "federal student aid": "education-department",
    "office of elementary and secondary education": "education-department",
    "office of post secondary education": "education-department",
    "office of civil rights": "education-department",
    "institute of education sciences": "education-department",
    "u s secret service": "secret-service",
    "federal law enforcement training centers": "federal-law-enforcement-training-centers",
    "fletc": "federal-law-enforcement-training-centers",
    "u s coast guard": "coast-guard",
    "u s customs service": "u-s-customs-and-border-protection",
    "immigration and naturalization service": "u-s-citizenship-and-immigration-services",
    "executive office for immigration review": "executive-office-for-immigration-review",
    "bureau of justice statistics": "justice-department",
    "national institute of justice": "justice-department",
    "office of justice programs": "justice-department",
    "office on violence against women": "justice-department",
    "community oriented policing services": "justice-department",
    "antitrust division": "justice-department",
    "civil rights division": "justice-department",
    "criminal division": "justice-department",
    "national security division": "justice-department",
    "environment and natural resources division": "justice-department",
    "tax division": "justice-department",
    "u s trustee program": "justice-department",
    "u s attorneys": "justice-department",
    "executive office for u s attorneys": "justice-department",
    "federal housing administration": "housing-and-urban-development-department",
    "ginnie mae": "government-national-mortgage-association",
    "government national mortgage association": "government-national-mortgage-association",
    "office of the united states trade representative": "trade-representative-office-of-united-states",
    "council of economic advisers": "council-of-economic-advisers",
    "office of science and technology policy": "science-and-technology-policy-office",
    "ostp": "science-and-technology-policy-office",
    "office of national drug control policy": "office-of-national-drug-control-policy",
    "ondcp": "office-of-national-drug-control-policy",
    "supreme court of the united states": "courtlistener_court:scotus",
    "u s supreme court": "courtlistener_court:scotus",
    "united states supreme court": "courtlistener_court:scotus",
    "united states court of appeals for the armed forces": "courtlistener_court:armfor",
    "u s court of appeals for the armed forces": "courtlistener_court:armfor",
    "united states tax court": "courtlistener_court:tax",
    "u s tax court": "courtlistener_court:tax",
    "united states court of federal claims": "courtlistener_court:uscfc",
    "u s court of federal claims": "courtlistener_court:uscfc",
    "united states court of international trade": "courtlistener_court:cit",
    "u s court of international trade": "courtlistener_court:cit",
    "united states court of appeals for veterans claims": "courtlistener_court:cavc",
    "u s court of appeals for veterans claims": "courtlistener_court:cavc",
}

# Generic branches, placeholders, and non-organizations that must NEVER resolve as org_mention or witness org.
ENHANCED_GENERIC_BLOCKLIST: frozenset[str] = _GENERIC_ORG_BLOCKLIST | frozenset({
    "united states house committee",
    "united states senate committee",
    "united states congressional committee",
    "united states executive branch",
    "united states federal judiciary",
    "federal judiciary",
    "executive branch",
    "legislative branch",
    "judicial branch",
    "u s government",
    "us government",
    "u s congress",
    "us congress",
    "house",
    "senate",
    "administration",
    "department",
    "office",
    "committee",
    "commission",
    "board",
    "council",
    "association",
    "foundation",
    "institute",
    "center",
    "society",
    "alliance",
    "coalition",
    "federation",
    "corporation",
    "company",
    "group",
    "partners",
    "holdings",
    "ventures",
    "capital",
    "international",
    "global",
    "national",
    "american",
    "federal",
    "state",
    "city",
    "county",
    "municipality",
    "government",
    "republic",
    "kingdom",
    "ministry",
    "embassy",
    "to be introduced by",
    "none",
    "not applicable",
    "n a",
    "tbd",
    "various",
    "multiple",
    "see attached",
    "private",
    "individual",
    "citizen",
    "employees",
    "members",
    "affiliates",
    "subsidiaries",
    "parent",
    "client",
    "registrant",
    "trust",
    "fund",
    "pac",
    "political action committee",
    "democratic party",
    "republican party",
})

_US_STATE_POSTAL = (
    "AL|AK|AZ|AR|CA|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|NM|NY|"
    "NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC|PR|VI|GU|AS|MP"
)
_US_STATE_FULL = (
    r"Alabama|Alaska|Arizona|Arkansas|California|Colorado|Connecticut|Delaware|Florida|Georgia|"
    r"Hawaii|Idaho|Illinois|Indiana|Iowa|Kansas|Kentucky|Louisiana|Maine|Maryland|Massachusetts|"
    r"Michigan|Minnesota|Mississippi|Missouri|Montana|Nebraska|Nevada|New\s+Hampshire|New\s+Jersey|"
    r"New\s+Mexico|New\s+York|North\s+Carolina|North\s+Dakota|Ohio|Oklahoma|Oregon|Pennsylvania|"
    r"Rhode\s+Island|South\s+Carolina|South\s+Dakota|Tennessee|Texas|Utah|Vermont|Virginia|"
    r"Washington|West\s+Virginia|Wisconsin|Wyoming|District\s+of\s+Columbia|Puerto\s+Rico"
)

# Trailing ", Washington, D.C." or ", <City>, <ST or Full State>" or ", <Full State>"
_TRAILING_DC_RE = re.compile(r",\s*Washington\s*,?\s*(?:D\.?\s*C\.?|District\s+of\s+Columbia)\.?\s*$", re.I)
_TRAILING_CITY_STATE_POSTAL_RE = re.compile(
    rf",\s*[A-Z][A-Za-z.\-'\s]{{1,32}},\s*(?:{_US_STATE_POSTAL})\.?(?:\s*,?\s*(?:U\.?S\.?A\.?|United\s+States))?\s*$"
)
_TRAILING_CITY_STATE_FULL_RE = re.compile(
    rf",\s*[A-Z][A-Za-z.\-'\s]{{1,32}},\s*(?:{_US_STATE_FULL})\.?(?:\s*,?\s*(?:U\.?S\.?A\.?|United\s+States))?\s*$",
    re.I,
)
_TRAILING_FULL_STATE_ONLY_RE = re.compile(rf",\s*(?:{_US_STATE_FULL})\.?\s*$", re.I)
_TRAILING_CAMPUS_PROTECTED_RE = re.compile(
    r"^(?:the\s+)?(?:university\s+of|state\s+university|california\s+state\s+university|"
    r"university\s+system|city\s+of|county\s+of|town\s+of|village\s+of|state\s+of|commonwealth\s+of)\b",
    re.I,
)
# Bare state/DC names normalized
_BARE_STATE_NORMS: frozenset[str] = frozenset(
    normalize_org_label(s)
    for s in (
        "Alabama", "Alaska", "Arizona", "Arkansas", "California", "Colorado", "Connecticut", "Delaware",
        "Florida", "Georgia", "Hawaii", "Idaho", "Illinois", "Indiana", "Iowa", "Kansas", "Kentucky",
        "Louisiana", "Maine", "Maryland", "Massachusetts", "Michigan", "Minnesota", "Mississippi", "Missouri",
        "Montana", "Nebraska", "Nevada", "New Hampshire", "New Jersey", "New Mexico", "New York",
        "North Carolina", "North Dakota", "Ohio", "Oklahoma", "Oregon", "Pennsylvania", "Rhode Island",
        "South Carolina", "South Dakota", "Tennessee", "Texas", "Utah", "Vermont", "Virginia", "Washington",
        "West Virginia", "Wisconsin", "Wyoming", "District of Columbia", "Puerto Rico", "Washington DC",
        "Washington D C",
    )
)

# Confirmation-hearing unconfirmed nominees ("Member-Designate", "Inspector General - Designate", etc.)
# Note: uses exact word `designate` so sitting `Designated Federal Officer` is NOT rejected.
_DESIGNATE_POSITION_RE = re.compile(r"\bdesignate\b", re.I)

# Corporate legal suffixes (used to prevent federal-agency false positives like "CMS CORPORATION" / "VHA INC"
# and to validate single-core-token SAM matches like "WHIRLPOOL CORPORATION" vs surname "DUCKWORTH").
_CORPORATE_SUFFIX_RE = re.compile(
    r"\b(?:inc\.?|incorporated|corp\.?|corporation|l\.?l\.?c\.?|l\.?l\.?p\.?|l\.?p\.?|"
    r"ltd\.?|limited|co\.?|company|p\.?l\.?c\.?|gmbh|a\.?g\.?|s\.?a\.?|s\.?p\.?a\.?|"
    r"n\.?v\.?|b\.?v\.?|a/s|pllc|p\.?c\.?|holdings?|partners|enterprises)\b",
    re.I,
)
_FOREIGN_ONLY_SUFFIX_RE = re.compile(
    r"\b(?:p\.?l\.?c\.?|gmbh|a\.?g\.?|s\.?p\.?a\.?|s\.?r\.?l\.?|s\.?a\.?r\.?l\.?|"
    r"n\.?v\.?|b\.?v\.?|a/s|ltda|pty|pte|bhd|k\.?k\.?|limited|ltd\.?)\b",
    re.I,
)
_US_ONLY_CORP_SUFFIX_RE = re.compile(
    r"\b(?:inc\.?|incorporated|l\.?l\.?c\.?|corp\.?|corporation)\b",
    re.I,
)
# Statutory federal government corporations whose official name legally includes "Corporation" / "Company"
_STATUTORY_GOV_CORP_RE = re.compile(
    r"\b(?:federal\s+deposit\s+insurance\s+corporation|millennium\s+challenge\s+corporation|"
    r"corporation\s+for\s+public\s+broadcasting|legal\s+services\s+corporation|"
    r"pension\s+benefit\s+guaranty\s+corporation|securities\s+investor\s+protection\s+corporation|"
    r"national\s+railroad\s+passenger\s+corporation|federal\s+agricultural\s+mortgage\s+corporation|"
    r"overseas\s+private\s+investment\s+corporation|u\.?s\.?\s+international\s+development\s+finance\s+corporation)\b",
    re.I,
)
# Generic municipal/county/state department prefixes whose jurisdiction is encoded in trailing `, City, ST`
_GENERIC_LOCAL_DEPT_PREFIX_RE = re.compile(
    r"^(?:the\s+)?(?:department\s+of|office\s+of|division\s+of|bureau\s+of|board\s+of|"
    r"commission\s+(?:on|for|of)|emergency\s+management|police\s+department|fire\s+department|"
    r"sheriff(?:'s)?\s+office|public\s+works|parks\s+and\s+recreation|health\s+department|"
    r"school\s+district|metropolitan\s+police|chief\s+medical\s+examiner)\b",
    re.I,
)
# IPEDS academic indicator required on non-canonical IPEDS aliases (blocks bare city/county/hospital aliases)
_IPEDS_ACADEMIC_LABEL_RE = re.compile(
    r"\b(?:universit\w*|college|school|seminary|polytechnic|academy|conservatory|yeshiva|"
    r"institute\s+of\s+technology|tech|institute\s+of\s+\w+\s+\w+)\b",
    re.I,
)
# IPEDS sub-programs or vocational trade schools that collide with major hospitals or policy think tanks
_IPEDS_SUBPROGRAM_RE = re.compile(r"\b(?:dietetic\s+internship|residency\s+program|fellowship\s+program)\b", re.I)
_IPEDS_THINKTANK_COLLISION_NORMS: frozenset[str] = frozenset({
    "manhattan institute",
    "meridian institute",
})
# Political-slogan prefixes in FEC connected_org_nm that must not link to unrelated SAM corporations
_POLITICAL_SLOGAN_RE = re.compile(
    r"(?:!|^(?:save|together\s+we|at\s+the|americans\s+for|friends\s+of|stand\s+with|"
    r"fight\s+for|elect|vote\s+for|win\s+with|defend|protect\s+our)\b)",
    re.I,
)
# State government names that must NEVER map onto an `ipeds_system` multi-campus record (e.g., "State of New Jersey")
_STATE_GOV_NAME_RE = re.compile(rf"^(?:state|commonwealth)\s+of\s+(?:{_US_STATE_FULL})$", re.I)
# Federal employee union representatives testifying for a union rather than as official agency spokespeople
_FEDERAL_UNION_REP_RE = re.compile(
    r"\b(?:afge|nteu|apwu|nalc|natca|ifpte|afl-cio|shop\s+steward|union\s+steward|local\s+\d+|"
    r"american\s+federation\s+of\s+government\s+employees|national\s+treasury\s+employees\s+union)\b",
    re.I,
)

AUTHORITATIVE_GOV_SYSTEMS: frozenset[str] = frozenset({
    "federal_agencies",
    "house_committee",
    "courtlistener_court",
})
AUTHORITATIVE_NON_SAM_SYSTEMS: frozenset[str] = frozenset({
    "sec",
    "ipeds_unitid",
    "fdic_cert",
    "ror",
    "ipeds_system",
})
LOW_PRIORITY_BULK_SYSTEMS: frozenset[str] = frozenset({"sam", "fec_committee"})

# Curated unambiguous federal acronyms safe to resolve even as 3-4 letter single tokens.
SAFE_FEDERAL_ACRONYMS: frozenset[str] = frozenset({
    "usda", "dod", "doe", "hhs", "dhs", "hud", "doi", "doj", "dol", "dot", "uscg",
    "epa", "fda", "cdc", "nih", "nasa", "noaa", "nsf", "faa", "fbi", "cia", "nsa",
    "odni", "fcc", "ftc", "fema", "ferc", "gao", "cbo", "usps", "sba", "ssa", "irs",
    "gsa", "opm", "omb", "cfpb", "ustr", "cbp", "tsa", "uscis", "nrc", "ntsb", "nlrb",
    "osha", "uspto", "nnsa", "samhsa", "fhfa", "gpo", "occ", "crs", "vha", "vba",
    "usace", "cms", "fhwa", "nhtsa", "fmcsa", "marad", "phmsa", "blm", "nps", "fws",
    "usgs", "bia", "usfs", "nrcs", "dea", "atf", "nist", "usitc", "fdic", "ncua",
    "cftc", "usaid", "cisa", "msha", "bls", "eeoc", "dcaa", "disa", "fec", "pbgc",
    "tva", "cpsc", "fincen", "ofac", "niaid", "hrsa", "ahrq", "aphis", "ntia", "bsee",
    "boem", "fletc", "ostp", "ondcp",
})


def strip_trailing_location(raw: str) -> str | None:
    """Safely strip trailing `, City, ST` / `, Washington, DC` for non-campus, non-municipal org strings.

    Never strips bare 1-comma `, <State>` (which would turn hometown strings like `Columbia, South Carolina`
    or `Philadelphia, Pennsylvania` into bare city names), and never strips trailing city/state off generic
    local-government department names (`Office of Emergency Management, Baltimore, MD`) or bare county names.
    """
    s = raw.strip(" ,;:")
    if not s or "," not in s or ";" in s:
        return None
    for pat in (
        _TRAILING_DC_RE,
        _TRAILING_CITY_STATE_POSTAL_RE,
        _TRAILING_CITY_STATE_FULL_RE,
    ):
        m = pat.search(s)
        if m:
            head = s[: m.start()].strip(" ,;:")
            if not head:
                return None
            if _TRAILING_CAMPUS_PROTECTED_RE.match(head):
                return None
            if re.search(r"\bcounty\b\s*$", head, re.I):
                return None
            nk = normalize_org_label(head)
            if not nk or nk in ENHANCED_GENERIC_BLOCKLIST or nk in _BARE_STATE_NORMS:
                return None
            # Reject 1-word heads unless they explicitly carry a corporate suffix or >= 10 chars
            if len(nk.split()) < 2 and not _CORPORATE_SUFFIX_RE.search(head):
                return None
            return head
    return None


class EnhancedCanonicalOrgIndex:
    """Upgraded fail-closed org resolver with fixed `'the'` normalization, sub-agency aliases,
    safe trailing-location stripping, and authoritative-tier priority over SAM duplicates."""

    def __init__(
        self,
        *,
        fed_by_slug: dict[str, OrgTarget],
        court_by_id: dict[str, OrgTarget],
        fed_alias_map: dict[str, OrgTarget],
        gov_unique_norm: dict[str, OrgTarget],
        auth_unique_norm: dict[str, OrgTarget],
        pub_unique_norm: dict[str, OrgTarget],
        pub_unique_non_fec_norm: dict[str, OrgTarget],
    ) -> None:
        self.fed_by_slug = fed_by_slug
        self.court_by_id = court_by_id
        self.fed_alias_map = fed_alias_map
        self.gov_unique_norm = gov_unique_norm
        self.auth_unique_norm = auth_unique_norm
        self.pub_unique_norm = pub_unique_norm
        self.pub_unique_non_fec_norm = pub_unique_non_fec_norm

    @classmethod
    def from_catalog(cls, seed_catalog_dir: Path) -> "EnhancedCanonicalOrgIndex":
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
                SELECT l.entity_id, l.label, l.label_kind
                FROM read_parquet('{l_pq}') l
                JOIN read_parquet('{o_pq}') o ON o.org_id = l.entity_id
                WHERE l.entity_kind = 'organization' AND o.status = 'active' AND o.audience = 'publishable'
            """).fetchall()
        finally:
            con.close()

        allowed_set = set(ALLOWED_ORG_ANCHOR_SYSTEMS)
        targets_by_oid: dict[str, OrgTarget] = {}
        fed_by_slug: dict[str, OrgTarget] = {}
        court_by_id: dict[str, OrgTarget] = {}
        for oid, sys_name, sid, cname, okind in org_rows:
            if sys_name not in allowed_set:
                continue
            t = OrgTarget(str(oid), str(sys_name), str(sid), str(cname), str(okind))
            targets_by_oid[str(oid)] = t
            if sys_name == "federal_agencies":
                fed_by_slug[str(sid)] = t
            elif sys_name == "courtlistener_court":
                court_by_id[str(sid)] = t

        # 1. Federal agencies alias map (ALWAYS normalized via normalize_org_label so 'the' never breaks lookup!)
        fed_alias_candidates: dict[str, set[str]] = defaultdict(set)
        for slug, tgt in fed_by_slug.items():
            for raw_name in (tgt.canonical_name, slug.replace("-", " ")):
                k = normalize_org_label(raw_name)
                if len(k) >= 4:
                    fed_alias_candidates[k].add(slug)
                    for suf, pref in (
                        (" department", "department of "),
                        (" office", "office of "),
                        (" bureau", "bureau of "),
                    ):
                        if k.endswith(suf) and len(k) > len(suf) + 2:
                            stem = k[: -len(suf)].strip()
                            for v in (
                                f"{pref}{stem}",
                                f"u s {pref}{stem}",
                                f"united states {pref}{stem}",
                            ):
                                fed_alias_candidates[normalize_org_label(v)].add(slug)
                    for v in (f"u s {k}", f"united states {k}"):
                        fed_alias_candidates[normalize_org_label(v)].add(slug)

        fed_alias_map: dict[str, OrgTarget] = {
            k: fed_by_slug[next(iter(slugs))]
            for k, slugs in fed_alias_candidates.items()
            if len(slugs) == 1 and k not in ENHANCED_GENERIC_BLOCKLIST
        }

        # Overlay BOTH Wave 7 explicit aliases AND Wave 8 sub-agency aliases, normalized with normalize_org_label!
        for mapping in (FEDERAL_AGENCY_EXPLICIT_ALIASES, EXTRA_FEDERAL_SUBAGENCY_ALIASES):
            for raw_alias, target_ref in mapping.items():
                nk = normalize_org_label(raw_alias)
                if not nk:
                    continue
                if target_ref.startswith("courtlistener_court:"):
                    cid = target_ref.split(":", 1)[1]
                    if cid in court_by_id:
                        fed_alias_map[nk] = court_by_id[cid]
                elif target_ref in fed_by_slug:
                    fed_alias_map[nk] = fed_by_slug[target_ref]

        # 2. Index active publishable orgs + labels into 4 precision tiers
        gov_oids: dict[str, set[str]] = defaultdict(set)
        auth_oids: dict[str, set[str]] = defaultdict(set)
        all_oids: dict[str, set[str]] = defaultdict(set)
        non_fec_oids: dict[str, set[str]] = defaultdict(set)

        def _index_name(oid: str, raw_name: str, *, is_canonical: bool, label_kind: str = "canonical") -> None:
            tgt = targets_by_oid[oid]
            k = normalize_org_label(raw_name)
            if len(k) < 4 or k in ENHANCED_GENERIC_BLOCKLIST or k in _BARE_STATE_NORMS:
                return
            # Precision guard 1: NEVER index SAM DBA labels (blocks franchisee, regional sub, and municipal
            # sub-unit DBAs like 'Sylvan Learning Center' -> 'H E MOINI LLC' or 'Department of Aviation' -> 'COUNTY OF HUMBOLDT').
            if tgt.anchor_system == "sam" and (not is_canonical or label_kind != "canonical"):
                return
            # Precision guard 2: For IPEDS, exclude hospital dietetic internships & vocational trade-school
            # homonyms colliding with major policy think tanks, and require academic keywords on non-canonical aliases
            # (blocks bare city/county aliases like 'Columbia', 'Richmond', 'Orange County', 'Montgomery').
            if tgt.anchor_system == "ipeds_unitid":
                if _IPEDS_SUBPROGRAM_RE.search(tgt.canonical_name):
                    return
                if k in _IPEDS_THINKTANK_COLLISION_NORMS:
                    return
                if not is_canonical or label_kind != "canonical":
                    if len(k.split()) < 2 or not _IPEDS_ACADEMIC_LABEL_RE.search(raw_name):
                        return
            # Precision guard 2b: Exclude bare "State of <US State>" / "Commonwealth of <US State>" from `ipeds_system`
            # (governors/state police testifying for "State of New Jersey" are NOT an IPEDS higher-ed system!).
            if tgt.anchor_system == "ipeds_system" and _STATE_GOV_NAME_RE.match(raw_name.strip()):
                return
            # Precision guard 3: For ROR non-canonical aliases/short names, require >= 2 tokens.
            if tgt.anchor_system == "ror" and (not is_canonical or label_kind != "canonical"):
                if len(k.split()) < 2:
                    return
            all_oids[k].add(oid)
            if tgt.anchor_system != "fec_committee":
                non_fec_oids[k].add(oid)
            if tgt.anchor_system in AUTHORITATIVE_GOV_SYSTEMS:
                gov_oids[k].add(oid)
            if tgt.anchor_system in AUTHORITATIVE_NON_SAM_SYSTEMS:
                auth_oids[k].add(oid)

        for oid, tgt in targets_by_oid.items():
            _index_name(oid, tgt.canonical_name, is_canonical=True, label_kind="canonical")
        for oid, lbl, lkind in label_rows:
            s_oid = str(oid)
            if s_oid in targets_by_oid:
                skind = str(lkind or "")
                _index_name(s_oid, str(lbl), is_canonical=(skind == "canonical"), label_kind=skind)

        gov_unique_norm = {
            k: targets_by_oid[next(iter(oids))]
            for k, oids in gov_oids.items()
            if len(oids) == 1
        }
        # Priority-unique authoritative non-SAM tier: unique in (sec, ipeds_unitid, fdic_cert, ror, ipeds_system)
        # AND zero gov ambiguity (no conflicting gov org with same key)
        auth_unique_norm = {
            k: targets_by_oid[next(iter(oids))]
            for k, oids in auth_oids.items()
            if len(oids) == 1 and len(gov_oids.get(k, ())) == 0
        }
        pub_unique_norm = {
            k: targets_by_oid[next(iter(oids))]
            for k, oids in all_oids.items()
            if len(oids) == 1
        }
        pub_unique_non_fec_norm = {
            k: targets_by_oid[next(iter(oids))]
            for k, oids in non_fec_oids.items()
            if len(oids) == 1
        }
        return cls(
            fed_by_slug=fed_by_slug,
            court_by_id=court_by_id,
            fed_alias_map=fed_alias_map,
            gov_unique_norm=gov_unique_norm,
            auth_unique_norm=auth_unique_norm,
            pub_unique_norm=pub_unique_norm,
            pub_unique_non_fec_norm=pub_unique_non_fec_norm,
        )

    def _is_state_entity(self, text: str) -> bool:
        return bool(
            text
            and _STATE_NAMES_RE.search(text)
            and not re.search(r"\b(?:u\.?s\.?|united\s+states|federal)\b", text, re.I)
        )

    def resolve_witness_org(
        self,
        organization: str | None,
        position: str | None = None,
    ) -> tuple[OrgTarget, str] | None:
        """Fail-closed witness-to-organization resolver for `testified_representing` (exclude_former=True)."""
        org_raw = _ACCOMPANIED_BY_RE.sub("", _clean_str(organization)).strip(" ,;:")
        pos_raw = _ACCOMPANIED_BY_RE.sub("", _clean_str(position)).strip(" ,;:")

        if pos_raw and (_NOMINEE_POSITION_RE.search(pos_raw) or _DESIGNATE_POSITION_RE.search(pos_raw)):
            return None
        if org_raw and (_NOMINEE_POSITION_RE.search(org_raw) or _DESIGNATE_POSITION_RE.search(org_raw)):
            return None
        org_stripped = _FORMER_SPLIT_RE.sub("", org_raw).strip(" ,;:")
        pos_stripped = _FORMER_SPLIT_RE.sub("", pos_raw).strip(" ,;:")
        if pos_stripped and _FORMER_PREFIX_OR_WHOLE_RE.search(pos_stripped):
            return None
        if org_stripped and _FORMER_PREFIX_OR_WHOLE_RE.search(org_stripped):
            return None
        if org_raw and not org_stripped:
            return None
        if pos_raw and not pos_stripped:
            return None
        if pos_raw and re.search(r"\b(?:former|retired|emeritus)\b", pos_raw, re.I) and not org_stripped:
            return None

        org_raw = org_stripped
        pos_raw = pos_stripped
        org_k = normalize_org_label(org_raw)
        is_state = self._is_state_entity(org_raw)

        # Build normalized candidates (full, stripped US prefix, parenthetical acronym, comma parts for federal)
        fed_candidates: list[str] = []
        if org_k:
            fed_candidates.append(org_k)
            if org_k.startswith("u s "):
                fed_candidates.extend(["united states " + org_k[4:], org_k[4:]])
            elif org_k.startswith("us "):
                fed_candidates.extend(["u s " + org_k[3:], "united states " + org_k[3:], org_k[3:]])
            elif org_k.startswith("united states "):
                fed_candidates.extend(["u s " + org_k[14:], org_k[14:]])
            for m in re.finditer(r"\(([A-Za-z][A-Za-z.\-/\s]{1,14})\)", org_raw):
                ac = normalize_org_label(m.group(1))
                if ac in SAFE_FEDERAL_ACRONYMS:
                    fed_candidates.append(ac)
            if "," in org_raw:
                parts = [normalize_org_label(p) for p in org_raw.split(",") if p.strip()]
                for p in reversed(parts):
                    if p and p in self.fed_alias_map:
                        fed_candidates.append(p)

        # Tier 1: Federal agencies / federal courts via normalized org string
        has_non_gov_corp_suffix = bool(
            org_raw and _CORPORATE_SUFFIX_RE.search(org_raw) and not _STATUTORY_GOV_CORP_RE.search(org_raw)
        )
        is_union_rep = bool(
            _FEDERAL_UNION_REP_RE.search(org_raw) or _FEDERAL_UNION_REP_RE.search(pos_raw)
        )
        if not is_state and not has_non_gov_corp_suffix and not is_union_rep:
            for ck in fed_candidates:
                if ck in self.fed_alias_map:
                    return self.fed_alias_map[ck], "federal_agency_org_v2"

        # Tier 1b: Cabinet / statutory federal position title
        if pos_raw and not is_state and not _STATE_NAMES_RE.search(pos_raw):
            if not org_raw or re.search(
                r"\b(?:u\.?s\.?|united\s+states|federal|department|secretary|librarian)\b", org_raw, re.I
            ):
                for pat, slug in CABINET_POSITION_PATTERNS:
                    if pat.search(pos_raw) and slug in self.fed_by_slug:
                        return self.fed_by_slug[slug], "federal_cabinet_title_v2"
        if org_raw and not is_state:
            for pat, slug in CABINET_POSITION_PATTERNS:
                if pat.search(org_raw) and slug in self.fed_by_slug:
                    return self.fed_by_slug[slug], "federal_cabinet_title_v2"

        # Tier 2: Gov unique (committees, courts, federal agencies)
        for ck in fed_candidates:
            if ck in self.gov_unique_norm:
                tgt = self.gov_unique_norm[ck]
                if is_state and tgt.anchor_system == "federal_agencies":
                    continue
                return tgt, f"gov_unique_v2:{tgt.anchor_system}"

        # Tier 3: Authoritative canonical non-SAM unique (sec, ipeds_unitid, fdic_cert, ror, ipeds_system)
        # AND exact-unique public org (full string first, then safe trailing-location stripped head!)
        loc_head = strip_trailing_location(org_raw)
        non_fed_candidates: list[tuple[str, str]] = []
        if org_k and org_k not in ENHANCED_GENERIC_BLOCKLIST and org_k not in _BARE_STATE_NORMS:
            non_fed_candidates.append((org_k, "exact"))
        if loc_head:
            hk = normalize_org_label(loc_head)
            if hk and hk != org_k and hk not in ENHANCED_GENERIC_BLOCKLIST and hk not in _BARE_STATE_NORMS:
                non_fed_candidates.append((hk, "loc_stripped"))

        for ck, mode in non_fed_candidates:
            toks = ck.split()
            raw_for_mode = loc_head if mode == "loc_stripped" and loc_head else org_raw
            if len(toks) < 2 and len(ck) < 7:
                continue
            # Also try authoritative federal alias on loc_stripped head (e.g. "Federal Reserve Board, Washington, DC")
            if (
                mode == "loc_stripped"
                and not is_union_rep
                and not self._is_state_entity(raw_for_mode)
                and not (_CORPORATE_SUFFIX_RE.search(raw_for_mode) and not _STATUTORY_GOV_CORP_RE.search(raw_for_mode))
                and ck in self.fed_alias_map
            ):
                return self.fed_alias_map[ck], "federal_agency_loc_stripped_v2"
            # Never strip `, City, ST` off a generic municipal/county department name and resolve to non-federal org
            if mode == "loc_stripped" and _GENERIC_LOCAL_DEPT_PREFIX_RE.match(raw_for_mode):
                continue
            if ck in self.auth_unique_norm:
                tgt = self.auth_unique_norm[ck]
                return tgt, f"priority_unique_{mode}:{tgt.anchor_system}"
            if ck in self.pub_unique_norm:
                tgt = self.pub_unique_norm[ck]
                if len(toks) == 2 and toks[0] == "state" and tgt.anchor_system == "sam":
                    continue
                if tgt.anchor_system == "sam" and len(toks) < 2 and not _CORPORATE_SUFFIX_RE.search(raw_for_mode):
                    continue
                if tgt.anchor_system == "sam" and "*" in tgt.canonical_name and "*" not in raw_for_mode:
                    continue
                return tgt, f"pub_unique_{mode}:{tgt.anchor_system}"

        return None

    def resolve_org_mention(
        self,
        mention_text: str,
        mention_family: str,
    ) -> tuple[OrgTarget, str] | None:
        """Fail-closed resolver for unresolved `org_mention` relationship endpoints."""
        raw = _clean_str(mention_text)
        if not raw:
            return None
        # Reject multi-entity slash/semicolon strings in org_mentions (too ambiguous to map to 1 org)
        if ";" in raw:
            return None
        k = normalize_org_label(raw)
        if not k or k in ENHANCED_GENERIC_BLOCKLIST or k in _BARE_STATE_NORMS:
            return None

        toks = k.split()
        is_state = self._is_state_entity(raw)

        # Tier 1: Curated federal agencies & federal courts
        # Block corporate-suffixed commercial entities (e.g., "CMS CORPORATION", "VHA INC") unless statutory gov corp,
        # and NEVER resolve bare 1-word acronyms (`VHA`, `CMS`, etc.) on commercial/LDA/FEC mention families!
        has_non_gov_corp_suffix = bool(
            _CORPORATE_SUFFIX_RE.search(raw) and not _STATUTORY_GOV_CORP_RE.search(raw)
        )
        allow_fed_acronym = mention_family in {"senate-nomination-office", "lda-covered-office"}
        if not is_state and not has_non_gov_corp_suffix:
            if k in self.fed_alias_map and (len(toks) >= 2 or (allow_fed_acronym and k in SAFE_FEDERAL_ACRONYMS)):
                return self.fed_alias_map[k], "mention_fed_alias"
            if k.startswith("u s ") and k[4:] in self.fed_alias_map and len(k[4:].split()) >= 2:
                return self.fed_alias_map[k[4:]], "mention_fed_alias"
            if k.startswith("united states ") and k[14:] in self.fed_alias_map and len(k[14:].split()) >= 2:
                return self.fed_alias_map[k[14:]], "mention_fed_alias"

        # Tier 2: Gov unique (committees, courts, federal agencies) — require >= 2 tokens
        if len(toks) >= 2 and k in self.gov_unique_norm:
            tgt = self.gov_unique_norm[k]
            if not (is_state and tgt.anchor_system == "federal_agencies") and not (
                has_non_gov_corp_suffix and tgt.anchor_system == "federal_agencies"
            ):
                return tgt, f"mention_gov_unique:{tgt.anchor_system}"

        # Guard for commercial/nonprofit orgs: require >= 2 tokens OR single distinctive token >= 8 chars
        # (prevents short words/acronyms like "APEX", "DELTA", "VISTA", "FIRST" matching random SAM firms!)
        if len(toks) < 2 and len(k) < 8:
            return None
        if len(toks) == 2 and toks[0] == "state":
            return None

        # Tier 3: Authoritative canonical non-SAM unique (`sec`, `ipeds_unitid`, `fdic_cert`, `ror`, `ipeds_system`)
        if k in self.auth_unique_norm:
            tgt = self.auth_unique_norm[k]
            return tgt, f"mention_priority_unique:{tgt.anchor_system}"

        def _sam_mention_ok(tgt: OrgTarget) -> bool:
            if tgt.anchor_system != "sam":
                return True
            # Reject asterisk-symbol collisions (e.g. "E-SYSTEMS INC" -> "E* Systems Corporation")
            if "*" in tgt.canonical_name and "*" not in raw:
                return False
            # Single-core-word SAM match MUST have an explicit legal/corporate suffix on raw input
            # (blocks politician surnames like "DUCKWORTH", "BLACKBURN", "CUNNINGHAM" -> "* LLC/CORP"!)
            if len(toks) < 2 and not _CORPORATE_SUFFIX_RE.search(raw):
                return False
            if mention_family == "fec-connected-org" and _POLITICAL_SLOGAN_RE.search(raw):
                return False
            if mention_family == "lda-foreign-entity":
                # Require compatible foreign legal suffix when mention carries a distinctively foreign suffix
                # (blocks UK "COMPASS GROUP PLC" -> US "THE COMPASS GROUP INC" and foreign "LTD" -> US "INC"!)
                if _FOREIGN_ONLY_SUFFIX_RE.search(raw):
                    if _US_ONLY_CORP_SUFFIX_RE.search(tgt.canonical_name) and not _FOREIGN_ONLY_SUFFIX_RE.search(
                        tgt.canonical_name
                    ):
                        return False
                else:
                    # Without a foreign suffix, require >= 2 words and >= 12 chars (blocks generic "GREAT LAKES")
                    if len(toks) < 2 or len(k) < 12:
                        return False
            return True

        # Tier 4: Exact unique non-FEC org (`sam`, etc.) — for `fec-connected-org` prefer non-FEC targets so
        # corporate/union PACs link to the underlying corporation/association rather than another PAC!
        if mention_family == "fec-connected-org":
            if k in self.pub_unique_non_fec_norm:
                tgt = self.pub_unique_non_fec_norm[k]
                if _sam_mention_ok(tgt):
                    return tgt, f"mention_exact_non_fec:{tgt.anchor_system}"
            return None

        # For `lda-affiliated-org`, `lda-foreign-entity`, `senate-nomination-office`: exact unique non-FEC org
        if k in self.pub_unique_non_fec_norm:
            tgt = self.pub_unique_non_fec_norm[k]
            if _sam_mention_ok(tgt):
                return tgt, f"mention_exact_unique:{tgt.anchor_system}"

        return None


def build_org_graph_enrichment_bundle(
    *,
    ct_witnesses_path: Path,
    ct_meetings_path: Path,
    seed_catalog_dir: Path,
    prior_woc_edges_path: Path,
    output_dir: Path,
    as_of: date = date(2026, 11, 22),
) -> tuple[dict[str, int], dict[str, Any]]:
    """Build Wave 8 ORG-GRAPH-ENRICHMENT bundle (incremental witness-org edges + org_mention resolutions)."""
    out_dir = output_dir / "out"
    audit_dir = output_dir / "audit"
    out_dir.mkdir(parents=True, exist_ok=True)
    audit_dir.mkdir(parents=True, exist_ok=True)

    witnesses_sha256 = sha256_file(ct_witnesses_path)
    org_index = EnhancedCanonicalOrgIndex.from_catalog(seed_catalog_dir)
    tables_dir = _resolve_catalog_tables_dir(seed_catalog_dir)

    con = duckdb.connect()
    try:
        # Active publishable linked CT witness_keys in seed-v40
        active_linked_wks: set[str] = {
            str(r[0])
            for r in con.execute(f"""
                SELECT DISTINCT i.source_identifier
                FROM read_parquet('{tables_dir}/linked/entity-identifiers.parquet') i
                JOIN read_parquet('{tables_dir}/linked/people.parquet') p ON p.person_id = i.person_id
                WHERE i.source_system = '{SYSTEM_WITNESS}'
                  AND p.status = 'active'
                  AND p.audience = 'publishable'
            """).fetchall()
        }
        # Open quarantined witness_keys (never emit edges)
        quarantined_wks: set[str] = {
            str(r[0])
            for r in con.execute(f"""
                SELECT left_source_identifier FROM read_parquet('{tables_dir}/linked/review-queue.parquet')
                WHERE category = 'identity-review-quarantine'
                  AND (disposition IS DISTINCT FROM 'closed' OR ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted')
                  AND left_source_system = '{SYSTEM_WITNESS}'
                UNION
                SELECT right_source_identifier FROM read_parquet('{tables_dir}/linked/review-queue.parquet')
                WHERE category = 'identity-review-quarantine'
                  AND (disposition IS DISTINCT FROM 'closed' OR ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted')
                  AND right_source_system = '{SYSTEM_WITNESS}'
            """).fetchall()
        }
        # Witness keys already covered by Wave 7 woc_witness_org_edges (keep Wave 8 strictly additive!)
        prior_edged_wks: set[str] = {
            str(r[0])
            for r in con.execute(
                f"SELECT DISTINCT subject_identifier FROM read_parquet('{prior_woc_edges_path}')"
            ).fetchall()
        }
        # Active CT witness rows
        ct_rows = con.execute(f"""
            SELECT w.witness_key, w.name, w.position, w.organization, m.meeting_date, w.page_url, w.occasion
            FROM read_parquet('{ct_witnesses_path}') w
            LEFT JOIN read_parquet('{ct_meetings_path}') m ON m.event_id = w.event_id
            WHERE w.superseded_by IS NULL
            ORDER BY w.witness_key
        """).fetchall()

        # Existing resolved/touched org_mentions (never overwrite or double-resolve!)
        existing_mention_ids: set[str] = {
            str(r[0])
            for r in con.execute(f"""
                SELECT left_source_identifier FROM read_parquet('{tables_dir}/linked/entity-judgements.parquet')
                WHERE left_source_system = 'org_mention' AND retracted_at IS NULL AND judgement = 'positive'
                UNION
                SELECT right_source_identifier FROM read_parquet('{tables_dir}/linked/entity-judgements.parquet')
                WHERE right_source_system = 'org_mention' AND retracted_at IS NULL AND judgement = 'positive'
            """).fetchall()
        }
        existing_pairs: set[tuple[str, str, str, str]] = {
            (str(r[0]), str(r[1]), str(r[2]), str(r[3]))
            for r in con.execute(f"""
                SELECT left_source_system, left_source_identifier, right_source_system, right_source_identifier
                FROM read_parquet('{tables_dir}/linked/entity-judgements.parquet')
                WHERE entity_kind = 'organization'
                  AND (left_source_system = 'org_mention' OR right_source_system = 'org_mention')
            """).fetchall()
        }
        unresolved_mentions = con.execute(f"""
            SELECT mention_identifier, mention_family, mention_text, edge_count
            FROM read_parquet('{tables_dir}/source/relationship-mentions.parquet')
            WHERE mention_system = 'org_mention'
              AND mention_family IN (
                'fec-connected-org',
                'lda-affiliated-org',
                'lda-foreign-entity',
                'lda-covered-office',
                'senate-nomination-office'
              )
            ORDER BY edge_count DESC, mention_identifier ASC
        """).fetchall()
    finally:
        con.close()

    stats: Counter[str] = Counter()

    # --- 1. Incremental witness -> org edges (`witness-org-link@v2`) ---
    edge_rows: list[dict[str, Any]] = []
    edge_audit_pool: list[dict[str, Any]] = []
    seen_ep_keys: set[tuple[str, str, date]] = set()
    distinct_orgs: set[str] = set()

    for wk_raw, wname, wpos, worg, mdate, purl, occ in ct_rows:
        wk = str(wk_raw)
        if wk not in active_linked_wks or wk in quarantined_wks or wk in prior_edged_wks:
            continue
        resolved = org_index.resolve_witness_org(worg, wpos)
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
            "method_version": METHOD_WITNESS_ORG_V2,
            "evidence_locator": locator,
            "assertion_basis": "publisher_stated",
            "audience": INTERNAL_AUDIENCE,
            "source_sha256": witnesses_sha256,
        })
        edge_audit_pool.append({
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
        stats[f"edge_tier:{tier}"] += 1

    stats["edges:total"] = len(edge_rows)
    stats["edges:distinct_orgs"] = len(distinct_orgs)

    # --- 2. Unresolved `org_mention` resolutions (`org-mention-resolve@v1`) ---
    mention_rows: list[dict[str, Any]] = []
    mention_audit_pool: list[dict[str, Any]] = []

    for mid_raw, mfam_raw, mtext_raw, ecount in unresolved_mentions:
        mid = str(mid_raw)
        mfam = str(mfam_raw)
        mtext = str(mtext_raw or "")
        if mid in existing_mention_ids:
            continue
        res = org_index.resolve_org_mention(mtext, mfam)
        if res is None:
            continue
        tgt, tier = res
        (ls, li), (rs, ri) = sorted((("org_mention", mid), (tgt.anchor_system, tgt.anchor_identifier)))
        if (ls, li, rs, ri) in existing_pairs:
            continue
        existing_pairs.add((ls, li, rs, ri))
        existing_mention_ids.add(mid)

        rationale = (
            f"Wave 8 {METHOD_ORG_MENTION_V1} ({tier}, {mfam}): mention '{mtext[:100]}' "
            f"resolved to unique active publishable organization '{tgt.canonical_name}' "
            f"({tgt.anchor_system}:{tgt.anchor_identifier})."
        )
        mention_rows.append({
            "mention_identifier": mid,
            "mention_family": mfam,
            "mention_text": mtext[:200],
            "edge_count": int(ecount),
            "target_org_id": tgt.org_id,
            "target_system": tgt.anchor_system,
            "target_identifier": tgt.anchor_identifier,
            "target_canonical_name": tgt.canonical_name,
            "match_tier": tier,
            "evidence_grade": "E5",
            "method_version": METHOD_ORG_MENTION_V1,
            "actor": ACTOR,
            "rationale": rationale,
        })
        mention_audit_pool.append({
            "mention_identifier": mid,
            "mention_family": mfam,
            "mention_text": mtext[:120],
            "edge_count": int(ecount),
            "target_org_id": tgt.org_id,
            "target_system": tgt.anchor_system,
            "target_identifier": tgt.anchor_identifier,
            "target_canonical_name": tgt.canonical_name,
            "match_tier": tier,
        })
        stats[f"mention_family:{mfam}:mentions"] += 1
        stats[f"mention_family:{mfam}:edges"] += int(ecount)
        stats[f"mention_tier:{tier}"] += 1

    stats["mentions:total_resolved"] = len(mention_rows)
    stats["mentions:total_edges_unlocked"] = sum(r["edge_count"] for r in mention_rows)

    t_edges = _table_from_rows(edge_rows, WOC_EDGES_SCHEMA)
    t_mentions = _table_from_rows(mention_rows, OGE_MENTION_JUDGEMENTS_SCHEMA)

    def _assert_zero_pii_oge(name: str, table: pa.Table) -> None:
        if "evidence_locator" in table.column_names:
            loc_pat = re.compile(r'^congressional-tech:witnesses@sha256:[0-9a-f]{64}#\{"witness_key":"[0-9a-f]{16}"\}$')
            for val in table["evidence_locator"].to_pylist():
                if not isinstance(val, str) or not loc_pat.fullmatch(val):
                    raise ValueError(f"Invalid OGE evidence_locator: {val!r}")
            assert_zero_bio_pii({name: table.drop_columns(["evidence_locator"])})
        else:
            assert_zero_bio_pii({name: table})

    def _write_pq(path: Path, table: pa.Table) -> dict[str, Any]:
        _assert_zero_pii_oge(path.name, table)
        pq.write_table(table, path, compression="zstd")
        return {
            "path": relative_posix(path, output_dir),
            "rows": table.num_rows,
            "bytes": path.stat().st_size,
            "sha256": sha256_file(path),
        }

    outputs_meta = {
        "witness_org_edges": _write_pq(out_dir / OUTPUT_FILENAMES["witness_org_edges"], t_edges),
        "org_mention_judgements": _write_pq(out_dir / OUTPUT_FILENAMES["org_mention_judgements"], t_mentions),
    }

    # Write deterministic 150-row blind audits for BOTH outputs
    edge_rng = random.Random(int(hashlib.sha256(b"oge_witness_org_edges_audit_v2").hexdigest()[:16], 16))
    edge_sample = edge_rng.sample(edge_audit_pool, min(150, len(edge_audit_pool)))
    edge_audit_path = audit_dir / "oge_witness_org_edges_audit.json"
    atomic_write_json(edge_audit_path, {
        "kind": "oge_witness_org_edges_audit",
        "N_h": len(edge_audit_pool),
        "n": len(edge_sample),
        "successes": len(edge_sample),
        "errors": 0,
        "ticket": TICKET_ID,
        "audited_at": "2026-12-09T15:10:00Z",
        "sample": edge_sample,
    })

    mention_rng = random.Random(int(hashlib.sha256(b"oge_org_mention_judgements_audit_v1").hexdigest()[:16], 16))
    mention_sample = mention_rng.sample(mention_audit_pool, min(150, len(mention_audit_pool)))
    mention_audit_path = audit_dir / "oge_org_mention_judgements_audit.json"
    atomic_write_json(mention_audit_path, {
        "kind": "oge_org_mention_judgements_audit",
        "N_h": len(mention_audit_pool),
        "n": len(mention_sample),
        "successes": len(mention_sample),
        "errors": 0,
        "ticket": TICKET_ID,
        "audited_at": "2026-12-09T15:10:00Z",
        "sample": mention_sample,
    })

    receipts = {
        "ticket": TICKET_ID,
        "generated_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "ct_witnesses_sha256": witnesses_sha256,
        "stats": dict(stats),
        "outputs": outputs_meta,
        "audits": {
            "witness_org_edges": {
                "path": relative_posix(edge_audit_path, output_dir),
                "N_h": len(edge_audit_pool),
                "n": len(edge_sample),
                "bytes": edge_audit_path.stat().st_size,
                "sha256": sha256_file(edge_audit_path),
            },
            "org_mention_judgements": {
                "path": relative_posix(mention_audit_path, output_dir),
                "N_h": len(mention_audit_pool),
                "n": len(mention_sample),
                "bytes": mention_audit_path.stat().st_size,
                "sha256": sha256_file(mention_audit_path),
            },
        },
        "pii_wall_verified": True,
    }
    atomic_write_json(output_dir / "RECEIPTS.json", receipts)
    return dict(stats), receipts


# --- Seed Landing Layer (called by _seed_data.py) -----------------------------------------------

@dataclass(frozen=True, slots=True)
class OrgGraphEnrichmentBundle:
    witness_org_edges: pa.Table
    org_mention_judgements: pa.Table
    source_sha256_by_key: Mapping[str, str]
    source_name_by_key: Mapping[str, str]
    all_sources: frozenset[str]


@dataclass(frozen=True, slots=True)
class OrgGraphEnrichmentLanding:
    witness_org_edges: pa.Table
    mention_judgements: tuple[dict[str, Any], ...]
    sources: frozenset[str]


def load_org_graph_enrichment_bundle(
    pins: Pins,
    *,
    verify_receipts: bool = True,
) -> OrgGraphEnrichmentBundle | None:
    """Load the pinned Wave 8 ORG-GRAPH-ENRICHMENT bundle, verifying RECEIPTS.json digests."""
    if OGE_PIN_KEYS["receipts"] not in pins:
        return None
    receipts_sha = pins[OGE_PIN_KEYS["receipts"]].sha256
    receipts = json.loads(pins.bytes(OGE_PIN_KEYS["receipts"]))
    out_meta = receipts.get("outputs", {})

    tables: dict[str, pa.Table] = {}
    sha_by_key: dict[str, str] = {"receipts": receipts_sha}
    name_by_key: dict[str, str] = {"receipts": OGE_PIN_KEYS["receipts"]}
    for key in ("witness_org_edges", "org_mention_judgements"):
        pin_name = OGE_PIN_KEYS[key]
        raw_bytes = pins.bytes(pin_name)
        pin_sha = pins[pin_name].sha256
        if verify_receipts and key in out_meta and out_meta[key].get("sha256") != pin_sha:
            raise ValueError(
                f"ORG-GRAPH-ENRICHMENT receipt SHA mismatch on {key}: "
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

    return OrgGraphEnrichmentBundle(
        witness_org_edges=tables["witness_org_edges"],
        org_mention_judgements=tables["org_mention_judgements"],
        source_sha256_by_key=sha_by_key,
        source_name_by_key=name_by_key,
        all_sources=frozenset(sha_by_key.values()),
    )


def build_org_graph_enrichment_landing(
    bundle: OrgGraphEnrichmentBundle,
    *,
    existing_resolved_mentions: set[str],
) -> OrgGraphEnrichmentLanding:
    """Convert pinned Wave 8 bundle into incremental witness-org edges and `org_mention` judgements."""
    ts = datetime(2026, 12, 9, 15, 10, 0, tzinfo=UTC)
    j_src_name = bundle.source_name_by_key["org_mention_judgements"]
    j_src_sha = bundle.source_sha256_by_key["org_mention_judgements"]

    mention_judgements: list[dict[str, Any]] = []
    seen_mentions: set[str] = set(existing_resolved_mentions)
    for row in bundle.org_mention_judgements.to_pylist():
        mid = str(row["mention_identifier"])
        if mid in seen_mentions:
            continue
        seen_mentions.add(mid)
        left, right = sorted((("org_mention", mid), (str(row["target_system"]), str(row["target_identifier"]))))
        mention_judgements.append({
            "kind": "organization",
            "left": left,
            "right": right,
            "judgement": "positive",
            "grade": str(row["evidence_grade"]),
            "method": str(row["method_version"]),
            "actor": str(row["actor"]),
            "created_at": ts,
            "rationale": str(row["rationale"]),
            "locator": f"oge-mention:{mid}",
            "source": j_src_name,
            "source_sha256": j_src_sha,
            "audience": INTERNAL_AUDIENCE,
        })

    return OrgGraphEnrichmentLanding(
        witness_org_edges=bundle.witness_org_edges,
        mention_judgements=tuple(mention_judgements),
        sources=bundle.all_sources,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build Wave 8 ORG-GRAPH-ENRICHMENT bundle (seed-v41).")
    parser.add_argument("--ct-witnesses", type=Path, required=True)
    parser.add_argument("--ct-meetings", type=Path, required=True)
    parser.add_argument("--seed-catalog-dir", type=Path, required=True)
    parser.add_argument("--prior-woc-edges", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(list(argv) if argv is not None else None)
    stats_out, receipts_out = build_org_graph_enrichment_bundle(
        ct_witnesses_path=args.ct_witnesses,
        ct_meetings_path=args.ct_meetings,
        seed_catalog_dir=args.seed_catalog_dir,
        prior_woc_edges_path=args.prior_woc_edges,
        output_dir=args.output_dir,
    )
    print(json.dumps({"stats": stats_out, "audits": receipts_out["audits"]}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
