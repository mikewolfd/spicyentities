"""Shared authoritative federal agency resolver and corporate-name precision guard.

Used across Wave 2/3 connectors (`plum.py`, `cisa_gov.py`, `oira.py`, `epa_tri.py`,
`cms_owners.py`, `sec_capital.py`, `usac_erate.py`) to eliminate tiny duplicated
hardcoded agency maps and enforce consistent, zero-LLM, fail-closed precision rules:

1. **Authoritative Federal Agency Lookup:**
   - Unescapes HTML entities (`html.unescape`) before normalizing or splitting on `;`
     (fixing OPM Plum Book rows such as `AMERICA&#039;S HERITAGE ABROAD` and `&AMP;`).
   - Enforces the `ss-dr3d` hard invariant: CISA resolves STRICTLY to
     `federal_hierarchy_org:500044551` (or `regulations_gov_agency:CISA`), NEVER DHS
     FR agency ID `227` or `federal_agencies:homeland-security-department`.
   - Resolves against live `source/federal-agencies.parquet` (active rows have
     `status IS NULL OR UPPER(TRIM(status)) <> 'INACTIVE'`, never `status = 'active'`),
     augmented by verified 2026 official aliases including `OFFICE OF THE SECRETARY OF WAR`
     -> `defense-department`, EOP sub-offices (`OMB`, `ONDCP`, `USTR`, `OSTP`, `OA`),
     military departments (`NAVY`, `ARMY`, `AIR FORCE`), Office of Inspector General
     parent-agency fallback, independent agencies, and OIRA sub-office codes.

2. **Corporate Legal-Name Normalization & Generic-Token Guard:**
   - Canonicalizes equivalent legal endings (`corporation` -> `corp`, `incorporated` -> `inc`,
     `company` -> `co`, `limited` -> `ltd`, `l l c` -> `llc`, `l p` -> `lp`, `l l p` -> `llp`,
     `p l c` -> `plc`) without erasing legal-form distinctions across distinct entity forms.
   - Rejects generic/ambiguous token-only names (e.g., `National Holdings Inc`, `First General Bank`,
     `American Capital Group LLC`, `USA`, single weak words) and family/trust vehicles
     (`has_trust_or_family_marker`) from cross-state or bare-name corporate matching.
"""

from __future__ import annotations

import html
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import duckdb
import pyarrow.dataset as ds

from spicyentities.names import normalize_name, normalized_sql
from spicyentities.sec_owner_kind import has_trust_or_family_marker

# Hard ss-dr3d constants (RefSpec Agency Registry View 1.9 + seed-v66+).
CISA_FH_ANCHOR: tuple[str, str] = ("federal_hierarchy_org", "500044551")
CISA_REGS_GOV_ANCHOR: tuple[str, str] = ("regulations_gov_agency", "CISA")
CISA_NORMALIZED_NAMES: frozenset[str] = frozenset(
    {
        "cybersecurity and infrastructure security agency",
        "cybersecurity infrastructure security agency",
        "cisa",
    }
)

_WS_RE = re.compile(r"\s+")
_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_EOP_PREFIX_RE = re.compile(
    r"^executive office of the president\s+(?:-\s*)?(.+)$"
)
_OIG_SUFFIX_RE = re.compile(
    r"^(.+?)\s+office of (?:the )?inspector general$"
)
_OIG_PREFIX_RE = re.compile(
    r"^office of (?:the )?inspector general(?:\s+(?:for|of|at)\s+|\s*-\s*|\s+)(?:the\s+)?(.+)$"
)

# Verified against live source/federal-agencies.parquet (RefSpec Agency Registry View 1.9).
CURATED_FEDERAL_AGENCY_ALIASES: Mapping[str, tuple[str, str]] = {
    # CISA (ss-dr3d: NEVER DHS 227 / homeland-security-department)
    "cybersecurity and infrastructure security agency": CISA_FH_ANCHOR,
    "cybersecurity infrastructure security agency": CISA_FH_ANCHOR,
    "cisa": CISA_FH_ANCHOR,
    # Cabinet departments & 2026 official renamings / variants
    "department of agriculture": ("federal_agencies", "agriculture-department"),
    "u s department of agriculture": ("federal_agencies", "agriculture-department"),
    "us department of agriculture": ("federal_agencies", "agriculture-department"),
    "usda": ("federal_agencies", "agriculture-department"),
    "department of commerce": ("federal_agencies", "commerce-department"),
    "u s department of commerce": ("federal_agencies", "commerce-department"),
    "us department of commerce": ("federal_agencies", "commerce-department"),
    "department of defense": ("federal_agencies", "defense-department"),
    "u s department of defense": ("federal_agencies", "defense-department"),
    "us department of defense": ("federal_agencies", "defense-department"),
    "united states department of defense": ("federal_agencies", "defense-department"),
    "office of the secretary of defense": ("federal_agencies", "defense-department"),
    "office of the secretary of war": ("federal_agencies", "defense-department"),
    "department of war": ("federal_agencies", "defense-department"),
    "u s department of war": ("federal_agencies", "defense-department"),
    "us department of war": ("federal_agencies", "defense-department"),
    "secretary of war": ("federal_agencies", "defense-department"),
    "department of the navy": ("federal_agencies", "navy-department"),
    "dept of navy": ("federal_agencies", "navy-department"),
    "department of navy": ("federal_agencies", "navy-department"),
    "u s navy": ("federal_agencies", "navy-department"),
    "us navy": ("federal_agencies", "navy-department"),
    "department of the army": ("federal_agencies", "army-department"),
    "dept of army": ("federal_agencies", "army-department"),
    "department of army": ("federal_agencies", "army-department"),
    "u s army": ("federal_agencies", "army-department"),
    "us army": ("federal_agencies", "army-department"),
    "department of the air force": ("federal_agencies", "air-force-department"),
    "dept of air force": ("federal_agencies", "air-force-department"),
    "department of air force": ("federal_agencies", "air-force-department"),
    "u s air force": ("federal_agencies", "air-force-department"),
    "us air force": ("federal_agencies", "air-force-department"),
    "department of education": ("federal_agencies", "education-department"),
    "u s department of education": ("federal_agencies", "education-department"),
    "us department of education": ("federal_agencies", "education-department"),
    "department of energy": ("federal_agencies", "energy-department"),
    "u s department of energy": ("federal_agencies", "energy-department"),
    "us department of energy": ("federal_agencies", "energy-department"),
    "department of health and human services": (
        "federal_agencies",
        "health-and-human-services-department",
    ),
    "u s department of health and human services": (
        "federal_agencies",
        "health-and-human-services-department",
    ),
    "us department of health and human services": (
        "federal_agencies",
        "health-and-human-services-department",
    ),
    "department of homeland security": (
        "federal_agencies",
        "homeland-security-department",
    ),
    "u s department of homeland security": (
        "federal_agencies",
        "homeland-security-department",
    ),
    "us department of homeland security": (
        "federal_agencies",
        "homeland-security-department",
    ),
    "department of housing and urban development": (
        "federal_agencies",
        "housing-and-urban-development-department",
    ),
    "u s department of housing and urban development": (
        "federal_agencies",
        "housing-and-urban-development-department",
    ),
    "department of the interior": ("federal_agencies", "interior-department"),
    "u s department of the interior": ("federal_agencies", "interior-department"),
    "us department of the interior": ("federal_agencies", "interior-department"),
    "department of justice": ("federal_agencies", "justice-department"),
    "u s department of justice": ("federal_agencies", "justice-department"),
    "us department of justice": ("federal_agencies", "justice-department"),
    "department of labor": ("federal_agencies", "labor-department"),
    "u s department of labor": ("federal_agencies", "labor-department"),
    "us department of labor": ("federal_agencies", "labor-department"),
    "department of state": ("federal_agencies", "state-department"),
    "u s department of state": ("federal_agencies", "state-department"),
    "us department of state": ("federal_agencies", "state-department"),
    "department of transportation": ("federal_agencies", "transportation-department"),
    "u s department of transportation": (
        "federal_agencies",
        "transportation-department",
    ),
    "department of the treasury": ("federal_agencies", "treasury-department"),
    "u s department of the treasury": ("federal_agencies", "treasury-department"),
    "us department of the treasury": ("federal_agencies", "treasury-department"),
    "department of veterans affairs": (
        "federal_agencies",
        "veterans-affairs-department",
    ),
    "u s department of veterans affairs": (
        "federal_agencies",
        "veterans-affairs-department",
    ),
    # Executive Office of the President & EOP sub-offices
    "executive office of the president": (
        "federal_agencies",
        "executive-office-of-the-president",
    ),
    "eop": ("federal_agencies", "executive-office-of-the-president"),
    "white house office": ("federal_agencies", "the-white-house-office"),
    "the white house office": ("federal_agencies", "the-white-house-office"),
    "office of management and budget": (
        "federal_agencies",
        "management-and-budget-office",
    ),
    "omb": ("federal_agencies", "management-and-budget-office"),
    "office of national drug control policy": (
        "federal_agencies",
        "office-of-national-drug-control-policy",
    ),
    "ondcp": ("federal_agencies", "office-of-national-drug-control-policy"),
    "office of the united states trade representative": (
        "federal_agencies",
        "trade-representative-office-of-united-states",
    ),
    "office of the u s trade representative": (
        "federal_agencies",
        "trade-representative-office-of-united-states",
    ),
    "ustr": ("federal_agencies", "trade-representative-office-of-united-states"),
    "office of science and technology policy": (
        "federal_agencies",
        "science-and-technology-policy-office",
    ),
    "ostp": ("federal_agencies", "science-and-technology-policy-office"),
    "office of administration": (
        "federal_agencies",
        "administration-office-executive-office-of-the-president",
    ),
    # Independent agencies, boards, commissions & sub-agencies
    "environmental protection agency": (
        "federal_agencies",
        "environmental-protection-agency",
    ),
    "u s environmental protection agency": (
        "federal_agencies",
        "environmental-protection-agency",
    ),
    "epa": ("federal_agencies", "environmental-protection-agency"),
    "federal communications commission": (
        "federal_agencies",
        "federal-communications-commission",
    ),
    "fcc": ("federal_agencies", "federal-communications-commission"),
    "federal trade commission": ("federal_agencies", "federal-trade-commission"),
    "ftc": ("federal_agencies", "federal-trade-commission"),
    "general services administration": (
        "federal_agencies",
        "general-services-administration",
    ),
    "gsa": ("federal_agencies", "general-services-administration"),
    "national aeronautics and space administration": (
        "federal_agencies",
        "national-aeronautics-and-space-administration",
    ),
    "nasa": ("federal_agencies", "national-aeronautics-and-space-administration"),
    "office of personnel management": (
        "federal_agencies",
        "personnel-management-office",
    ),
    "opm": ("federal_agencies", "personnel-management-office"),
    "securities and exchange commission": (
        "federal_agencies",
        "securities-and-exchange-commission",
    ),
    "sec": ("federal_agencies", "securities-and-exchange-commission"),
    "small business administration": (
        "federal_agencies",
        "small-business-administration",
    ),
    "sba": ("federal_agencies", "small-business-administration"),
    "social security administration": (
        "federal_agencies",
        "social-security-administration",
    ),
    "ssa": ("federal_agencies", "social-security-administration"),
    "internal revenue service": ("federal_agencies", "internal-revenue-service"),
    "federal emergency management agency": (
        "federal_agencies",
        "federal-emergency-management-agency",
    ),
    "food and drug administration": (
        "federal_agencies",
        "food-and-drug-administration",
    ),
    "commodity futures trading commission": (
        "federal_agencies",
        "commodity-futures-trading-commission",
    ),
    "cftc": ("federal_agencies", "commodity-futures-trading-commission"),
    "consumer product safety commission": (
        "federal_agencies",
        "consumer-product-safety-commission",
    ),
    "u s consumer product safety commission": (
        "federal_agencies",
        "consumer-product-safety-commission",
    ),
    "cpsc": ("federal_agencies", "consumer-product-safety-commission"),
    "national endowment for the humanities": (
        "federal_agencies",
        "national-endowment-for-the-humanities",
    ),
    "neh": ("federal_agencies", "national-endowment-for-the-humanities"),
    "national science foundation": (
        "federal_agencies",
        "national-science-foundation",
    ),
    "nsf": ("federal_agencies", "national-science-foundation"),
    "national transportation safety board": (
        "federal_agencies",
        "national-transportation-safety-board",
    ),
    "ntsb": ("federal_agencies", "national-transportation-safety-board"),
    "national endowment for the arts": (
        "federal_agencies",
        "national-endowment-for-the-arts",
    ),
    "nea": ("federal_agencies", "national-endowment-for-the-arts"),
    "equal employment opportunity commission": (
        "federal_agencies",
        "equal-employment-opportunity-commission",
    ),
    "eeoc": ("federal_agencies", "equal-employment-opportunity-commission"),
    "u s agency for global media": (
        "federal_agencies",
        "united-states-agency-for-global-media",
    ),
    "united states agency for global media": (
        "federal_agencies",
        "united-states-agency-for-global-media",
    ),
    "usagm": ("federal_agencies", "united-states-agency-for-global-media"),
    "peace corps": ("federal_agencies", "peace-corps"),
    "nuclear regulatory commission": (
        "federal_agencies",
        "nuclear-regulatory-commission",
    ),
    "u s nuclear regulatory commission": (
        "federal_agencies",
        "nuclear-regulatory-commission",
    ),
    "nrc": ("federal_agencies", "nuclear-regulatory-commission"),
    "institute of museum and library services": (
        "federal_agencies",
        "institute-of-museum-and-library-services",
    ),
    "imls": ("federal_agencies", "institute-of-museum-and-library-services"),
    "federal energy regulatory commission": (
        "federal_agencies",
        "federal-energy-regulatory-commission",
    ),
    "ferc": ("federal_agencies", "federal-energy-regulatory-commission"),
    "advisory council on historic preservation": (
        "federal_agencies",
        "advisory-council-on-historic-preservation",
    ),
    "achp": ("federal_agencies", "advisory-council-on-historic-preservation"),
    "u s patent and trademark office": (
        "federal_agencies",
        "patent-and-trademark-office",
    ),
    "united states patent and trademark office": (
        "federal_agencies",
        "patent-and-trademark-office",
    ),
    "patent and trademark office": (
        "federal_agencies",
        "patent-and-trademark-office",
    ),
    "uspto": ("federal_agencies", "patent-and-trademark-office"),
    "federal labor relations authority": (
        "federal_agencies",
        "federal-labor-relations-authority",
    ),
    "flra": ("federal_agencies", "federal-labor-relations-authority"),
    "national labor relations board": (
        "federal_agencies",
        "national-labor-relations-board",
    ),
    "nlrb": ("federal_agencies", "national-labor-relations-board"),
    "merit systems protection board": (
        "federal_agencies",
        "merit-systems-protection-board",
    ),
    "mspb": ("federal_agencies", "merit-systems-protection-board"),
    "national credit union administration": (
        "federal_agencies",
        "national-credit-union-administration",
    ),
    "ncua": ("federal_agencies", "national-credit-union-administration"),
    "u s commission on civil rights": (
        "federal_agencies",
        "civil-rights-commission",
    ),
    "united states commission on civil rights": (
        "federal_agencies",
        "civil-rights-commission",
    ),
    "commission on civil rights": ("federal_agencies", "civil-rights-commission"),
    "usccr": ("federal_agencies", "civil-rights-commission"),
    "surface transportation board": (
        "federal_agencies",
        "surface-transportation-board",
    ),
    "stb": ("federal_agencies", "surface-transportation-board"),
    "u s access board": (
        "federal_agencies",
        "architectural-and-transportation-barriers-compliance-board",
    ),
    "u s access board architectural and transportation barriers compliance board": (
        "federal_agencies",
        "architectural-and-transportation-barriers-compliance-board",
    ),
    "architectural and transportation barriers compliance board": (
        "federal_agencies",
        "architectural-and-transportation-barriers-compliance-board",
    ),
    "atbcb": (
        "federal_agencies",
        "architectural-and-transportation-barriers-compliance-board",
    ),
    "american battle monuments commission": (
        "federal_agencies",
        "american-battle-monuments-commission",
    ),
    "abmc": ("federal_agencies", "american-battle-monuments-commission"),
    "federal maritime commission": (
        "federal_agencies",
        "federal-maritime-commission",
    ),
    "fmc": ("federal_agencies", "federal-maritime-commission"),
    "export import bank": ("federal_agencies", "export-import-bank"),
    "export import bank of the united states": (
        "federal_agencies",
        "export-import-bank",
    ),
    "exim": ("federal_agencies", "export-import-bank"),
    "u s international trade commission": (
        "federal_agencies",
        "international-trade-commission",
    ),
    "united states international trade commission": (
        "federal_agencies",
        "international-trade-commission",
    ),
    "international trade commission": (
        "federal_agencies",
        "international-trade-commission",
    ),
    "usitc": ("federal_agencies", "international-trade-commission"),
    "u s institute of peace": (
        "federal_agencies",
        "united-states-institute-of-peace",
    ),
    "united states institute of peace": (
        "federal_agencies",
        "united-states-institute-of-peace",
    ),
    "usip": ("federal_agencies", "united-states-institute-of-peace"),
    "pension benefit guaranty corporation": (
        "federal_agencies",
        "pension-benefit-guaranty-corporation",
    ),
    "pbgc": ("federal_agencies", "pension-benefit-guaranty-corporation"),
    "nuclear waste technical review board": (
        "federal_agencies",
        "nuclear-waste-technical-review-board",
    ),
    "federal reserve system": ("federal_agencies", "federal-reserve-system"),
    "board of governors of the federal reserve": (
        "federal_agencies",
        "federal-reserve-system",
    ),
    "board of governors of the federal reserve system": (
        "federal_agencies",
        "federal-reserve-system",
    ),
    "frs": ("federal_agencies", "federal-reserve-system"),
    "library of congress": ("federal_agencies", "library-of-congress"),
    "loc": ("federal_agencies", "library-of-congress"),
    "national archives and records administration": (
        "federal_agencies",
        "national-archives-and-records-administration",
    ),
    "nara": (
        "federal_agencies",
        "national-archives-and-records-administration",
    ),
    "government publishing office": (
        "federal_agencies",
        "government-publishing-office",
    ),
    "u s government publishing office": (
        "federal_agencies",
        "government-publishing-office",
    ),
    "gpo": ("federal_agencies", "government-publishing-office"),
    "consumer financial protection bureau": (
        "federal_agencies",
        "consumer-financial-protection-bureau",
    ),
    "cfpb": ("federal_agencies", "consumer-financial-protection-bureau"),
    "arctic research commission": (
        "federal_agencies",
        "arctic-research-commission",
    ),
    "federal mine safety and health review commission": (
        "federal_agencies",
        "federal-mine-safety-and-health-review-commission",
    ),
    "fmshrc": (
        "federal_agencies",
        "federal-mine-safety-and-health-review-commission",
    ),
    "barry goldwater scholarship and excellence in education foundation": (
        "federal_agencies",
        "barry-m-goldwater-scholarship-and-excellence-in-education-foundation",
    ),
    "barry m goldwater scholarship and excellence in education foundation": (
        "federal_agencies",
        "barry-m-goldwater-scholarship-and-excellence-in-education-foundation",
    ),
    "farm credit administration": (
        "federal_agencies",
        "farm-credit-administration",
    ),
    "morris k udall and stewart l udall foundation": (
        "federal_agencies",
        "morris-k-udall-and-stewart-l-udall-foundation",
    ),
    "tennessee valley authority": (
        "federal_agencies",
        "tennessee-valley-authority",
    ),
    "tva": ("federal_agencies", "tennessee-valley-authority"),
    "u s international development finance corporation": (
        "federal_agencies",
        "u-s-international-development-finance-corporation",
    ),
    "united states international development finance corporation": (
        "federal_agencies",
        "u-s-international-development-finance-corporation",
    ),
    "dfc": (
        "federal_agencies",
        "u-s-international-development-finance-corporation",
    ),
    "corporation for national and community service": (
        "federal_agencies",
        "corporation-for-national-and-community-service",
    ),
    "americorps": (
        "federal_agencies",
        "corporation-for-national-and-community-service",
    ),
    "federal deposit insurance corporation": (
        "federal_agencies",
        "federal-deposit-insurance-corporation",
    ),
    "fdic": ("federal_agencies", "federal-deposit-insurance-corporation"),
    "office of the director of national intelligence": (
        "federal_agencies",
        "national-intelligence-office-of-the-national-director",
    ),
    "office of the director for national intelligence": (
        "federal_agencies",
        "national-intelligence-office-of-the-national-director",
    ),
    "odni": (
        "federal_agencies",
        "national-intelligence-office-of-the-national-director",
    ),
    "federal housing finance agency": (
        "federal_agencies",
        "federal-housing-finance-agency",
    ),
    "fhfa": ("federal_agencies", "federal-housing-finance-agency"),
    "u s postal service": ("federal_agencies", "postal-service"),
    "united states postal service": ("federal_agencies", "postal-service"),
    "postal service": ("federal_agencies", "postal-service"),
    "usps": ("federal_agencies", "postal-service"),
    "commission of fine arts": ("federal_agencies", "commission-of-fine-arts"),
    "central intelligence agency": (
        "federal_agencies",
        "central-intelligence-agency",
    ),
    "cia": ("federal_agencies", "central-intelligence-agency"),
    "government accountability office": (
        "federal_agencies",
        "government-accountability-office",
    ),
    "u s government accountability office": (
        "federal_agencies",
        "government-accountability-office",
    ),
    "gao": ("federal_agencies", "government-accountability-office"),
    "architect of the capitol": ("federal_agencies", "architect-of-the-capitol"),
    "aoc": ("federal_agencies", "architect-of-the-capitol"),
    "administrative office of the united states courts": (
        "federal_agencies",
        "administrative-office-of-united-states-courts",
    ),
    "administrative office of united states courts": (
        "federal_agencies",
        "administrative-office-of-united-states-courts",
    ),
    "federal retirement thrift investment board": (
        "federal_agencies",
        "federal-retirement-thrift-investment-board",
    ),
    "frtib": ("federal_agencies", "federal-retirement-thrift-investment-board"),
    "presidio trust": ("federal_agencies", "presidio-trust"),
    "council of the inspectors general on integrity and efficiency": (
        "federal_agencies",
        "council-of-the-inspectors-general-on-integrity-and-efficiency",
    ),
    "cigie": (
        "federal_agencies",
        "council-of-the-inspectors-general-on-integrity-and-efficiency",
    ),
    "election assistance commission": (
        "federal_agencies",
        "election-assistance-commission",
    ),
    "u s election assistance commission": (
        "federal_agencies",
        "election-assistance-commission",
    ),
    "eac": ("federal_agencies", "election-assistance-commission"),
    "office of special counsel": ("federal_agencies", "special-counsel-office"),
    "u s office of special counsel": ("federal_agencies", "special-counsel-office"),
    "osc": ("federal_agencies", "special-counsel-office"),
    "office of government ethics": (
        "federal_agencies",
        "government-ethics-office",
    ),
    "u s office of government ethics": (
        "federal_agencies",
        "government-ethics-office",
    ),
    "oge": ("federal_agencies", "government-ethics-office"),
    "african development foundation": (
        "federal_agencies",
        "african-development-foundation",
    ),
    "united states african development foundation": (
        "federal_agencies",
        "african-development-foundation",
    ),
    "u s african development foundation": (
        "federal_agencies",
        "african-development-foundation",
    ),
    "federal mediation and conciliation service": (
        "federal_agencies",
        "federal-mediation-and-conciliation-service",
    ),
    "fmcs": ("federal_agencies", "federal-mediation-and-conciliation-service"),
    "committee for purchase from people who are blind or severely disabled": (
        "federal_agencies",
        "committee-for-purchase-from-people-who-are-blind-or-severely-disabled",
    ),
}

# Legislative & judicial anchors (enabled for CISA .gov; excluded for executive-only Plum/OIRA).
LEGISLATIVE_JUDICIAL_ALIASES: Mapping[str, tuple[str, str]] = {
    "united states senate": ("congressional_institution", "us-senate"),
    "u s senate": ("congressional_institution", "us-senate"),
    "united states house of representatives": (
        "congressional_institution",
        "us-house-of-representatives",
    ),
    "u s house of representatives": (
        "congressional_institution",
        "us-house-of-representatives",
    ),
    "united states congress": ("congressional_institution", "us-congress"),
    "supreme court of the united states": ("courtlistener_court", "scotus"),
}

# Explicit parent fallback ONLY for military departments and EOP sub-offices when the
# child slug is absent from a minimal base fixture (NEVER blurs unrelated agencies!).
_SUB_AGENCY_PARENT_FALLBACKS: Mapping[str, str] = {
    "navy-department": "defense-department",
    "army-department": "defense-department",
    "air-force-department": "defense-department",
    "management-and-budget-office": "executive-office-of-the-president",
    "office-of-national-drug-control-policy": "executive-office-of-the-president",
    "trade-representative-office-of-united-states": "executive-office-of-the-president",
    "science-and-technology-policy-office": "executive-office-of-the-president",
    "administration-office-executive-office-of-the-president": "executive-office-of-the-president",
    "the-white-house-office": "executive-office-of-the-president",
}

# OIRA sub-office codes verified against live EO 12866 holdings.
OIRA_EXTENDED_AGENCY_SLUGS: Mapping[str, str] = {
    "EE": "energy-efficiency-and-renewable-energy-office",
    "STATE": "state-department",
    "CPD": "housing-and-urban-development-department",
    "CUSTOMS": "u-s-customs-and-border-protection",
    "CPBSD": "committee-for-purchase-from-people-who-are-blind-or-severely-disabled",
    "OPE": "education-department",
    "CRT": "justice-department",
    "LA": "justice-department",
    "OSERS": "education-department",
    "OH": "housing-and-urban-development-department",
    "ONC": "health-and-human-services-department",
}

# Shared generic sub-office codes disambiguated strictly by authoritative 2-digit RIN agency prefix.
OIRA_RIN_PREFIX_DISAMBIG: Mapping[str, Mapping[str, str]] = {
    "OCR": {
        "09": "health-and-human-services-department",
        "18": "education-department",
        "11": "justice-department",
    },
    "OS": {
        "07": "defense-department",
        "09": "health-and-human-services-department",
        "10": "interior-department",
        "12": "labor-department",
        "21": "transportation-department",
    },
    "ADMIN": {
        "06": "commerce-department",
        "15": "treasury-department",
        "20": "environmental-protection-agency",
    },
}

_AMBIGUOUS_SHORT_NAMES: frozenset[str] = frozenset(
    {"ocr", "os", "oig", "admin", "office", "board", "commission", "service"}
)


def clean_agency_text(raw: object) -> str:
    """Unescape HTML entities (e.g. ``&#039;``, ``&AMP;``) and normalize whitespace before parsing."""
    if raw is None:
        return ""
    unescaped = html.unescape(str(raw).replace("\xa0", " "))
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", unescaped)).strip()


@dataclass(frozen=True, slots=True)
class FederalAgencyIndex:
    """Authoritative federal agency lookup index loaded from ``source/federal-agencies.parquet``."""

    by_norm_name: Mapping[str, tuple[str, str]] = field(default_factory=dict)
    by_short_name: Mapping[str, tuple[str, str]] = field(default_factory=dict)
    parent_by_slug: Mapping[str, str] = field(default_factory=dict)
    valid_slugs: frozenset[str] = field(default_factory=frozenset)


def _register_parquet_literal(
    con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path
) -> None:
    raw = str(parquet_path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(parquet_path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def load_federal_agency_index(
    base_tables: Mapping[str, Path],
    *,
    con: duckdb.DuckDBPyConnection | None = None,
) -> FederalAgencyIndex:
    """Load active federal agencies from ``base_tables['source/federal-agencies']``.

    Active rows in RefSpec's ``federal-agencies.parquet`` have ``status IS NULL`` (or any
    non-``INACTIVE`` status); inactive agencies carry ``status = 'INACTIVE'``.
    """
    fa_path = base_tables.get("source/federal-agencies")
    if fa_path is None or not Path(fa_path).is_file():
        return FederalAgencyIndex()

    owns_con = con is None
    if con is None:
        con = duckdb.connect(":memory:")
        con.execute("SET memory_limit = '512MB'")
        con.execute("SET threads = 2")
        con.execute("SET preserve_insertion_order = false")
    try:
        _register_parquet_literal(con, "_fa_ref_src", Path(fa_path))
        cols = {
            str(r[0]).lower(): str(r[0])
            for r in con.execute("DESCRIBE _fa_ref_src").fetchall()
        }
        if "agency_id" not in cols or "canonical_name" not in cols:
            return FederalAgencyIndex()
        short_col = cols["short_name"] if "short_name" in cols else "NULL::VARCHAR"
        parent_col = (
            cols["parent_agency_id"] if "parent_agency_id" in cols else "NULL::VARCHAR"
        )
        status_filter = (
            f"WHERE {cols['status']} IS NULL OR UPPER(TRIM(CAST({cols['status']} AS VARCHAR))) <> 'INACTIVE'"
            if "status" in cols
            else ""
        )
        rows = con.execute(
            f"""
            SELECT
                TRIM(CAST({cols['agency_id']} AS VARCHAR)) AS agency_id,
                TRIM(CAST({cols['canonical_name']} AS VARCHAR)) AS canonical_name,
                TRIM(COALESCE(CAST({short_col} AS VARCHAR), '')) AS short_name,
                TRIM(COALESCE(CAST({parent_col} AS VARCHAR), '')) AS parent_agency_id
            FROM _fa_ref_src
            {status_filter}
            """
        ).fetchall()
    finally:
        if owns_con:
            con.close()

    name_hits: dict[str, set[str]] = {}
    short_hits: dict[str, set[str]] = {}
    parent_by_slug: dict[str, str] = {}
    valid_slugs: set[str] = set()

    for slug_raw, cname_raw, short_raw, parent_raw in rows:
        slug = str(slug_raw or "").strip()
        if not slug:
            continue
        valid_slugs.add(slug)
        if parent_raw:
            parent_by_slug[slug] = str(parent_raw).strip()

        norm_c = normalize_name(clean_agency_text(cname_raw))
        if norm_c:
            variants = {norm_c}
            if norm_c.startswith("the "):
                variants.add(norm_c[4:])
            if norm_c.startswith("u s "):
                variants.add("united states " + norm_c[4:])
                variants.add("us " + norm_c[4:])
            elif norm_c.startswith("united states "):
                variants.add("u s " + norm_c[14:])
                variants.add("us " + norm_c[14:])
            for v in variants:
                if v:
                    name_hits.setdefault(v, set()).add(slug)

        norm_s = normalize_name(clean_agency_text(short_raw))
        if norm_s and len(norm_s) >= 2 and norm_s not in _AMBIGUOUS_SHORT_NAMES:
            short_hits.setdefault(norm_s, set()).add(slug)

    by_norm_name = {
        k: ("federal_agencies", next(iter(v)))
        for k, v in name_hits.items()
        if len(v) == 1
    }
    by_short_name = {
        k: ("federal_agencies", next(iter(v)))
        for k, v in short_hits.items()
        if len(v) == 1
    }
    return FederalAgencyIndex(
        by_norm_name=by_norm_name,
        by_short_name=by_short_name,
        parent_by_slug=parent_by_slug,
        valid_slugs=frozenset(valid_slugs),
    )


def _lookup_single_agency_norm(
    norm_text: str,
    *,
    index: FederalAgencyIndex | None,
    allow_legislative_judicial: bool,
    cisa_anchor: tuple[str, str],
) -> tuple[str, str] | None:
    if not norm_text:
        return None
    if norm_text in CISA_NORMALIZED_NAMES:
        return cisa_anchor
    if allow_legislative_judicial and norm_text in LEGISLATIVE_JUDICIAL_ALIASES:
        return LEGISLATIVE_JUDICIAL_ALIASES[norm_text]
    if norm_text in CURATED_FEDERAL_AGENCY_ALIASES:
        return CURATED_FEDERAL_AGENCY_ALIASES[norm_text]
    if index is not None:
        if hit := index.by_norm_name.get(norm_text):
            return hit
        if hit := index.by_short_name.get(norm_text):
            return hit
    return None


def resolve_federal_agency_anchor(
    candidates: Sequence[str],
    *,
    index: FederalAgencyIndex | None = None,
    base_anchors: set[tuple[str, str]] | frozenset[tuple[str, str]] | None = None,
    has_base: bool = False,
    allow_oig_parent: bool = True,
    allow_eop_suboffice_strip: bool = True,
    allow_legislative_judicial: bool = False,
    cisa_anchor: tuple[str, str] = CISA_FH_ANCHOR,
) -> tuple[str, str] | None:
    """Resolve agency/sub-agency name candidates to an authoritative federal anchor.

    Checks candidates in order (pass sub-agency/organization before parent agency so CISA
    always resolves to ``federal_hierarchy_org:500044551`` and NEVER DHS ``227``).
    Applies HTML unescaping, curated 2026 aliases (including ``OFFICE OF THE SECRETARY OF WAR``),
    live ``federal-agencies.parquet`` lookup, EOP sub-office stripping, and OIG parent fallback.
    """

    def _validate_base(anchor: tuple[str, str] | None) -> tuple[str, str] | None:
        if anchor is None:
            return None
        if not has_base or base_anchors is None:
            return anchor
        if anchor in base_anchors:
            return anchor
        # Safe parent fallback strictly for military departments / EOP sub-offices when a
        # minimal test base contains only the parent cabinet slug.
        if anchor[0] == "federal_agencies":
            parent_slug = _SUB_AGENCY_PARENT_FALLBACKS.get(anchor[1])
            if parent_slug and ("federal_agencies", parent_slug) in base_anchors:
                return ("federal_agencies", parent_slug)
        return None

    for raw_cand in candidates:
        cleaned = clean_agency_text(raw_cand)
        if not cleaned:
            continue
        base_norms: list[str] = []
        if "&" in cleaned:
            n_and = normalize_name(cleaned.replace("&", " and "))
            if n_and:
                base_norms.append(n_and)
        n_raw = normalize_name(cleaned)
        if n_raw and n_raw not in base_norms:
            base_norms.append(n_raw)
        if not base_norms:
            continue

        # Build ordered deterministic lookup variants for this candidate.
        probes: list[str] = []
        oig_parent_fallbacks: list[str] = []
        for norm in base_norms:
            probes.append(norm)
            if norm.startswith("the "):
                probes.append(norm[4:])
            if norm.startswith("u s "):
                probes.append("united states " + norm[4:])
            elif norm.startswith("us "):
                probes.append("u s " + norm[3:])
                probes.append("united states " + norm[3:])
            elif norm.startswith("united states "):
                probes.append("u s " + norm[14:])

            if allow_eop_suboffice_strip:
                if m_eop := _EOP_PREFIX_RE.match(norm):
                    sub = m_eop.group(1).strip()
                    if sub:
                        probes.append(sub)

            if allow_oig_parent:
                parent_part = ""
                if m_oig := _OIG_SUFFIX_RE.match(norm):
                    parent_part = m_oig.group(1).strip()
                elif m_oig_pre := _OIG_PREFIX_RE.match(norm):
                    parent_part = m_oig_pre.group(1).strip()
                if parent_part:
                    # P2-2: Probe dedicated inverted/direct OIG entries BEFORE falling back to parent!
                    probes.append(f"office of inspector general {parent_part}")
                    probes.append(f"office of the inspector general {parent_part}")
                    probes.append(f"{parent_part} office of inspector general")
                    oig_parent_fallbacks.append(parent_part)
                    if parent_part.startswith("u s "):
                        oig_parent_fallbacks.append("united states " + parent_part[4:])
                    elif parent_part.startswith("us "):
                        oig_parent_fallbacks.append("u s " + parent_part[3:])

        probes.extend(oig_parent_fallbacks)

        for probe in dict.fromkeys(probes):
            # P1-3: Fail-closed ss-dr3d lock — CISA must NEVER fall through to a later
            # candidate (such as parent DHS) if the CISA anchor is absent from base_anchors!
            if probe in CISA_NORMALIZED_NAMES:
                return _validate_base(cisa_anchor)
            hit = _lookup_single_agency_norm(
                probe,
                index=index,
                allow_legislative_judicial=allow_legislative_judicial,
                cisa_anchor=cisa_anchor,
            )
            validated = _validate_base(hit)
            if validated is not None:
                return validated

    return None


# ---------------------------------------------------------------------------
# Shared Corporate Legal-Name Normalization & Generic-Token Guard
# ---------------------------------------------------------------------------

_LEGAL_FORM_CANONICAL: tuple[tuple[str, str], ...] = (
    (" corporation", " corp"),
    (" incorporated", " inc"),
    (" company", " co"),
    (" limited", " ltd"),
    (" l l c", " llc"),
    (" l l p", " llp"),
    (" l p", " lp"),
    (" p l c", " plc"),
    (" n a", " na"),
)

_LEGAL_SUFFIX_TOKENS: frozenset[str] = frozenset(
    {
        "inc",
        "incorporated",
        "corp",
        "corporation",
        "llc",
        "llp",
        "lp",
        "ltd",
        "limited",
        "co",
        "company",
        "plc",
        "pc",
        "pa",
        "pllc",
        "na",
        "sa",
        "ag",
        "nv",
        "bv",
        "gmbh",
        "sarl",
    }
)

# High-collision generic organization tokens that CANNOT stand alone as the sole
# distinguishing vocabulary of a cross-state or bare-name corporate match!
_GENERIC_ORG_TOKENS: frozenset[str] = frozenset(
    {
        "a",
        "all",
        "america",
        "american",
        "and",
        "assoc",
        "associates",
        "association",
        "atlantic",
        "bank",
        "board",
        "capital",
        "care",
        "center",
        "central",
        "charitable",
        "church",
        "city",
        "clinic",
        "club",
        "coalition",
        "commercial",
        "commission",
        "committee",
        "communications",
        "community",
        "consolidated",
        "consulting",
        "continental",
        "council",
        "county",
        "credit",
        "department",
        "development",
        "district",
        "east",
        "eastern",
        "education",
        "educational",
        "electric",
        "energy",
        "enterprise",
        "enterprises",
        "equity",
        "federal",
        "financial",
        "first",
        "for",
        "foundation",
        "fund",
        "funding",
        "funds",
        "general",
        "global",
        "group",
        "health",
        "healthcare",
        "holding",
        "holdings",
        "hospital",
        "hospitals",
        "in",
        "independent",
        "industrial",
        "industries",
        "industry",
        "information",
        "institute",
        "insurance",
        "international",
        "investment",
        "investments",
        "investors",
        "library",
        "life",
        "local",
        "management",
        "medical",
        "midwest",
        "mutual",
        "national",
        "network",
        "new",
        "none",
        "north",
        "northern",
        "of",
        "office",
        "on",
        "operations",
        "org",
        "organization",
        "other",
        "pacific",
        "partner",
        "partners",
        "partnership",
        "plan",
        "plans",
        "power",
        "premier",
        "private",
        "public",
        "regional",
        "resources",
        "school",
        "schools",
        "securities",
        "security",
        "service",
        "services",
        "society",
        "solutions",
        "south",
        "southern",
        "state",
        "states",
        "strategic",
        "supply",
        "system",
        "systems",
        "technologies",
        "technology",
        "telecom",
        "telecommunications",
        "the",
        "trust",
        "union",
        "united",
        "unknown",
        "us",
        "usa",
        "ventures",
        "water",
        "west",
        "western",
        "worldwide",
    }
)


def corp_match_key(raw: str | None) -> str:
    """Normalize a corporate name and canonicalize standard trailing legal endings."""
    norm = normalize_name(raw or "")
    if not norm:
        return ""
    # Apply up to two passes so nested suffixes like "co limited" -> "co ltd" normalize cleanly.
    for _ in range(2):
        changed = False
        for full, short in _LEGAL_FORM_CANONICAL:
            if norm.endswith(full):
                norm = norm.removesuffix(full) + short
                changed = True
                break
        if not changed:
            break
    return norm


def corp_stem_key(raw: str | None) -> str:
    """Return ``corp_match_key`` with trailing legal-form suffix tokens stripped (for controlled fallback)."""
    key = corp_match_key(raw)
    if not key:
        return ""
    tokens = key.split()
    while len(tokens) > 1 and tokens[-1] in _LEGAL_SUFFIX_TOKENS:
        tokens.pop()
    return " ".join(tokens)


def corp_match_key_sql(expr: str) -> str:
    """Exact DuckDB SQL twin of ``corp_match_key`` for bounded-memory SQL SEMI JOINs."""
    cur = normalized_sql(expr)
    for _ in range(2):
        for full, short in _LEGAL_FORM_CANONICAL:
            cur = f"regexp_replace({cur}, '{full}$', '{short}')"
    return cur


def corp_stem_key_sql(expr: str) -> str:
    """Exact DuckDB SQL twin of ``corp_stem_key`` for bounded-memory SQL SEMI JOINs."""
    cur = corp_match_key_sql(expr)
    suffix_pat = "|".join(sorted(_LEGAL_SUFFIX_TOKENS))
    for _ in range(2):
        cur = f"regexp_replace({cur}, '^(.+?) (?:{suffix_pat})$', '\\1')"
    return cur


def is_safe_corporate_match_name(raw: str | None) -> bool:
    """Return True iff ``raw`` is specific enough for unambiguous corporate name resolution.

    Fail-closed guard: rejects empty strings, numeric-only strings, trust/family vehicles,
    single short tokens (< 4 chars), and names composed solely of generic corporate/geographic
    tokens (e.g., ``National Holdings Inc``, ``American Capital Group LLC``, ``First General Bank``).
    """
    if not raw or not str(raw).strip():
        return False
    text = str(raw).strip()
    if has_trust_or_family_marker(text):
        return False
    norm = corp_match_key(text)
    if not norm or norm.isdigit():
        return False
    tokens = norm.split()
    non_suffix = [t for t in tokens if t not in _LEGAL_SUFFIX_TOKENS]
    if not non_suffix:
        return False
    # Reject single short token (< 4 chars, e.g. "abc", "usa", "co") to prevent acronym collisions.
    if len(non_suffix) == 1 and len(non_suffix[0]) < 4:
        return False
    # Require at least one distinctive (non-generic) token of length >= 2.
    distinctive = [
        t for t in non_suffix if t not in _GENERIC_ORG_TOKENS and len(t) >= 2 and not t.isdigit()
    ]
    return bool(distinctive)


__all__ = [
    "CISA_FH_ANCHOR",
    "CISA_NORMALIZED_NAMES",
    "CISA_REGS_GOV_ANCHOR",
    "CURATED_FEDERAL_AGENCY_ALIASES",
    "LEGISLATIVE_JUDICIAL_ALIASES",
    "OIRA_EXTENDED_AGENCY_SLUGS",
    "OIRA_RIN_PREFIX_DISAMBIG",
    "FederalAgencyIndex",
    "clean_agency_text",
    "corp_match_key",
    "corp_match_key_sql",
    "corp_stem_key",
    "corp_stem_key_sql",
    "is_safe_corporate_match_name",
    "load_federal_agency_index",
    "resolve_federal_agency_anchor",
]
