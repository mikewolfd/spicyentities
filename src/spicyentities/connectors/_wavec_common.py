"""Shared fail-closed statutory walls, privacy filters, and DuckDB helpers for Wave C connectors.

Enforces three non-negotiable cross-cutting walls across every Wave C connector:
1. ``52 U.S.C. 30111(a)(4)`` donor/receipt wall (fail-closed ``StatutoryWallViolationError``
   on ``fec_receipts``, ``fec_inaugural_donations``, ``irs527_contributions``,
   ``fec_intercommittee_transactions``, ``fec_bundled_contributions``, ``itcont``,
   ``dime``, ``org_committee_links``, and any contributor/donor/bundler columns).
2. ``5 U.S.C. 13107`` & Daniel Anderl Judicial Security and Privacy Act wall (fail-closed
   ``StatutoryWallViolationError`` on ``court_financial_disclosure*``,
   ``house_disclosures``, ``senate_disclosures``, ``executive_disclosures``,
   ``oge*``, ``*ptr*``, and any judicial home-address/PII fields).
3. Natural-person privacy wall (strict org-only corporate/institutional filtering,
   payroll exclusion, clinician exclusion, consumer bankruptcy exclusion, and
   ``ein`` / ``cms_ccn`` never-merge-key hygiene).
"""

from __future__ import annotations

import fnmatch
import hashlib
import json
import re
from collections.abc import Iterator, Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from spicyentities.connector_engine import StatutoryWallViolationError
from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorInputPin,
    ConnectorOutput,
    validate_arrow_table_schema,
)
from spicyentities.names import normalize_name
from spicyentities.precision import org_precision_gate
from spicyentities.relationships import NO_VALUE_NAMES

# ---------------------------------------------------------------------------
# Statutory Wall Layer 1: Forbidden Table & Column Patterns (FAIL-CLOSED)
# ---------------------------------------------------------------------------

FORBIDDEN_52_USC_TABLE_PATTERNS: tuple[str, ...] = (
    "*fec_receipt*",
    "*fec_contribution*",
    "*fec_individual*",
    "*fec_inaugural_donation*",
    "*fec_intercommittee_transaction*",
    "*fec_bundled_contribution*",
    "*irs527_contribution*",
    "*irs527_form8872*",
    "*itcont*",
    "*indiv*",
    "*schedule_a*",
    "*sched_a*",
    "*org_committee_links*",
    "*dime*",
    "*donor*",
    "*bundler*",
)

FORBIDDEN_52_USC_COLUMNS: frozenset[str] = frozenset({
    "contributor_name",
    "contributor_first_name",
    "contributor_last_name",
    "contributor_employer",
    "contributor_occupation",
    "contributor_street_1",
    "contributor_street_2",
    "contribution_receipt_amount",
    "contribution_receipt_date",
    "contribution_amount",
    "contribution_date",
    "donor_name",
    "donor_first_name",
    "donor_last_name",
    "bundler_name",
    "indiv_name",
    "receipt_amount",
    "sched_a_id",
    "total_sched_a",
})

FORBIDDEN_5_USC_DISCLOSURE_TABLE_PATTERNS: tuple[str, ...] = (
    "*court_financial_disclosure*",
    "*financial_disclosure*",
    "*house_disclosure*",
    "*senate_disclosure*",
    "*executive_disclosure*",
    "*oge_*",
    "*_ptr_*",
    "*ptr_filing*",
    "*ptr_transaction*",
)

FORBIDDEN_5_USC_DISCLOSURE_COLUMNS: frozenset[str] = frozenset({
    "disclosure_year",
    "investment_description",
    "investment_value",
    "spousal_income",
    "reimbursement_source",
    "gift_source",
    "gift_value",
    "debt_creditor",
    "home_address",
    "residential_address",
    "residence_address",
    "personal_email",
    "personal_phone",
    "home_phone",
    "ssn",
    "social_security_number",
    "date_of_birth",
    "dob",
    "spouse_name",
    "dependent_name",
})

JUDICIAL_PII_OUTPUT_RE = re.compile(
    r"(?i)(\b(home\s+address|residential\s+address|residence\s+address|street\s+address|"
    r"personal\s+pii|ssn|social\s+security\s+(?:no\.?|num(?:ber)?|card)|date\s+of\s+birth|"
    r"dob\s*[:=]|home_address|personal_phone|spouse_name|dependent_name)\b|"
    r"\bsocial\s+security\s*#|"
    r"[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,})"
)

# ---------------------------------------------------------------------------
# Hygiene, EIN, Corporate/Institutional & Natural-Person Detection (P0-1)
# ---------------------------------------------------------------------------

_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")
_REMOTE_SCHEME_RE = re.compile(r"(?i)^(?:https?|s3|r2|gs|ftp)://")
_EMAIL_RE = re.compile(r"[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}", re.I)
_EIN_DIGITS_RE = re.compile(r"^[0-9]{9}$")
_PLACEHOLDER_EINS: frozenset[str] = frozenset({
    "000000000",
    "111111111",
    "222222222",
    "333333333",
    "444444444",
    "555555555",
    "666666666",
    "777777777",
    "888888888",
    "999999999",
    "123456789",
    "987654321",
})

_NO_VALUE_SET: frozenset[str] = frozenset(NO_VALUE_NAMES)

NATURAL_PERSON_ORG_PLACEHOLDERS: frozenset[str] = _NO_VALUE_SET | frozenset({
    "individual",
    "private individual",
    "self",
    "myself",
    "me",
    "citizen",
    "private citizen",
    "concerned citizen",
    "us citizen",
    "american citizen",
    "personal",
    "private",
    "private person",
    "person",
    "resident",
    "voter",
    "taxpayer",
    "consumer",
    "customer",
    "patient",
    "public",
    "general public",
    "member of the public",
    "public citizen",
    "anonymous",
    "anon",
    "retired",
    "retiree",
    "student",
    "graduate student",
    "homeowner",
    "parent",
    "mother",
    "father",
    "grandparent",
    "family",
    "household",
    "unemployed",
    "freelance",
    "freelancer",
    "independent",
    "self employed",
    "consultant",
    "teacher",
    "educator",
    "professor",
    "doctor",
    "physician",
    "nurse",
    "attorney",
    "lawyer",
    "engineer",
    "farmer",
    "rancher",
    "veteran",
    "volunteer",
    "worker",
    "employee",
    "small business owner",
    "business owner",
    "owner",
    "no organization",
    "no affiliation",
    "unaffiliated",
    "not affiliated",
    "none applicable",
    "other",
    "individual comment",
    "individual commenter",
    "private party",
    "see statement",
    "see schedule attached",
    "see attached",
    "see attached schedule",
    "see attached statement",
})

# P0-1: STRICT legal designators & unambiguous institutional entity nouns ONLY.
# Explicitly excludes ambiguous surname / state-abbr / generic words:
# (no `law`, `church`, `bank`, `trust`, `power`, `press`, `freedom`, `justice`,
# `counsel`, `watch`, `action`, `center`, `citizens`, `nurses`, `teachers`,
# `farmers`, `co`, `pa`, `pc`, `sc`, `na`, `lab`, `club`, `media`, `data`,
# `group`, `service`, `office`, `league`, `firm`, `legal`, `attorneys`).
LEGAL_DESIGNATOR_TOKENS: frozenset[str] = frozenset({
    "llc", "llp", "lp", "pllc", "plc", "inc", "incorporated", "corp", "corporation",
    "ltd", "limited", "company", "companies",
    "association", "assn", "assoc", "foundation", "fdn", "fndn", "institute", "inst",
    "university", "univ", "college", "school", "academy", "seminary", "conservatory",
    "hospital", "hospitals", "healthcare", "clinic", "clinics",
    "federation", "coalition", "council", "society", "committee", "pac", "superpac",
    "endowment", "bancorp", "bancshares", "holdings", "ventures",
    "enterprises", "enterprise", "solutions", "technologies", "technology",
    "telecommunications", "telecom", "communications", "broadband", "broadcasting",
    "publishing", "pharmaceutical", "pharmaceuticals", "pharma", "therapeutics",
    "biotech", "biosciences", "laboratories", "industries", "manufacturing", "mfg",
    "utilities", "aerospace", "airlines", "railroad", "railway", "logistics",
    "transportation", "automotive", "construction", "engineering", "architects",
    "insurance", "assurance", "indemnity", "cooperative", "coop",
    "alliance", "chamber", "board", "bureau", "department", "dept", "agency",
    "administration", "organization", "organisation",
    "authority", "commission", "district", "ministry", "government",
    "municipality", "borough", "township", "parish", "commonwealth",
    "tribe", "tribal", "diocese", "archdiocese", "guild", "clearinghouse",
    "registry", "observatory", "museum", "library", "symphony",
    "software", "analytics", "consulting", "strategies", "advocacy",
    "partnership", "associates", "partners", "brotherhood", "union", "unions",
    "syndicate", "consortium", "networks", "systems", "services", "svcs",
    "management", "mgmt", "investments", "advisors", "advisers", "realty",
    "properties", "motors", "chemicals", "petroleum",
})

# High-precision corporate/entity suffix tokens for last-first comma override ONLY.
_STRICT_TRAILING_CORP_RE = re.compile(
    r"(?i)(?:\b(?:llc|llp|pllc|plc|inc\.?|incorporated|corp\.?|corporation|ltd\.?|limited|"
    r"l\.l\.c\.?|l\.l\.p\.?|l\.p\.?|p\.c\.|p\.a\.|n\.a\.|s\.c\.)\s*$|&\s+co\.?\s*$)"
)

# Multi-word institutional compound phrases (handles Bank/Church/Law/League/Center safely
# without false-matching surnames like "John Church", "Mary Bank", "David Law", "John League").
_INSTITUTIONAL_COMPOUND_RE = re.compile(
    r"(?i)(?:"
    r"\b(?:city|county|state|town|village|borough|township|parish|commonwealth)\s+of\s+\S+"
    r"|\b(?:law\s+(?:firm|office|offices|group|center|clinic)|attorneys\s+at\s+law|counselors\s+at\s+law|"
    r"legal\s+(?:aid|defense|services|center|group|foundation|clinic))\b"
    r"|\b(?:national\s+bank|savings\s+bank|trust\s+company|credit\s+union|federal\s+credit|bank\s+of\s+\S+|"
    r"first\s+\S+\s+bank|\S+\s+bank\s*,?\s*n\.a\.?)\b"
    r"|\b(?:medical\s+center|health\s+(?:center|system|plan|care)|cancer\s+center|research\s+center|"
    r"policy\s+center|civic\s+center|action\s+fund|defense\s+fund|victory\s+fund|media\s+group|"
    r"consulting\s+group|advisory\s+group|financial\s+group|energy\s+group|health\s+group)\b"
    r"|\b(?:league\s+of\s+\S+|urban\s+league|anti-defamation\s+league|first\s+baptist\s+church|"
    r"catholic\s+church|methodist\s+church|lutheran\s+church|presbyterian\s+church|"
    r"episcopal\s+church|united\s+church\s+of)\b"
    r"|\b(?:chamber\s+of\s+commerce|board\s+of\s+\S+|department\s+of\s+\S+|office\s+of\s+\S+|"
    r"university\s+of\s+\S+|college\s+of\s+\S+|school\s+of\s+\S+)\b"
    r"|&\s+co\.?\s*$"
    r"|\b(?:p\.c\.|p\.a\.|n\.a\.|s\.c\.)\s*$"
    r")"
)

_KNOWN_INSTITUTIONAL_ACRONYMS: frozenset[str] = frozenset({
    "AARP", "ABA", "ACC", "ACLI", "ACLU", "ACP", "AFPM", "AFSCME", "AFT",
    "AHA", "AHIP", "AMA", "APCIA", "API", "BCBSA", "BIO", "BPI", "BSA",
    "CTA", "CTIA", "CWA", "EEI", "EFF", "EPIC", "IBEW", "IBM", "ICBA",
    "ICI", "NAACP", "NADA", "NAM", "NCTA", "NEA", "NEI", "NFIB", "NMA",
    "NRA", "NRF", "PHRMA", "SEIA", "SEIU", "SIA", "SIFMA", "UAW", "USTELECOM",
})

# Explicit law-firm suffixes & multi-word phrases (P0-1: rejects solo individuals & married couples).
_LAW_FIRM_SUFFIX_RE = re.compile(
    r"(?i)(?:\b(?:llp|pllc|l\.l\.p\.?|p\.l\.l\.c\.?|p\.c\.|p\.a\.)\s*$|"
    r"\b(?:law\s+(?:firm|office|offices|group|partners|llp|llc|pllc)|"
    r"attorneys\s+at\s+law|counselors\s+at\s+law|legal\s+(?:group|services|aid|defense|clinic)|"
    r"&\s+(?:associates|partners)\b))"
)

# Personal title prefix (NEVER overridden by any token!).
_TITLE_PREFIX_RE = re.compile(
    r"^(?:mr|mrs|ms|miss|mx|dr|prof|rev|fr|pastor|rabbi|hon|sen|rep|gov|amb|gen|col|capt|lt|sgt)\.?\s+",
    re.I,
)
# Married couple / joint individual pattern ("Mr. & Mrs. Doe", "John & Mary Smith", "John and Mary Smith").
_MARRIED_COUPLE_TITLE_RE = re.compile(
    r"^(?:mr|mrs|ms|dr)\.?\s*(?:&|and)\s*(?:mr|mrs|ms|dr)\.?\s+",
    re.I,
)
_JOINT_PERSONAL_NAME_RE = re.compile(
    r"^[A-Za-z][A-Za-z'-]{1,20}\s+(?:&|and)\s+[A-Za-z][A-Za-z'-]{1,20}\s+[A-Za-z][A-Za-z'-]{1,24}$",
    re.I,
)
# "SMITH, JOHN" / "BANK, JOHN" / "CHURCH, MARY A." / "SMITH, JOHN & MARY"
_LAST_FIRST_COMMA_RE = re.compile(
    r"^[A-Za-z][A-Za-z'-]{1,28},\s+[A-Za-z][A-Za-z'-]{1,24}"
    r"(?:\s+(?:&|and)\s+[A-Za-z][A-Za-z'-]{1,24})?"
    r"(?:\s+[A-Za-z]\.?(?:[A-Za-z'-]{0,20})?)?"
    r"(?:\s+(?:jr|sr|ii|iii|iv|esq|md|phd|dds|rn|pa)\.?)?$",
    re.I,
)
# Leading personal-citizen / individual descriptor phrases (NEVER overridden!).
_LEADING_CITIZEN_PHRASE_RE = re.compile(
    r"^(?:individual|private\s+(?:citizen|person|individual|resident|party)|"
    r"concerned\s+(?:citizen|resident|voter|taxpayer|parent|mother|father|american)|"
    r"retired(?:\s+|$)|self[\s-]employed(?:\s+|$)|myself(?:\s+|$)|"
    r"member\s+of\s+the\s+public|general\s+public|anonymous(?:\s+|$))",
    re.I,
)

# Curated federal agency & bicameral crosswalk verified against RefSpec Agency Registry View 1.9.
CURATED_FEDERAL_AGENCY_SLUGS: Mapping[str, str] = {
    "ACF": "children-and-families-administration",
    "AMS": "agricultural-marketing-service",
    "APHIS": "animal-and-plant-health-inspection-service",
    "ATF": "alcohol-tobacco-firearms-and-explosives-bureau",
    "BIS": "industry-and-security-bureau",
    "BLM": "land-management-bureau",
    "BOEM": "ocean-energy-management-bureau",
    "BSEE": "safety-and-environmental-enforcement-bureau",
    "CBP": "u-s-customs-and-border-protection",
    "CDC": "centers-for-disease-control-and-prevention",
    "CFPB": "consumer-financial-protection-bureau",
    "CFTC": "commodity-futures-trading-commission",
    "CISA": "cybersecurity-and-infrastructure-security-agency",
    "CMS": "centers-for-medicare-medicaid-services",
    "CPSC": "consumer-product-safety-commission",
    "DEA": "drug-enforcement-administration",
    "DHS": "homeland-security-department",
    "DOC": "commerce-department",
    "DOD": "defense-department",
    "DOE": "energy-department",
    "DOI": "interior-department",
    "DOJ": "justice-department",
    "DOL": "labor-department",
    "DOS": "state-department",
    "DOT": "transportation-department",
    "EBSA": "employee-benefits-security-administration",
    "ED": "education-department",
    "EEOC": "equal-employment-opportunity-commission",
    "EERE": "energy-efficiency-and-renewable-energy-office",
    "EOP": "executive-office-of-the-president",
    "EPA": "environmental-protection-agency",
    "ETA": "employment-and-training-administration",
    "EXIM": "export-import-bank",
    "FAA": "federal-aviation-administration",
    "FAR": "general-services-administration",
    "FCC": "federal-communications-commission",
    "FDA": "food-and-drug-administration",
    "FDIC": "federal-deposit-insurance-corporation",
    "FEC": "federal-election-commission",
    "FEMA": "federal-emergency-management-agency",
    "FERC": "federal-energy-regulatory-commission",
    "FHFA": "federal-housing-finance-agency",
    "FHWA": "federal-highway-administration",
    "FINCEN": "financial-crimes-enforcement-network",
    "FMCSA": "federal-motor-carrier-safety-administration",
    "FNS": "food-and-nutrition-service",
    "FRA": "federal-railroad-administration",
    "FRB": "federal-reserve-system",
    "FSA": "farm-service-agency",
    "FSIS": "food-safety-and-inspection-service",
    "FTC": "federal-trade-commission",
    "FWS": "fish-and-wildlife-service",
    "GAO": "government-accountability-office",
    "GSA": "general-services-administration",
    "HHS": "health-and-human-services-department",
    "HRSA": "health-resources-and-services-administration",
    "HUD": "housing-and-urban-development-department",
    "ICE": "u-s-immigration-and-customs-enforcement",
    "IRS": "internal-revenue-service",
    "ITC": "international-trade-commission",
    "MSHA": "mine-safety-and-health-administration",
    "NASA": "national-aeronautics-and-space-administration",
    "NCUA": "national-credit-union-administration",
    "NHTSA": "national-highway-traffic-safety-administration",
    "NIH": "national-institutes-of-health",
    "NLRB": "national-labor-relations-board",
    "NOAA": "national-oceanic-and-atmospheric-administration",
    "NRC": "nuclear-regulatory-commission",
    "NSF": "national-science-foundation",
    "NTIA": "national-telecommunications-and-information-administration",
    "OCC": "comptroller-of-the-currency",
    "ODNI": "national-intelligence-office-of-the-national-director",
    "OMB": "management-and-budget-office",
    "OPM": "personnel-management-office",
    "OSHA": "occupational-safety-and-health-administration",
    "PHMSA": "pipeline-and-hazardous-materials-safety-administration",
    "SBA": "small-business-administration",
    "SEC": "securities-and-exchange-commission",
    "SSA": "social-security-administration",
    "STB": "surface-transportation-board",
    "TREAS": "treasury-department",
    "TSA": "transportation-security-administration",
    "USCG": "coast-guard",
    "USCIS": "u-s-citizenship-and-immigration-services",
    "USDA": "agriculture-department",
    "USPS": "postal-service",
    "USTR": "trade-representative-office-of-united-states",
    "VA": "veterans-affairs-department",
    "WHD": "wage-and-hour-division",
}

CURATED_FEDERAL_AGENCY_NAMES: Mapping[str, tuple[str, str]] = {
    "senate": ("congressional_institution", "us-senate"),
    "u s senate": ("congressional_institution", "us-senate"),
    "us senate": ("congressional_institution", "us-senate"),
    "united states senate": ("congressional_institution", "us-senate"),
    "house of representatives": ("congressional_institution", "us-house-of-representatives"),
    "u s house of representatives": ("congressional_institution", "us-house-of-representatives"),
    "us house of representatives": ("congressional_institution", "us-house-of-representatives"),
    "united states house of representatives": ("congressional_institution", "us-house-of-representatives"),
    "congress": ("congressional_institution", "us-congress"),
    "u s congress": ("congressional_institution", "us-congress"),
    "us congress": ("congressional_institution", "us-congress"),
    "united states congress": ("congressional_institution", "us-congress"),
    "white house office": ("federal_agencies", "executive-office-of-the-president"),
    "executive office of the president": ("federal_agencies", "executive-office-of-the-president"),
    "president of the u s": ("federal_agencies", "executive-office-of-the-president"),
    "president of the united states": ("federal_agencies", "executive-office-of-the-president"),
    "environmental protection agency": ("federal_agencies", "environmental-protection-agency"),
    "environmental protection agency epa": ("federal_agencies", "environmental-protection-agency"),
    "defense dept of": ("federal_agencies", "defense-department"),
    "dept of defense": ("federal_agencies", "defense-department"),
    "department of defense": ("federal_agencies", "defense-department"),
    "army dept of": ("federal_agencies", "army-department"),
    "department of the army": ("federal_agencies", "army-department"),
    "navy dept of": ("federal_agencies", "navy-department"),
    "department of the navy": ("federal_agencies", "navy-department"),
    "air force dept of": ("federal_agencies", "air-force-department"),
    "department of the air force": ("federal_agencies", "air-force-department"),
    "health human services dept of": ("federal_agencies", "health-and-human-services-department"),
    "health and human services dept of": ("federal_agencies", "health-and-human-services-department"),
    "department of health and human services": ("federal_agencies", "health-and-human-services-department"),
    "centers for medicare and medicaid services": ("federal_agencies", "centers-for-medicare-medicaid-services"),
    "centers for medicare medicaid services": ("federal_agencies", "centers-for-medicare-medicaid-services"),
    "centers for medicare and medicaid services cms": ("federal_agencies", "centers-for-medicare-medicaid-services"),
    "food drug administration": ("federal_agencies", "food-and-drug-administration"),
    "food and drug administration": ("federal_agencies", "food-and-drug-administration"),
    "food and drug administration fda": ("federal_agencies", "food-and-drug-administration"),
    "treasury dept of": ("federal_agencies", "treasury-department"),
    "department of the treasury": ("federal_agencies", "treasury-department"),
    "internal revenue service": ("federal_agencies", "internal-revenue-service"),
    "internal revenue service irs": ("federal_agencies", "internal-revenue-service"),
    "commerce dept of": ("federal_agencies", "commerce-department"),
    "department of commerce": ("federal_agencies", "commerce-department"),
    "energy dept of": ("federal_agencies", "energy-department"),
    "department of energy": ("federal_agencies", "energy-department"),
    "homeland security dept of": ("federal_agencies", "homeland-security-department"),
    "department of homeland security": ("federal_agencies", "homeland-security-department"),
    "justice dept of": ("federal_agencies", "justice-department"),
    "department of justice": ("federal_agencies", "justice-department"),
    "labor dept of": ("federal_agencies", "labor-department"),
    "department of labor": ("federal_agencies", "labor-department"),
    "state dept of": ("federal_agencies", "state-department"),
    "department of state": ("federal_agencies", "state-department"),
    "transportation dept of": ("federal_agencies", "transportation-department"),
    "department of transportation": ("federal_agencies", "transportation-department"),
    "agriculture dept of": ("federal_agencies", "agriculture-department"),
    "department of agriculture": ("federal_agencies", "agriculture-department"),
    "interior dept of": ("federal_agencies", "interior-department"),
    "department of the interior": ("federal_agencies", "interior-department"),
    "education dept of": ("federal_agencies", "education-department"),
    "department of education": ("federal_agencies", "education-department"),
    "veterans affairs dept of": ("federal_agencies", "veterans-affairs-department"),
    "department of veterans affairs": ("federal_agencies", "veterans-affairs-department"),
    "housing urban development dept of": ("federal_agencies", "housing-and-urban-development-department"),
    "department of housing and urban development": ("federal_agencies", "housing-and-urban-development-department"),
    "securities exchange commission": ("federal_agencies", "securities-and-exchange-commission"),
    "securities and exchange commission": ("federal_agencies", "securities-and-exchange-commission"),
    "federal communications commission": ("federal_agencies", "federal-communications-commission"),
    "federal trade commission": ("federal_agencies", "federal-trade-commission"),
    "federal election commission": ("federal_agencies", "federal-election-commission"),
    "federal energy regulatory commission": ("federal_agencies", "federal-energy-regulatory-commission"),
    "federal aviation administration": ("federal_agencies", "federal-aviation-administration"),
    "federal reserve system": ("federal_agencies", "federal-reserve-system"),
    "general services administration": ("federal_agencies", "general-services-administration"),
    "government accountability office": ("federal_agencies", "government-accountability-office"),
    "office of management and budget": ("federal_agencies", "management-and-budget-office"),
    "office of management budget": ("federal_agencies", "management-and-budget-office"),
    "office of personnel management": ("federal_agencies", "personnel-management-office"),
    "small business administration": ("federal_agencies", "small-business-administration"),
    "social security administration": ("federal_agencies", "social-security-administration"),
    "consumer financial protection bureau": ("federal_agencies", "consumer-financial-protection-bureau"),
    "commodity futures trading commission": ("federal_agencies", "commodity-futures-trading-commission"),
    "u s trade representative": ("federal_agencies", "trade-representative-office-of-united-states"),
    "office of the u s trade representative": ("federal_agencies", "trade-representative-office-of-united-states"),
    "cybersecurity and infrastructure security agency": ("federal_agencies", "cybersecurity-and-infrastructure-security-agency"),
}


# ---------------------------------------------------------------------------
# Basic Cleaning, Date, Sequence, DuckDB, and Arrow Utilities
# ---------------------------------------------------------------------------


def clean_text(value: object) -> str:
    """Normalize whitespace and strip ASCII control characters."""
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def compact_json(payload: Mapping[str, Any]) -> str:
    """Deterministic ASCII compact JSON for evidence locators."""
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def stable_sha16(*parts: str) -> str:
    """Deterministic 16-hex SHA-256 hash over ``|``-joined parts."""
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:16]


def iter_sequence(value: object) -> Iterator[Any]:
    """Iterate list/tuple values safely without splitting bare strings into characters (P2-2)."""
    if value is None:
        return
    if isinstance(value, (str, bytes)):
        yield value
        return
    if isinstance(value, Sequence):
        yield from value
        return
    yield value


def parse_date(value: object) -> date | None:
    """Parse ISO or US calendar date strings cleanly."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    raw = clean_text(value)
    if not raw:
        return None
    head = raw[:10]
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(head, fmt).date()
        except ValueError:
            continue
    return None


def clamp_date_range(start: date, end: date | None) -> tuple[date, date | None]:
    """Ensure ``valid_from <= valid_through`` when both dates exist."""
    if end is not None and end < start:
        return start, start
    return start, end


def normalize_ein(value: object) -> str | None:
    """Validate and return a clean 9-digit EIN string, excluding placeholders."""
    raw = clean_text(value)
    if not raw:
        return None
    digits = re.sub(r"[-\s]", "", raw)
    if not _EIN_DIGITS_RE.fullmatch(digits):
        return None
    if digits in _PLACEHOLDER_EINS:
        return None
    return digits


def is_truthy_flag(value: object) -> bool:
    """Parse mixed boolean/string refund/memo flags without treating ``False`` / ``'false'`` as truthy (P0-5)."""
    if value is None or isinstance(value, bool):
        return bool(value)
    norm = clean_text(value).lower()
    return norm not in {"", "false", "0", "n", "no", "none", "null", "f"}


def open_duckdb(scratch_dir: Path | None = None) -> duckdb.DuckDBPyConnection:
    """Open a bounded, deterministic in-memory DuckDB session."""
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    if scratch_dir is not None:
        scratch_dir.mkdir(parents=True, exist_ok=True)
        quoted = str(scratch_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{quoted}'")
    return con


def assert_local_file_pin(pin: ConnectorInputPin, *, connector_name: str) -> Path:
    """Refuse remote URLs, non-files, or directory pins fail-closed."""
    raw = str(pin.path)
    if _REMOTE_SCHEME_RE.match(raw):
        raise ValueError(f"{connector_name} refuses remote URI pin path: {raw!r}")
    resolved = Path(pin.path)
    if not resolved.is_file():
        raise ValueError(f"{connector_name} requires concrete local file pin, got: {resolved}")
    return resolved


def register_parquet_literal(
    con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path
) -> set[str]:
    """Register a concrete Parquet file safely even if its path contains glob characters."""
    raw = str(parquet_path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(parquet_path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))
    return {str(r[0]).lower() for r in con.execute(f"DESCRIBE {view_name}").fetchall()}


def table_from_rows(rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> pa.Table:
    """Build a strictly typed Arrow table matching ``schema`` in bounded chunks."""
    n = len(rows)
    if n == 0:
        return schema.empty_table()
    chunk = 100_000
    if n <= chunk:
        return pa.Table.from_pylist(list(rows), schema=schema)
    parts = [pa.Table.from_pylist(list(rows[i : i + chunk]), schema=schema) for i in range(0, n, chunk)]
    return pa.concat_tables(parts)


def build_validated_output(
    *,
    connector_name: str,
    entity_obs_rows: Sequence[Mapping[str, Any]] = (),
    id_claim_rows: Sequence[Mapping[str, Any]] = (),
    rel_claim_rows: Sequence[Mapping[str, Any]] = (),
    label_claim_rows: Sequence[Mapping[str, Any]] = (),
    judgement_or_queue_rows: Sequence[Mapping[str, Any]] = (),
    source_pins: Sequence[ConnectorInputPin] = (),
) -> ConnectorOutput:
    """Assemble and fail-closed schema-validate all 5 Arrow connector tables."""
    out = ConnectorOutput(
        entity_obs=table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
        id_claim=table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
        rel_claim=table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA),
        label_claim=table_from_rows(label_claim_rows, LABEL_CLAIM_SCHEMA),
        judgement_or_queue=table_from_rows(judgement_or_queue_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
        source_pins=tuple(source_pins),
    )
    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label=f"{connector_name}.entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label=f"{connector_name}.id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label=f"{connector_name}.rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label=f"{connector_name}.label_claim")
    validate_arrow_table_schema(
        out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label=f"{connector_name}.judgement_or_queue"
    )
    return out


# ---------------------------------------------------------------------------
# Fail-Closed Statutory & Privacy Wall Enforcement
# ---------------------------------------------------------------------------


def _pin_tokens(pin_key: str, pin: ConnectorInputPin) -> list[str]:
    p = Path(pin.path)
    tokens = [
        pin_key,
        pin.system,
        pin.scope,
        p.stem,
        p.name,
    ]
    for parent_part in p.parts[-3:-1]:
        low = parent_part.lower()
        if low.startswith(("test_", "pytest-", "tmp")):
            continue
        tokens.append(parent_part)
    return tokens


def assert_statutory_walls_on_pin(
    pin_key: str,
    pin: ConnectorInputPin,
    *,
    connector_name: str,
    allowed_pin_keys: frozenset[str] | None = None,
    allowed_pin_prefixes: tuple[str, ...] = (),
    extra_forbidden_patterns: tuple[str, ...] = (),
) -> None:
    """Layer 1 fail-closed guard checking 52 U.S.C. 30111(a)(4), 5 U.S.C. 13107, and allowlist."""
    tokens = _pin_tokens(pin_key, pin)
    for raw_token in tokens:
        norm = raw_token.strip().lower().replace("-", "_")
        if not norm:
            continue
        for pat in FORBIDDEN_52_USC_TABLE_PATTERNS:
            if fnmatch.fnmatchcase(norm, pat):
                raise StatutoryWallViolationError(
                    f"52 U.S.C. 30111(a)(4) statutory wall violation: "
                    f"{connector_name} refuses contributor/donor/receipt input {raw_token!r}"
                )
        for pat in FORBIDDEN_5_USC_DISCLOSURE_TABLE_PATTERNS:
            if fnmatch.fnmatchcase(norm, pat):
                raise StatutoryWallViolationError(
                    f"5 U.S.C. 13107 / Daniel Anderl Act statutory wall violation: "
                    f"{connector_name} refuses financial-disclosure input {raw_token!r}"
                )
        for pat in extra_forbidden_patterns:
            if fnmatch.fnmatchcase(norm, pat):
                raise StatutoryWallViolationError(
                    f"Statutory/privacy wall violation: "
                    f"{connector_name} refuses forbidden input {raw_token!r}"
                )

    if allowed_pin_keys is not None:
        in_exact = pin_key in allowed_pin_keys
        in_prefix = any(pin_key.startswith(pref) for pref in allowed_pin_prefixes)
        if not (in_exact or in_prefix):
            raise StatutoryWallViolationError(
                f"{connector_name} refuses non-allowlisted input pin {pin_key!r}; "
                f"allowed pins: {sorted(allowed_pin_keys)}"
            )


def assert_no_forbidden_columns(
    cols: set[str],
    *,
    connector_name: str,
    view_name: str,
    check_52_usc: bool = True,
    check_5_usc: bool = True,
    extra_forbidden_cols: frozenset[str] = frozenset(),
) -> None:
    """Layer 1 schema guard refusing forbidden donor, financial-disclosure, or PII columns."""
    lowered = {c.lower() for c in cols}
    if check_52_usc:
        bad_52 = sorted(lowered & FORBIDDEN_52_USC_COLUMNS)
        if bad_52:
            raise StatutoryWallViolationError(
                f"52 U.S.C. 30111(a)(4) statutory wall violation: "
                f"{connector_name} detected forbidden contributor column(s) {bad_52} in {view_name}"
            )
    if check_5_usc:
        bad_5 = sorted(lowered & FORBIDDEN_5_USC_DISCLOSURE_COLUMNS)
        if bad_5:
            raise StatutoryWallViolationError(
                f"5 U.S.C. 13107 / Daniel Anderl Act violation: "
                f"{connector_name} detected forbidden disclosure/PII column(s) {bad_5} in {view_name}"
            )
    bad_extra = sorted(lowered & {c.lower() for c in extra_forbidden_cols})
    if bad_extra:
        raise StatutoryWallViolationError(
            f"Privacy wall violation: {connector_name} detected forbidden PII column(s) "
            f"{bad_extra} in {view_name}"
        )


def assert_no_judicial_pii_in_rows(
    rows: Sequence[Mapping[str, Any]], *, connector_name: str
) -> None:
    """Layer 2 Daniel Anderl Act check refusing residential/home PII in emitted rows."""
    for row in rows:
        for val in row.values():
            if isinstance(val, str) and JUDICIAL_PII_OUTPUT_RE.search(val):
                raise StatutoryWallViolationError(
                    f"Daniel Anderl Act violation: {connector_name} emitted judicial/personal PII text"
                )


def assert_org_only_output(out: ConnectorOutput, *, connector_name: str) -> None:
    """Layer 2 vectorized privacy assertion guaranteeing ZERO person entities or person_mention endpoints."""
    if out.entity_obs.num_rows > 0:
        bad = pc.any(
            pc.fill_null(pc.not_equal(out.entity_obs["entity_kind"], "organization"), True)
        ).as_py()
        if bad:
            raise StatutoryWallViolationError(
                f"Natural-person privacy wall violation: {connector_name} attempted person entity_obs"
            )
    if out.id_claim.num_rows > 0:
        bad = pc.any(
            pc.fill_null(pc.not_equal(out.id_claim["entity_kind"], "organization"), True)
        ).as_py()
        if bad:
            raise StatutoryWallViolationError(
                f"Natural-person privacy wall violation: {connector_name} attempted person id_claim"
            )
    if out.rel_claim.num_rows > 0:
        bad_rel = (
            pc.any(
                pc.fill_null(pc.not_equal(out.rel_claim["subject_kind"], "organization"), True)
            ).as_py()
            or pc.any(
                pc.fill_null(pc.not_equal(out.rel_claim["object_kind"], "organization"), True)
            ).as_py()
            or pc.any(
                pc.fill_null(pc.equal(out.rel_claim["subject_system"], "person_mention"), False)
            ).as_py()
            or pc.any(
                pc.fill_null(pc.equal(out.rel_claim["object_system"], "person_mention"), False)
            ).as_py()
        )
        if bad_rel:
            raise StatutoryWallViolationError(
                f"Natural-person privacy wall violation: {connector_name} attempted person rel_claim"
            )


def is_natural_person_or_placeholder_org(raw_name: object) -> bool:
    """Return True if ``raw_name`` is blank, a citizen/individual placeholder, titled person, or last-first name (P0-1)."""
    cleaned = clean_text(raw_name)
    if not cleaned:
        return True
    if _EMAIL_RE.search(cleaned):
        return True
    norm = normalize_name(cleaned)
    if not norm or len(norm) < 2 or norm.isdigit():
        return True
    if norm in NATURAL_PERSON_ORG_PLACEHOLDERS:
        return True
    # NEVER allow ambiguous words to override personal honorifics or married-couple titles!
    if _MARRIED_COUPLE_TITLE_RE.match(cleaned) or _TITLE_PREFIX_RE.match(cleaned):
        return True
    # NEVER allow ambiguous words to override leading personal-citizen phrases!
    if _LEADING_CITIZEN_PHRASE_RE.match(cleaned):
        return True
    # NEVER allow ambiguous surnames ("BANK, JOHN", "CHURCH, MARY", "LAW, DAVID") to bypass comma-person check!
    if _LAST_FIRST_COMMA_RE.fullmatch(cleaned) and not _STRICT_TRAILING_CORP_RE.search(cleaned):
        return True
    # Reject joint individual / married-couple names ("John & Mary Smith", "John and Mary Smith")
    # unless explicitly carrying a legal designator / institutional phrase.
    if (
        _JOINT_PERSONAL_NAME_RE.fullmatch(cleaned)
        and not (set(norm.split()) & LEGAL_DESIGNATOR_TOKENS)
        and not _STRICT_TRAILING_CORP_RE.search(cleaned)
        and not _INSTITUTIONAL_COMPOUND_RE.search(cleaned)
    ):
        return True
    return False


def has_corporate_or_institutional_marker(raw_name: object) -> bool:
    """Return True iff ``raw_name`` carries unambiguous corporate, institutional, legal, or public-body evidence (P0-1)."""
    cleaned = clean_text(raw_name)
    if not cleaned or is_natural_person_or_placeholder_org(cleaned):
        return False
    norm = normalize_name(cleaned)
    toks = set(norm.split())
    if toks & LEGAL_DESIGNATOR_TOKENS:
        return True
    if _INSTITUTIONAL_COMPOUND_RE.search(cleaned):
        return True
    upper_clean = cleaned.upper()
    if upper_clean in _KNOWN_INSTITUTIONAL_ACRONYMS:
        return True
    if re.fullmatch(r"[A-Z0-9]{1,6}[&/-][A-Z0-9&/-]{1,8}", upper_clean):
        return True
    return False


def is_likely_law_firm(raw_name: object) -> bool:
    """Return True iff ``raw_name`` carries an explicit corporate law-firm suffix or phrase (P0-1)."""
    cleaned = clean_text(raw_name)
    if not cleaned or is_natural_person_or_placeholder_org(cleaned):
        return False
    return bool(_LAW_FIRM_SUFFIX_RE.search(cleaned))


# ---------------------------------------------------------------------------
# Base Snapshot Probing (Redirect-Resolved, Zero Bare-EIN / Bare-Name Auto-Merges)
# ---------------------------------------------------------------------------


def probe_base_orgs(
    base_tables: Mapping[str, Path],
    *,
    allowed_systems: Sequence[str] | frozenset[str] | None = None,
    include_ein: bool = True,
    scratch_dir: Path | None = None,
) -> tuple[
    dict[str, list[tuple[str, str, str, str, str]]],
    dict[tuple[str, str], list[tuple[str, str, str]]],
    dict[str, list[tuple[str, str, str, str]]],
]:
    """Probe redirect-resolved active publishable base organizations.

    Pass ``allowed_systems`` to filter ``i.source_system`` inside DuckDB SQL so 18M+
    Tier-2 ``state_charter`` rows are never materialized into Python dicts.

    Returns:
      - ``by_ein``: ``ein -> [(org_id, primary_sys, primary_id, norm_name, state), ...]``
        (Callers MUST corroborate name/state — NEVER merge on bare EIN alone!)
      - ``by_name_state``: ``(norm_name, state) -> [(org_id, primary_sys, primary_id), ...]``
      - ``by_name``: ``norm_name -> [(org_id, primary_sys, primary_id, state), ...]``
    """
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not orgs_path
        or not ids_path
        or not Path(orgs_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, {}, {}

    sys_filter = ""
    if allowed_systems is not None:
        clean_sys = sorted({str(s).strip() for s in allowed_systems if str(s).strip()})
        if not clean_sys:
            return {}, {}, {}
        sys_sql = ", ".join("'" + s.replace("'", "''") + "'" for s in clean_sys)
        sys_filter = f"AND i.source_system IN ({sys_sql})"

    con = open_duckdb(scratch_dir)
    try:
        register_parquet_literal(con, "b_orgs", Path(orgs_path))
        register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            resolved_org = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            resolved_org = "i.org_id"

        prim_rows = con.execute(
            f"""
            SELECT o.org_id, o.canonical_name, UPPER(COALESCE(o.state, '')) AS st,
                   i.source_system, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.entity_kind = 'organization'
              AND i.is_primary = TRUE
              AND o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
              {sys_filter}
            """
        ).fetchall()

        primary_by_org: dict[str, tuple[str, str, str, str]] = {}
        by_name: dict[str, list[tuple[str, str, str, str]]] = {}
        by_name_state: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
        for oid_raw, cname, st_raw, ssys, sid in prim_rows:
            oid = str(oid_raw)
            norm = normalize_name(str(cname or ""))
            st = str(st_raw or "").strip().upper()
            primary_by_org[oid] = (str(ssys), str(sid), norm, st)
            if norm:
                by_name.setdefault(norm, []).append((oid, str(ssys), str(sid), st))
                if st:
                    by_name_state.setdefault((norm, st), []).append((oid, str(ssys), str(sid)))

        by_ein: dict[str, list[tuple[str, str, str, str, str]]] = {}
        if include_ein and primary_by_org:
            ein_rows = con.execute(
                f"""
                SELECT {resolved_org} AS resolved_oid, i.source_identifier
                FROM b_ids AS i
                {redir_join}
                WHERE i.entity_kind = 'organization'
                  AND i.source_system = 'ein'
                  AND i.audience = 'publishable'
                """
            ).fetchall()
            for oid_raw, ein_raw in ein_rows:
                oid = str(oid_raw)
                prim = primary_by_org.get(oid)
                if prim is None:
                    continue
                ein = normalize_ein(ein_raw)
                if ein:
                    psys, pid, norm, st = prim
                    entry = (oid, psys, pid, norm, st)
                    bucket = by_ein.setdefault(ein, [])
                    if entry not in bucket:
                        bucket.append(entry)

        return by_ein, by_name_state, by_name
    finally:
        con.close()


def probe_base_system_ids(
    base_tables: Mapping[str, Path],
    *,
    entity_kind: str,
    source_systems: Sequence[str],
    exclude_judicial: bool = False,
    candidate_ids: Sequence[str] | frozenset[str] | None = None,
    scratch_dir: Path | None = None,
) -> dict[tuple[str, str], tuple[str, str, str, str]]:
    """Map ``(source_system, source_identifier) -> (resolved_entity_id, primary_sys, primary_id, norm_name)``."""
    entity_table_key = "linked/people" if entity_kind == "person" else "linked/organizations"
    id_col = "person_id" if entity_kind == "person" else "org_id"
    ent_path = base_tables.get(entity_table_key)
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not ent_path
        or not ids_path
        or not Path(ent_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}

    if candidate_ids is not None and len(candidate_ids) == 0:
        return {}

    con = open_duckdb(scratch_dir)
    try:
        register_parquet_literal(con, "b_ent", Path(ent_path))
        register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = f"LEFT JOIN b_redir AS r ON r.superseded_id = i.{id_col}"
            resolved_id = f"COALESCE(r.current_id, i.{id_col})"
        else:
            redir_join = ""
            resolved_id = f"i.{id_col}"

        cand_join = ""
        if candidate_ids is not None:
            cand_tbl = pa.table({"cid": pa.array(sorted({str(x) for x in candidate_ids}), type=pa.string())})
            con.register("_probe_cands", cand_tbl)
            cand_join = "SEMI JOIN _probe_cands AS _pc ON _pc.cid = r.source_identifier"

        sys_list = ", ".join(f"'{s}'" for s in source_systems)
        judicial_filter = ""
        if entity_kind == "person" and exclude_judicial:
            judicial_filter = (
                "AND COALESCE(e.primary_role, '') NOT IN ('judge', 'non_article_iii_judge') "
                "AND e.person_id NOT IN ("
                f"SELECT {resolved_id} FROM b_ids AS i {redir_join} "
                "WHERE i.source_system IN ('fjc', 'courtlistener_person', 'scdb_justice'))"
            )

        rows = con.execute(
            f"""
            WITH res AS (
                SELECT i.source_system, i.source_identifier, i.is_primary,
                       {resolved_id} AS eid
                FROM b_ids AS i
                {redir_join}
                WHERE i.entity_kind = '{entity_kind}'
                  AND i.{id_col} IS NOT NULL
            ),
            filtered AS (
                SELECT r.source_system, r.source_identifier, r.eid
                FROM res AS r
                {cand_join}
                WHERE r.source_system IN ({sys_list})
            )
            SELECT r.source_system, r.source_identifier, e.{id_col},
                   prim.source_system, prim.source_identifier, e.canonical_name
            FROM filtered AS r
            JOIN b_ent AS e ON e.{id_col} = r.eid
            JOIN res AS prim ON prim.eid = e.{id_col} AND prim.is_primary = TRUE
            WHERE e.status IN ('active', 'inactive')
              AND e.audience = 'publishable'
              {judicial_filter}
            """
        ).fetchall()
        out: dict[tuple[str, str], tuple[str, str, str, str]] = {}
        for ssys, sid, eid, psys, pid, cname in rows:
            out[(str(ssys), str(sid))] = (
                str(eid),
                str(psys),
                str(pid),
                normalize_name(str(cname or "")),
            )
        return out
    finally:
        con.close()


def probe_agency_crosswalk(
    base_tables: Mapping[str, Path],
) -> tuple[dict[str, tuple[str, str]], dict[str, tuple[str, str]]]:
    """Return ``(by_code_upper, by_normalized_name)`` mapping agency codes/names to ``(system, id)``."""
    by_code: dict[str, tuple[str, str]] = {
        code: ("federal_agencies", slug) for code, slug in CURATED_FEDERAL_AGENCY_SLUGS.items()
    }
    by_name: dict[str, tuple[str, str]] = dict(CURATED_FEDERAL_AGENCY_NAMES)

    ag_path = base_tables.get("source/federal-agencies")
    if ag_path is None or not Path(ag_path).is_file():
        return by_code, by_name

    con = open_duckdb()
    try:
        cols = register_parquet_literal(con, "b_ag", Path(ag_path))
        if "agency_id" not in cols:
            return by_code, by_name
        sel_parts = ["TRIM(CAST(agency_id AS VARCHAR)) AS agency_id"]
        sel_parts.append("TRIM(CAST(short_name AS VARCHAR)) AS short_name" if "short_name" in cols else "'' AS short_name")
        sel_parts.append("TRIM(CAST(agency_code AS VARCHAR)) AS agency_code" if "agency_code" in cols else "'' AS agency_code")
        sel_parts.append("TRIM(CAST(name AS VARCHAR)) AS name" if "name" in cols else "'' AS name")
        for slug_raw, short_raw, code_raw, name_raw in con.execute(
            f"SELECT {', '.join(sel_parts)} FROM b_ag WHERE NULLIF(TRIM(CAST(agency_id AS VARCHAR)), '') IS NOT NULL"
        ).fetchall():
            slug = clean_text(slug_raw)
            if not slug:
                continue
            target = ("federal_agencies", slug)
            for code_candidate in (short_raw, code_raw):
                cc = clean_text(code_candidate).upper()
                if cc and cc not in by_code:
                    by_code[cc] = target
            nm = normalize_name(clean_text(name_raw))
            if nm and nm not in by_name:
                by_name[nm] = target
            slug_nm = normalize_name(slug.replace("-", " "))
            if slug_nm and slug_nm not in by_name:
                by_name[slug_nm] = target
        return by_code, by_name
    finally:
        con.close()


def resolve_agency_target(
    raw_value: object,
    *,
    by_code: Mapping[str, tuple[str, str]],
    by_name: Mapping[str, tuple[str, str]],
) -> tuple[str, str] | None:
    """Resolve an agency code or publisher agency name strictly via crosswalk (zero fuzzy guessing)."""
    cleaned = clean_text(raw_value)
    if not cleaned:
        return None
    upper = cleaned.upper()
    if upper in by_code:
        return by_code[upper]
    m = re.search(r"\(([A-Z][A-Z0-9-]{1,10})\)\s*$", upper)
    if m and m.group(1) in by_code:
        return by_code[m.group(1)]
    norm = normalize_name(cleaned)
    if norm in by_name:
        return by_name[norm]
    stripped = normalize_name(re.sub(r"\([^)]*\)\s*$", "", cleaned))
    if stripped in by_name:
        return by_name[stripped]
    return None


def match_corroborated_org(
    raw_name: object,
    *,
    allowed_systems: frozenset[str],
    ein: str | None = None,
    state: str | None = None,
    by_ein: Mapping[str, Sequence[tuple[str, str, str, str, str]]] = {},
    by_name_state: Mapping[tuple[str, str], Sequence[tuple[str, str, str]]] = {},
) -> tuple[str, str, str] | None:
    """Resolve an organization ONLY on unique corroborated match within ``allowed_systems`` (P0-3).

    NEVER merges on bare EIN alone and NEVER resolves on bare name without EIN or state corroboration!
    Never overrides a disagreeing domicile state.
    Returns ``(source_system, source_identifier, corroboration_mode)`` or ``None``.
    """
    norm = normalize_name(clean_text(raw_name))
    st = clean_text(state).upper() if state else ""
    if not norm or not allowed_systems:
        return None

    # 1. EIN + exact normalized name corroboration (plus state agreement when both states present).
    if ein and ein in by_ein:
        hits = [
            entry
            for entry in by_ein[ein]
            if entry[3] == norm
            and entry[1] in allowed_systems
            and (not st or not entry[4] or entry[4] == st)
        ]
        distinct_orgs = {(h[0], h[1], h[2]) for h in hits}
        if len(distinct_orgs) == 1:
            _oid, psys, pid = next(iter(distinct_orgs))
            return psys, pid, "ein+exact_name"

    # 2. Exact normalized name + domicile state corroboration (strictly filtered to allowed_systems).
    if st and (norm, st) in by_name_state:
        hits = [h for h in by_name_state[(norm, st)] if h[1] in allowed_systems]
        distinct_orgs = {(h[0], h[1], h[2]) for h in hits}
        if len(distinct_orgs) == 1:
            _oid, psys, pid = next(iter(distinct_orgs))
            return psys, pid, "exact_name+state"

    return None


def check_wavec_org_precision_gate(
    judgement_rows: Sequence[Mapping[str, Any]],
    *,
    pins: Any = None,
    post_estimate_registry: Sequence[Any] | None = None,
) -> dict[str, Any] | None:
    """Invoke ``precision.org_precision_gate()`` whenever merge-bearing org judgements exist."""
    merge_bearing = [
        row
        for row in judgement_rows
        if row.get("record_kind") == "judgement"
        and row.get("entity_kind") == "organization"
        and row.get("verdict_or_proposed") == "positive"
        and row.get("retracted_at") is None
    ]
    if not merge_bearing:
        return None
    adapted = [
        {
            "entity_kind": row["entity_kind"],
            "left_source_system": row.get("left_source_system", "org_mention"),
            "right_source_system": row.get("right_source_system", "sam"),
            "judgement": row["verdict_or_proposed"],
            "method_version": row["method_version"],
            "actor": row["actor"],
            "retracted_at": row.get("retracted_at"),
        }
        for row in merge_bearing
    ]
    return org_precision_gate(
        pins=pins,
        judgements=adapted,
        post_estimate_registry=post_estimate_registry,
    )


__all__ = [
    "CURATED_FEDERAL_AGENCY_NAMES",
    "CURATED_FEDERAL_AGENCY_SLUGS",
    "FORBIDDEN_52_USC_COLUMNS",
    "FORBIDDEN_52_USC_TABLE_PATTERNS",
    "FORBIDDEN_5_USC_DISCLOSURE_COLUMNS",
    "FORBIDDEN_5_USC_DISCLOSURE_TABLE_PATTERNS",
    "JUDICIAL_PII_OUTPUT_RE",
    "LEGAL_DESIGNATOR_TOKENS",
    "NATURAL_PERSON_ORG_PLACEHOLDERS",
    "assert_local_file_pin",
    "assert_no_forbidden_columns",
    "assert_no_judicial_pii_in_rows",
    "assert_org_only_output",
    "assert_statutory_walls_on_pin",
    "build_validated_output",
    "check_wavec_org_precision_gate",
    "clamp_date_range",
    "clean_text",
    "compact_json",
    "has_corporate_or_institutional_marker",
    "is_likely_law_firm",
    "is_natural_person_or_placeholder_org",
    "is_truthy_flag",
    "iter_sequence",
    "match_corroborated_org",
    "normalize_ein",
    "open_duckdb",
    "parse_date",
    "probe_agency_crosswalk",
    "probe_base_orgs",
    "probe_base_system_ids",
    "register_parquet_literal",
    "resolve_agency_target",
    "stable_sha16",
    "table_from_rows",
]
