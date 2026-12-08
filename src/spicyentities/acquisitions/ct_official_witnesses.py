"""Link-only CT Federal Civilian Official Witnesses acquisition & landing bundle builder (Wave 3C, ss-uwj0).

Attaches verified congressional-tech hearing witness appearances (``ct_witness_appearance``,
ALWAYS CT ``witness_key``, NEVER ``person_key``) onto EXISTING live civic person entities in
SpicyEntities across three audited link-only strata — emitting **+0 new ledger IDs**, **0 private
citizens**, **0 military-rank witnesses**, and **0 quarantined witness collisions**:

1. **Stratum ``3C:ct_bio`` (``bioguide ~ ct_witness_appearance``, ``ct-official-witness-bioguide@v1``, ``E2``)**:
   - Direct ``COALESCE(bioguide_id, matched_bioguide_id)`` resolving to an active ``publishable``
     ``bioguide`` legislator entity in the live spine.
2. **Stratum ``3C:ct_fjc`` (``ct_witness_appearance ~ fjc``, ``ct-official-witness-judicial@v1``, ``E4``)**:
   - Federal judicial cue (CT ``org_kind == 'judicial'`` or explicit federal judicial title/court,
     strictly excluding state/county/municipal courts and never matching bare ``Department of Justice``)
     + exact normalized ``(first, last)`` + non-initial given name + ``spicy_docs_persons``
     compatible middle/suffix + ``[25, 95]``-year hearing age window (and ``hearing_year <= death_year + 1``
     when death year is known) + strictly 1:1 unique active ``fjc`` judge match (abstaining on 2+ candidates).
3. **Stratum ``3C:ct_nom`` (``ct_witness_appearance ~ senate_nomination``, ``ct-official-witness-nominee@v1``, ``E4``)**:
   - Bridges CT ``witness_organizations`` -> ``organization_ids`` (``293/293`` ``fr_agency`` ->
     ``federal_register_agency`` + ``wikidata`` -> ``wikidata_org``) -> live ``federal_agencies`` /
     ``courtlistener_court`` org IDs (with direct Federal Register parent-department lineage via
     ``organizations.parent_org_id`` so sub-agencies such as FBI/DEA, FDA/NIH, TSA/CBP/ICE/FEMA,
     FAA/FRA, Army/Navy/Air Force corroborate nominations filed under their parent Cabinet department).
   - Matches civilian federal official appearances ONLY when ALL 4 hold:
     (a) exact normalized ``(first, last)`` + non-initial given name + ``spicy_docs_persons``
         compatible middle/suffix against every nomination in the nominee cluster,
     (b) same bridged agency/org lineage as the nominee's nomination organization (never auto-linking
         uncorroborated name-only rows),
     (c) ``hearing_year - nom_year IN [-4, +15]`` on that same-org nomination, and
     (d) strictly 1:1 unique nominee cluster match (abstaining on 2+ candidates).
   - Targets the earliest ``(congress, int(number), part_number or 0)`` ``senate_nomination`` anchor
     key matching Stream 3A so Integrator 3 resolves every ``target_identifier`` cleanly via
     ``idx.entity_of("person", (row["target_system"], row["target_identifier"]))``.

Nothing in this module performs network or filesystem I/O at import time.
"""

from __future__ import annotations

import argparse
import io
import json
import random
import re
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import spicy_docs_persons as sdp
from refspec.spicyentities import (
    BioguideKey,
    FjcJudgeKey,
    KeyErrorDiagnostic,
    SenateNominationIdKey,
    WitnessAppearanceKey,
)

from spicyentities.acquisitions.manifest import (
    USER_AGENT,
    atomic_write_bytes,
    atomic_write_json,
    http_get_bytes,
    relative_posix,
    sha256_bytes,
    sha256_file,
    utc_now_iso,
    verify_receipt_digests,
)
from spicyentities.bundles import Pins
from spicyentities.landing import _sha16
from spicyentities.precision import PostEstimateAuditEntry, make_json_audit_validator

# --- Release, actor, method, stratum, and pin constants -------------------------------------------

CT_RELEASE = "679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf"
CT_BASE_URL = f"https://congressional-data.spicygov.ai/viewer-publications/releases/{CT_RELEASE}/"
DATA_BASE_URL = "https://data.spicygov.ai/"

BUNDLE_NAME = "CT-OFFICIALS"
TICKET_ID = "ss-uwj0"
ACTOR = "ct-official-witnesses@v1"

SYSTEM_WITNESS = "ct_witness_appearance"
SYSTEM_BIOGUIDE = "bioguide"
SYSTEM_FJC = "fjc"
SYSTEM_NOMINATION = "senate_nomination"

PUBLIC_AUDIENCE = "publishable"
INTERNAL_AUDIENCE = "internal_evidence_only"

METHOD_CT_BIO = "ct-official-witness-bioguide@v1"
METHOD_CT_FJC = "ct-official-witness-judicial@v1"
METHOD_CT_NOM = "ct-official-witness-nominee@v1"

GRADE_CT_BIO = "E2"
GRADE_CT_FJC = "E4"
GRADE_CT_NOM = "E4"

STRATUM_CT_BIO = f"person:{SYSTEM_BIOGUIDE}~{SYSTEM_WITNESS}@{METHOD_CT_BIO}"
STRATUM_CT_FJC = f"person:{SYSTEM_WITNESS}~{SYSTEM_FJC}@{METHOD_CT_FJC}"
STRATUM_CT_NOM = f"person:{SYSTEM_WITNESS}~{SYSTEM_NOMINATION}@{METHOD_CT_NOM}"

CT_OFFICIALS_PIN_KEYS: Mapping[str, str] = {
    "receipts": "ct-officials-receipts",
    "ct_bio_links": "ct-officials-bio-links",
    "ct_fjc_links": "ct-officials-fjc-links",
    "ct_nom_links": "ct-officials-nom-links",
}

CT_OFFICIALS_AUDIT_PIN_KEYS: Mapping[str, str] = {
    "ct_bio_audit": "ct-officials-bio-audit",
    "ct_fjc_audit": "ct-officials-fjc-audit",
    "ct_nom_audit": "ct-officials-nom-audit",
}

OUTPUT_FILENAMES: Mapping[str, str] = {
    "ct_bio_links": "ct_bio_links.parquet",
    "ct_fjc_links": "ct_fjc_links.parquet",
    "ct_nom_links": "ct_nom_links.parquet",
}

AUDIT_FILENAMES: Mapping[str, str] = {
    "ct_bio_audit": "ct_bio_audit.json",
    "ct_fjc_audit": "ct_fjc_audit.json",
    "ct_nom_audit": "ct_nom_audit.json",
}

AUDIT_SAMPLE_SEED = "ss-uwj0-ct-official-witnesses-audit-2026-12-08"
AUDIT_SAMPLE_SIZES: Mapping[str, int] = {
    "ct_bio": 63,
    "ct_fjc": 15,
    "ct_nom": 68,
}

# Pinned blind-audit metadata (146/146 inspected SAME across 3 strata; 0 errors).
AUDIT_CT_BIO_N_H = 7907
AUDIT_CT_BIO_N = 63
AUDIT_CT_BIO_SUCCESSES = 63
AUDIT_CT_BIO_SHA256 = "293f57e05cdb3d106a0a75263c5b9492188c4b9ae776a028427ba32801790522"

AUDIT_CT_FJC_N_H = 369
AUDIT_CT_FJC_N = 15
AUDIT_CT_FJC_SUCCESSES = 15
AUDIT_CT_FJC_SHA256 = "78b829e228fb4d5eea0fe744c5405e6a8c07f805d3d645535ee440b0a426320e"

AUDIT_CT_NOM_N_H = 9242
AUDIT_CT_NOM_N = 68
AUDIT_CT_NOM_SUCCESSES = 68
AUDIT_CT_NOM_SHA256 = "f9d0b1513a9116935a6ddc7464970fadc3323ca3b5c3a628496f4e2e310cb4c6"

# Age and temporal-gap bounds.
FJC_MIN_HEARING_AGE = 25
FJC_MAX_HEARING_AGE = 95
NOM_MIN_YEAR_GAP = -4
NOM_MAX_YEAR_GAP = 15

# Non-testifying witness types excluded globally.
NON_TESTIFYING_WITNESS_TYPES: frozenset[str] = frozenset({
    "record_material",
    "statement_for_record",
})

# Allowed CT organization kinds for federal public-official candidates.
# Strictly excludes corporation, research_or_university, nonprofit_advocacy, state_local_government,
# trade_association, law_or_lobbying_firm, membership_association, labor_union, agriculture,
# health_care, tribal_or_native_american, k12_educational, religious, international, and citizen.
ALLOWED_CT_ORG_KINDS: frozenset[str | None] = frozenset({
    None,
    "government",
    "federal_agency",
    "judicial",
    "congressional",
})

# Leading military rank prefixes in witness `name` when `rank` column is blank.
# Protects given names like "Major Clark" / "Major Clark, III" by requiring "Major" to be followed
# either by "General" or by two additional non-suffix name tokens (e.g. "Major John Smith").
_MILITARY_PREFIX_RE = re.compile(
    r"^(?:"
    r"General|Gen\.|Lieutenant\s+General|Lt\.?\s*Gen\.?|LTG\.?"
    r"|Major\s+General|Maj\.?\s*Gen\.?|MG\b"
    r"|Brigadier\s+General|Brig\.?\s*Gen\.?|BG\b|BGen\.?"
    r"|Admiral|Adm\.|ADM\b|Vice\s+Admiral|Vice\s+Adm\.|VADM\b"
    r"|Rear\s+Admiral|Rear\s+Adm\.|RADM\b|RDML\.?"
    r"|Colonel|Col\.?(?=\s+[A-Z])|COL\b|Lieutenant\s+Colonel|Lt\.?\s*Col\.?|LTC\.?"
    r"|Maj\.|Major(?=\s+[A-Z][a-z]+\s+(?!Jr\.?$|Sr\.?$|II$|III$|IV$|V$)[A-Z])"
    r"|Captain|Capt\.|CAPT\b|Commander|Cmdr\.|CDR\b|Lieutenant\s+Commander|Lt\.?\s*Cmdr\.?"
    r"|Master\s+Chief|Chief\s+Master\s+Sergeant|Command\s+Sergeant\s+Major"
    r"|Sergeant\s+Major|Sgt\.?\s*Maj\.?|First\s+Sergeant|Master\s+Sergeant|Staff\s+Sergeant"
    r"|Sergeant|Sgt\.|Corporal|Cpl\.|Private|Pvt\.|Ensign|Ens\.|Commodore"
    r")(?:\s|$)",
    re.IGNORECASE,
)

# Explicit federal judicial cue pattern (never matches bare "Department of Justice" or "Justice Program").
_FEDERAL_JUDICIAL_CUE_RE = re.compile(
    r"\b(?:chief\s+)?(?:u\.?s\.?\s+|united\s+states\s+)?"
    r"(?:circuit|district|bankruptcy|magistrate|senior|federal|appellate|tax|claims|trial)?\s*judge\b"
    r"|\b(?:chief|associate)\s+justice\b"
    r"|\bjudicial\s+conference\b"
    r"|\badministrative\s+office\s+of\s+(?:the\s+)?(?:u\.?s\.?|united\s+states)\s+courts\b"
    r"|\b(?:u\.?s\.?|united\s+states)\s+"
    r"(?:court\s+of\s+appeals|district\s+court|supreme\s+court|court\s+of\s+federal\s+claims"
    r"|tax\s+court|court\s+of\s+international\s+trade|bankruptcy\s+court)\b",
    re.IGNORECASE,
)

# Explicit federal court / judicial body markers (used to override state-court ambiguity when both appear).
_EXPLICIT_FEDERAL_COURT_RE = re.compile(
    r"\b(?:united\s+states|u\.?s\.?)\s+(?:circuit|district|supreme|bankruptcy|tax|magistrate|senior|federal)?\s*"
    r"(?:court|judge|justice)"
    r"|\bjudicial\s+conference\s+of\s+the\s+united\s+states\b"
    r"|\badministrative\s+office\s+of\s+(?:the\s+)?(?:u\.?s\.?|united\s+states)\s+courts\b"
    r"|\bsupreme\s+court\s+of\s+the\s+united\s+states\b",
    re.IGNORECASE,
)

# State / local / county / non-federal court exclusion pattern.
_STATE_LOCAL_COURT_RE = re.compile(
    r"\bsupreme\s+court\s+of\s+(?!the\s+united\s+states\b)[a-z]+"
    r"|\b(?!united\s+states\b|u\.?s\.?\b|the\b)[a-z]+\s+supreme\s+court\b"
    r"|\bstate\s+(?:supreme|appellate|district|circuit|superior|municipal|county)\s+court\b"
    r"|\b(?:county|municipal|probate|family|juvenile|chancery|surrogate)\s+court\b"
    r"|\bcourt\s+of\s+common\s+pleas\b"
    r"|\bsuperior\s+court\b(?!\s+of\s+the\s+district\s+of\s+columbia\b)"
    r"|\b(?:immigration|administrative\s+law|tribal|military)\s+judge\b",
    re.IGNORECASE,
)

# Sessional UN General Assembly delegate nominations (often sitting Members of Congress, not career FSOs).
_UNGA_SESSION_NOM_RE = re.compile(
    r"Representative\s+of\s+the\s+United\s+States\s+of\s+America\s+to\s+the\s+.+?"
    r"\s+Session\s+of\s+the\s+General\s+Assembly\s+of\s+the\s+United\s+Nations",
    re.IGNORECASE,
)
_UN_WITNESS_CUE_RE = re.compile(r"\b(?:united\s+nations|general\s+assembly|representative)\b", re.IGNORECASE)

# Inspector General / OIG role-isolation patterns (prevents OIG witnesses from merging onto Cabinet
# Secretary / Deputy Secretary / Attorney General / Trust Fund nominations).
_OIG_ROLE_RE = re.compile(r"\b(?:inspector\s+general|oig)\b", re.IGNORECASE)
_NON_IG_EXEC_NOM_RE = re.compile(
    r"\bto\s+be\s+(?:the\s+)?(?:Secretary|Deputy\s+Secretary|Attorney\s+General)\s+of\b"
    r"|\btrust\s+fund\b|\bboard\s+of\s+trustees\b",
    re.IGNORECASE,
)

_CONGRESS_PKG_RE = re.compile(r"CHRG-(\d+)")

# Civilian single-named nomination description parser (100.00% yield on all 11,072 single-named rows).
NOM_RE = re.compile(
    r"^(?P<name>.+?)"
    r"(?:"
    r",\s+of\s+(?:the\s+)?[A-Z][^,]*,"
    r"|,\s+(?:an?\s+)?(?:Assistant|Deputy|Under|Associate|Executive|Principal|Acting|Senior"
    r"|United\s+States|U\.S\.|General|Director|Chairman|Commissioner|Member|Administrator"
    r"|Secretary|Counselor|Solicitor|Ambassador|Governor|Judge|Justice|Chief|Special|Career"
    r"|NOAA|National\s+Oceanic|Department|Office|Bureau|Federal|Major|Brigadier|Lieutenant"
    r"|Rear|Vice|Captain|Captian|Colonel|Commander|Admiral)\b"
    r"|,\s+(?:for\s+the\s+(?:personal\s+)?rank\s+of|to\s+be\b|to\s+serve\b|as\s+an?\s+)"
    r"|\s+(?:for\s+appointment\s+to\s+the\s+grade\s+of|for\s+the\s+(?:personal\s+)?rank\s+of"
    r"|to\s+be\b|to\s+serve\b)"
    r")",
    re.DOTALL,
)
_NOM_STATE_RE = re.compile(r",\s+of\s+(?:the\s+)?(?P<state>[A-Z][A-Za-z .]+?),\s+")
_NOM_RANK_PREFIX_RE = re.compile(
    r"^(?:Major\s+General|Brigadier\s+General|Lieutenant\s+General|General"
    r"|Rear\s+Admiral|Rear\s+Adm\.|Vice\s+Admiral|Admiral|Colonel|Captain|Captian|Commander)\s+",
    re.IGNORECASE,
)
_NOM_MIL_SUFFIX_RE = re.compile(r",\s*(?:USAF|USA|USN|USMC|USCG|NOAA)(?:,?\s*\(Ret\.\))?$", re.IGNORECASE)
_BULK_NOM_LIST_RE = re.compile(r"^The\s+following[- ]named\b", re.IGNORECASE)

# Explicit high-confidence 1:1 spelling synonyms from Senate nomination `organization` strings to live
# `federal_agencies` slugs in SpicyEntities (verified against RefSpec Agency Registry View 1.7).
# Strictly excludes external part-time advisory boards and trust funds (e.g. SSA Advisory Board,
# Federal Insurance/OASI/DI/HI/SMI Trust Funds, National Board for Education Sciences, National Security
# Education Board) whose external trustees are not career officials of the host agency.
NOM_ORG_SLUG_ALIASES: Mapping[str, str] = {
    "export import bank of the united states": "export-import-bank",
    "export import bank": "export-import-bank",
    "office of the director of national intelligence": "national-intelligence-office-of-the-national-director",
    "central intelligence": "central-intelligence-agency",
    "veterans affair": "veterans-affairs-department",
    "federal mediation and conciliation services": "federal-mediation-and-conciliation-service",
    "barry goldwater scholarship and excellence in education foundation": (
        "barry-m-goldwater-scholarship-and-excellence-in-education-foundation"
    ),
    "morris k udall scholarship and excellence in national environmental policy foundation": (
        "morris-k-udall-and-stewart-l-udall-foundation"
    ),
    "national museum and library services board": "institute-of-museum-and-library-services",
    "amtrak board of directors": "national-railroad-passenger-corporation",
    "reform board amtrak": "national-railroad-passenger-corporation",
}


# --- Upstream pins --------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class UpstreamPin:
    """One digest-pinned upstream Parquet table acquired for CT-OFFICIALS."""

    filename: str
    family: str
    url: str
    sha256: str
    byte_size: int
    expected_rows: int


PINNED_UPSTREAM_FILES: tuple[UpstreamPin, ...] = (
    UpstreamPin(
        filename="witnesses.parquet",
        family="ct-release-679a3112",
        url=f"{CT_BASE_URL}witnesses.parquet",
        sha256="aa93f0907b020a3e043dfa4826859d48f5b62a8b4010d5dad3224c88fd0fd784",
        byte_size=10_072_695,
        expected_rows=176_492,
    ),
    UpstreamPin(
        filename="people.parquet",
        family="ct-release-679a3112",
        url=f"{CT_BASE_URL}people.parquet",
        sha256="1a110311252fe16b35869e4246909b3c62f7bf610e105f3e9699eac2af81cba4",
        byte_size=7_706_521,
        expected_rows=102_353,
    ),
    UpstreamPin(
        filename="meetings.parquet",
        family="ct-release-679a3112",
        url=f"{CT_BASE_URL}meetings.parquet",
        sha256="c8d518f7a464ffc373c6d8d043c5b400c40b0c2396f84acaa0e048fca03af7b6",
        byte_size=8_750_137,
        expected_rows=18_778,
    ),
    UpstreamPin(
        filename="witness_organizations.parquet",
        family="ct-release-679a3112",
        url=f"{CT_BASE_URL}witness_organizations.parquet",
        sha256="6b4e428c95b6c6b3677b662fa715b816da3a633d9aca582dcf1525bc1cbddb98",
        byte_size=8_102_989,
        expected_rows=154_874,
    ),
    UpstreamPin(
        filename="organizations.parquet",
        family="ct-release-679a3112",
        url=f"{CT_BASE_URL}organizations.parquet",
        sha256="d52741a4012fe0330f6ceb0e8f9187af4aebfd5467f53953008177abadb91f9b",
        byte_size=2_865_953,
        expected_rows=50_415,
    ),
    UpstreamPin(
        filename="organization_ids.parquet",
        family="ct-release-679a3112",
        url=f"{CT_BASE_URL}organization_ids.parquet",
        sha256="a7b3af68f08a3e3a7c698ec19059564b675abbc8872295f1f7f305e82d4c303b",
        byte_size=1_868_247,
        expected_rows=68_569,
    ),
    UpstreamPin(
        filename="nominations.parquet",
        family="nominations",
        url=(
            f"{DATA_BASE_URL}generations/nominations/"
            "c443fc29f755711ab3c0f25383aa1c6e6914ec669abf1237a5703798de214096/nominations.parquet"
        ),
        sha256="14df36d56580f8be7184853d1f2f03b0fdff03d0558829f6b4e52453f5a2f04d",
        byte_size=1_766_447,
        expected_rows=28_340,
    ),
    UpstreamPin(
        filename="fjc_judges.parquet",
        family="fjc-judicial-careers",
        url=(
            f"{DATA_BASE_URL}generations/fjc-judicial-careers/"
            "688feb4b20d744f41c57fbdc6c2b537099192a3d6fada3d518c850b21dc698e6/fjc_judges.parquet"
        ),
        sha256="4daa10d2d84b416cd46e454d8cbf61e3dbd499d1419fb16e5edc7e6e589feda4",
        byte_size=1_942_066,
        expected_rows=4_077,
    ),
)


# --- Output Arrow schemas -------------------------------------------------------------------------

CT_BIO_LINKS_SCHEMA: pa.Schema = pa.schema([
    pa.field("witness_key", pa.string(), nullable=False),
    pa.field("person_key", pa.string(), nullable=True),
    pa.field("target_system", pa.string(), nullable=False),
    pa.field("target_identifier", pa.string(), nullable=False),
    pa.field("witness_name", pa.string(), nullable=False),
    pa.field("witness_position", pa.string(), nullable=True),
    pa.field("witness_organization", pa.string(), nullable=True),
    pa.field("ct_org_kind", pa.string(), nullable=True),
    pa.field("target_canonical_name", pa.string(), nullable=False),
    pa.field("match_basis", pa.string(), nullable=True),
    pa.field("hearing_year", pa.int64(), nullable=True),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("actor", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
])

CT_FJC_LINKS_SCHEMA: pa.Schema = pa.schema([
    pa.field("witness_key", pa.string(), nullable=False),
    pa.field("person_key", pa.string(), nullable=True),
    pa.field("target_system", pa.string(), nullable=False),
    pa.field("target_identifier", pa.string(), nullable=False),
    pa.field("witness_name", pa.string(), nullable=False),
    pa.field("witness_position", pa.string(), nullable=True),
    pa.field("witness_organization", pa.string(), nullable=True),
    pa.field("ct_org_kind", pa.string(), nullable=True),
    pa.field("target_canonical_name", pa.string(), nullable=False),
    pa.field("target_birth_year", pa.int64(), nullable=True),
    pa.field("target_death_year", pa.int64(), nullable=True),
    pa.field("hearing_year", pa.int64(), nullable=True),
    pa.field("judge_age_at_hearing", pa.int64(), nullable=True),
    pa.field("judicial_cue_source", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("actor", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
])

CT_NOM_LINKS_SCHEMA: pa.Schema = pa.schema([
    pa.field("witness_key", pa.string(), nullable=False),
    pa.field("person_key", pa.string(), nullable=True),
    pa.field("target_system", pa.string(), nullable=False),
    pa.field("target_identifier", pa.string(), nullable=False),
    pa.field("matched_nomination_id", pa.string(), nullable=False),
    pa.field("nomination_ids", pa.list_(pa.string()), nullable=False),
    pa.field("witness_name", pa.string(), nullable=False),
    pa.field("witness_position", pa.string(), nullable=True),
    pa.field("witness_organization", pa.string(), nullable=True),
    pa.field("ct_org_id", pa.string(), nullable=False),
    pa.field("ct_org_name", pa.string(), nullable=True),
    pa.field("ct_org_kind", pa.string(), nullable=True),
    pa.field("bridged_se_org_id", pa.string(), nullable=False),
    pa.field("bridged_se_org_name", pa.string(), nullable=True),
    pa.field("nominee_canonical_name", pa.string(), nullable=False),
    pa.field("nominee_org_raw", pa.string(), nullable=True),
    pa.field("nominee_se_org_id", pa.string(), nullable=False),
    pa.field("nominee_se_org_name", pa.string(), nullable=True),
    pa.field("org_match_kind", pa.string(), nullable=False),
    pa.field("hearing_year", pa.int64(), nullable=False),
    pa.field("nom_year", pa.int64(), nullable=False),
    pa.field("year_gap", pa.int64(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("actor", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
])


# --- Data structures ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class FjcTarget:
    """One active FJC judge entity from the live spine (may be anchored on ``fjc`` or ``bioguide``)."""

    fjc_nid: str
    person_id: str
    canonical_name: str
    birth_year: int | None
    death_year: int | None
    audience: str


@dataclass(frozen=True, slots=True)
class NominationRecord:
    """One parsed single-named civilian Senate nomination event."""

    nomination_id: str
    sort_key: tuple[int, int, int]
    raw_name: str
    clean_name: str
    normalized: sdp.NormalizedPersonName
    state: str | None
    org_raw: str | None
    se_org_id: str | None
    nom_year: int
    description: str


@dataclass(frozen=True, slots=True)
class NomineeCluster:
    """One deduplicated civilian Senate nominee cluster anchored on its earliest nomination."""

    anchor_nomination_id: str
    canonical_name: str
    first: str
    last: str
    records: tuple[NominationRecord, ...]

    @property
    def nomination_ids(self) -> tuple[str, ...]:
        return tuple(rec.nomination_id for rec in self.records)


@dataclass(slots=True)
class CatalogReference:
    """Live spine targets, exclusions, and federal org bridge loaded from a SpicyEntities catalog."""

    active_publishable_bioguides: dict[str, tuple[str, str]]  # bioguide_id -> (person_id, canonical_name)
    active_fjc_judges: list[FjcTarget]
    existing_witness_keys: frozenset[str]
    held_quarantine_witness_keys: frozenset[str]
    fr_agency_to_se_org: dict[str, str]
    wikidata_to_se_org: dict[str, str]
    se_org_parent: dict[str, str]
    se_org_name: dict[str, str]
    se_org_kind: dict[str, str]
    se_org_slug_to_id: dict[str, str]
    se_org_name_variants: dict[str, set[str]]

    @property
    def excluded_witness_keys(self) -> frozenset[str]:
        return self.existing_witness_keys | self.held_quarantine_witness_keys

    def ancestors(self, se_org_id: str | None) -> set[str]:
        out: set[str] = set()
        cur = se_org_id
        while cur and cur not in out:
            out.add(cur)
            cur = self.se_org_parent.get(cur)
        return out

    def org_lineage_relation(self, witness_se_org: str | None, nominee_se_org: str | None) -> str | None:
        """Return ``'exact'``, ``'parent_child'``, or ``None`` for direct org-hierarchy corroboration."""
        if not witness_se_org or not nominee_se_org:
            return None
        if witness_se_org == nominee_se_org:
            return "exact"
        if nominee_se_org in self.ancestors(witness_se_org) or witness_se_org in self.ancestors(nominee_se_org):
            return "parent_child"
        return None

    def resolve_nomination_org(self, org_raw: str | None) -> str | None:
        """Resolve a Senate nomination ``organization`` string to a live ``federal_agency``/``court`` org_id."""
        if not org_raw or not org_raw.strip():
            return None
        cleaned = re.sub(r"[^a-z0-9]+", " ", org_raw.lower().replace("&", " and ")).strip()
        alias_slug = NOM_ORG_SLUG_ALIASES.get(cleaned)
        if alias_slug is not None and alias_slug in self.se_org_slug_to_id:
            return self.se_org_slug_to_id[alias_slug]
        hits: set[str] = set()
        for variant in _org_name_variants(org_raw):
            hits |= self.se_org_name_variants.get(variant, set())
        if len(hits) > 1:
            fed_agencies = {oid for oid in hits if self.se_org_kind.get(oid) == "federal_agency"}
            if len(fed_agencies) == 1:
                hits = fed_agencies
        return next(iter(hits)) if len(hits) == 1 else None


@dataclass(slots=True)
class CtOfficialWitnessesBundle:
    """Verified, loaded CT-OFFICIALS link-only output tables and metadata."""

    ct_bio_links: pa.Table
    ct_fjc_links: pa.Table
    ct_nom_links: pa.Table
    sources: frozenset[str]
    source_sha_by_table: Mapping[str, str]
    source_name_by_table: Mapping[str, str]
    fetched_at: datetime


@dataclass(slots=True)
class CtOfficialWitnessesLanding:
    """Integrator-3-ready link-only landing artifacts (strictly ``+0`` new person specs)."""

    ct_identifiers: list[dict[str, Any]] = field(default_factory=list)
    ct_judgements: list[dict[str, Any]] = field(default_factory=list)
    claims: list[dict[str, Any]] = field(default_factory=list)
    new_person_specs: tuple[dict[str, Any], ...] = ()
    sources: frozenset[str] = frozenset()
    stats: Counter[str] = field(default_factory=Counter)


# --- Validation & normalization helpers -----------------------------------------------------------


def _clean_str(val: Any) -> str:
    if val is None:
        return ""
    return str(val).strip()


def _parse_iso_timestamp(text: str | None) -> datetime:
    if not text:
        return datetime(2026, 12, 8, 0, 0, tzinfo=UTC)
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _extract_year(raw: Any) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, int):
        return raw
    m = re.search(r"(\d{4})", str(raw))
    return int(m.group(1)) if m else None


def _table_from_rows(rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return pa.table([pa.array([], type=f.type) for f in schema], schema=schema)
    cols = {f.name: pa.array([row.get(f.name) for row in rows], type=f.type) for f in schema}
    return pa.table(cols, schema=schema)


def _org_name_variants(name: str | None) -> set[str]:
    """Generate normalized federal agency / court name variants (handling FR vs Senate word order)."""
    if not name:
        return set()
    s = name.lower().strip()
    s = s.replace("&", " and ")
    s = re.sub(r"\bu\.?\s*s\.?\b", "united states", s)
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    if not s:
        return set()
    out: set[str] = {s}
    for prefix in ("the ", "united states ", "the united states "):
        if s.startswith(prefix):
            trimmed = s[len(prefix) :].strip()
            if trimmed:
                out.add(trimmed)
    for item in list(out):
        for pat, rep in (
            (r"^department of (?:the )?(.+)$", r"\1 department"),
            (r"^(.+) department$", r"department of \1"),
            (r"^(.+) department$", r"department of the \1"),
            (r"^office of (?:the )?(.+)$", r"\1 office"),
            (r"^(.+) office$", r"office of \1"),
            (r"^(.+) office$", r"office of the \1"),
            (r"^bureau of (?:the )?(.+)$", r"\1 bureau"),
            (r"^(.+) bureau$", r"bureau of \1"),
            (r"^(.+) bureau$", r"bureau of the \1"),
        ):
            if re.match(pat, item):
                out.add(re.sub(pat, rep, item))
    return {x for x in out if x}


def validate_witness_key(raw: str) -> str:
    """Validate and return a canonical CT ``witness_key`` via ``refspec.spicyentities.WitnessAppearanceKey``."""
    return WitnessAppearanceKey.parse(raw).canonical_id


def validate_bioguide_id(raw: str) -> str:
    """Validate and return a canonical ``bioguide`` ID via ``refspec.spicyentities.BioguideKey``."""
    return BioguideKey.parse(raw).canonical_id


def validate_fjc_nid(raw: str) -> str:
    """Validate and return a canonical ``fjc`` NID via ``refspec.spicyentities.FjcJudgeKey``."""
    return FjcJudgeKey.parse(raw).canonical_id


def validate_senate_nomination_id(raw: str) -> str:
    """Validate and return a canonical ``senate_nomination`` ID via ``refspec.spicyentities.SenateNominationIdKey``."""
    return SenateNominationIdKey.parse(raw).canonical_id


def has_military_rank(rank: str | None, name: str | None) -> bool:
    """Return True when a CT witness carries a military rank field or leading military rank prefix."""
    if rank is not None and rank.strip() != "":
        return True
    cleaned_name = _clean_str(name)
    if not cleaned_name:
        return False
    return bool(_MILITARY_PREFIX_RE.match(cleaned_name))


def is_federal_judicial_cue(
    org_kind: str | None,
    position: str | None,
    organization: str | None,
) -> tuple[bool, str]:
    """Return ``(matched, cue_source)`` for federal judicial witnesses, excluding state/local courts."""
    text = f"{position or ''} {organization or ''}".strip()
    has_explicit_fed = bool(_EXPLICIT_FEDERAL_COURT_RE.search(text))
    if _STATE_LOCAL_COURT_RE.search(text) and not has_explicit_fed:
        return False, ""
    if org_kind == "judicial":
        return True, "org_kind:judicial"
    if _FEDERAL_JUDICIAL_CUE_RE.search(text):
        return True, "title_or_court_cue"
    return False, ""


def extract_hearing_year(
    *,
    meeting_date: date | None,
    congress: int | None,
    package_id: str | None,
    occasion: str | None,
    person_first_seen: date | None,
    person_last_seen: date | None,
    last_listed_on: date | None = None,
) -> int | None:
    """Derive hearing year from authoritative CT hearing metadata in descending order of precision."""
    if meeting_date is not None:
        return meeting_date.year
    if congress is not None:
        return 1789 + (int(congress) - 1) * 2
    for text in (package_id, occasion):
        if text:
            m = _CONGRESS_PKG_RE.search(text)
            if m:
                return 1789 + (int(m.group(1)) - 1) * 2
    if person_first_seen is not None:
        return person_first_seen.year
    if person_last_seen is not None:
        return person_last_seen.year
    if last_listed_on is not None:
        return last_listed_on.year
    return None


def parse_civilian_nomination_description(description: str) -> tuple[str, str, str | None] | None:
    """Parse ``(raw_name, clean_name, state)`` from a single-named civilian Senate nomination description."""
    text = _clean_str(description)
    if not text or _BULK_NOM_LIST_RE.match(text):
        return None
    m = NOM_RE.match(text)
    if not m:
        return None
    raw_name = m.group("name").strip()
    clean_name = _NOM_MIL_SUFFIX_RE.sub("", _NOM_RANK_PREFIX_RE.sub("", raw_name)).strip()
    if not clean_name or sdp.is_non_person_or_error_name(clean_name):
        return None
    tail = text[len(raw_name) : len(raw_name) + 96]
    sm = _NOM_STATE_RE.search(tail)
    state = sm.group("state").strip() if sm else None
    return raw_name, clean_name, state


def _middle_initial_set(norm: sdp.NormalizedPersonName) -> set[str]:
    """Return single-letter middle initials present on a normalized name (handles compound middles)."""
    out: set[str] = set()
    if norm.middle:
        for tok in norm.middle.split():
            if tok and tok[0].isalpha():
                out.add(tok[0])
    if norm.middle_initial:
        for ch in norm.middle_initial:
            if ch.isalpha():
                out.add(ch)
    return out


def _position_matches_nominated_office(witness_position: str | None, nom_description: str) -> bool:
    """Return True when the witness position explicitly names the nominated executive office."""
    pos = _clean_str(witness_position).lower()
    desc = _clean_str(nom_description).lower()
    if not pos or not desc:
        return False
    # Never treat an OIG / Inspector General witness as matching a non-IG office.
    if _OIG_ROLE_RE.search(pos) and not _OIG_ROLE_RE.search(desc):
        return False

    # Extract nominated office clause after "to be " / "to serve ... as ".
    m = re.search(r"\bto\s+be\s+(?:an?\s+|the\s+)?([^,.;]+)", desc)
    if not m:
        m = re.search(r"\bto\s+serve\b[^,.;]*\bas\s+(?:an?\s+|the\s+)?([^,.;]+)", desc)
    if not m:
        return False
    office = m.group(1).strip()

    if re.match(r"^secretary\s+of\b", office) or office == "secretary":
        return bool(
            re.search(r"(?<!assistant\s)(?<!deputy\s)(?<!under\s)(?<!associate\s)(?<!press\s)(?<!executive\s)\bsecretary\b", pos)
        )
    if re.search(r"\bdeputy\s+secretary\b", office):
        return bool(re.search(r"\bdeputy\s+secretary\b", pos))
    if re.search(r"\bunder\s+secretary\b", office):
        return bool(re.search(r"\bunder\s+secretary\b", pos))
    if re.search(r"\bassistant\s+secretary\b", office):
        return bool(re.search(r"(?<!deputy\s)\bassistant\s+secretary\b", pos))
    if re.match(r"^attorney\s+general\b", office):
        return bool(re.search(r"(?<!assistant\s)(?<!deputy\s)(?<!associate\s)\battorney\s+general\b", pos))
    if re.search(r"\b(?:special\s+)?inspector\s+general\b", office):
        return bool(re.search(r"\binspector\s+general\b", pos))
    if re.search(r"\bchief\s+financial\s+officer\b", office):
        return bool(re.search(r"\bchief\s+financial\s+officer\b|\bcfo\b", pos))
    if re.search(r"\bgeneral\s+counsel\b", office):
        return bool(re.search(r"\bgeneral\s+counsel\b", pos))
    if re.search(r"\bcomptroller\b", office):
        return bool(re.search(r"\bcomptroller\b", pos))
    if re.search(r"\badministrator\b", office):
        return bool(re.search(r"\badministrator\b", pos))
    if re.search(r"\bcommissioner\b", office):
        return bool(re.search(r"\bcommissioner\b", pos))
    if re.search(r"\bdirector\b", office):
        return bool(re.search(r"\bdirector\b", pos))
    if re.search(r"\bchair(?:man|woman|person)?\b", office):
        return bool(re.search(r"\bchair(?:man|woman|person)?\b", pos))
    if re.search(r"\bambassador\b", office):
        return bool(re.search(r"\bambassador\b", pos))
    if re.search(r"\bgovernor\b|\bmember\s+of\s+the\s+board\b", office):
        return bool(re.search(r"\bgovernor\b|\bmember\b|\bchair(?:man|woman|person)?\b", pos))
    return False


# --- Upstream acquisition & verification ----------------------------------------------------------


def fetch_pinned_parquets(
    raw_dir: Path,
    *,
    pins: Sequence[UpstreamPin] = PINNED_UPSTREAM_FILES,
    user_agent: str = USER_AGENT,
    force: bool = False,
) -> list[dict[str, Any]]:
    """Download and SHA-256-verify every pinned upstream Parquet into ``raw_dir``."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    receipts: list[dict[str, Any]] = []
    for pin in pins:
        target = raw_dir / pin.filename
        if not force and target.is_file():
            existing_size = target.stat().st_size
            existing_sha = sha256_file(target)
            if existing_size == pin.byte_size and existing_sha == pin.sha256:
                receipts.append({
                    "path": f"raw/{pin.filename}",
                    "family": pin.family,
                    "url": pin.url,
                    "sha256": existing_sha,
                    "bytes": existing_size,
                    "fetched_at": utc_now_iso(),
                    "user_agent": user_agent,
                    "cache_hit": True,
                })
                continue
        status, _headers, body = http_get_bytes(pin.url, user_agent=user_agent, timeout=180)
        if status != 200:
            raise RuntimeError(f"GET {pin.url} returned HTTP {status} (expected 200)")
        got_sha = sha256_bytes(body)
        if len(body) != pin.byte_size or got_sha != pin.sha256:
            raise ValueError(
                f"Pinned upstream mismatch for {pin.filename}: "
                f"got {len(body)} B / {got_sha}, expected {pin.byte_size} B / {pin.sha256}"
            )
        atomic_write_bytes(target, body)
        receipts.append({
            "path": f"raw/{pin.filename}",
            "family": pin.family,
            "url": pin.url,
            "sha256": got_sha,
            "bytes": len(body),
            "fetched_at": utc_now_iso(),
            "user_agent": user_agent,
            "cache_hit": False,
        })
    return receipts


def verify_raw_pins(raw_dir: Path, *, pins: Sequence[UpstreamPin] = PINNED_UPSTREAM_FILES) -> None:
    """Verify every pinned upstream Parquet in ``raw_dir`` against its pinned byte size and SHA-256."""
    errors: list[str] = []
    for pin in pins:
        target = raw_dir / pin.filename
        if not target.is_file():
            errors.append(f"missing {pin.filename}")
            continue
        size = target.stat().st_size
        digest = sha256_file(target)
        if size != pin.byte_size:
            errors.append(f"{pin.filename}: size {size} != expected {pin.byte_size}")
        elif digest != pin.sha256:
            errors.append(f"{pin.filename}: sha256 {digest} != expected {pin.sha256}")
    if errors:
        raise ValueError("Pinned upstream Parquet verification failed: " + "; ".join(errors))


# --- Catalog reference & nomination clustering ----------------------------------------------------


def build_catalog_reference(
    catalog_linked_dir: Path,
    *,
    fjc_judges_path: Path | None = None,
) -> CatalogReference:
    """Load live spine targets, exclusions, and federal org bridge from a SpicyEntities catalog directory."""
    linked_dir = (
        catalog_linked_dir / "tables" / "linked"
        if (catalog_linked_dir / "tables" / "linked").is_dir()
        else catalog_linked_dir
    )
    required = (
        "people.parquet",
        "entity-identifiers.parquet",
        "organizations.parquet",
        "entity-labels.parquet",
        "review-queue.parquet",
    )
    missing = [name for name in required if not (linked_dir / name).is_file()]
    if missing:
        raise FileNotFoundError(f"Missing catalog linked Parquet(s) in {linked_dir}: {', '.join(missing)}")

    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")

        fjc_meta: dict[str, tuple[int | None, int | None]] = {}
        if fjc_judges_path is not None and fjc_judges_path.is_file():
            for nid, by_raw, dy_raw in con.execute(
                f"SELECT CAST(nid AS VARCHAR), birth_year_raw, death_year_raw "
                f"FROM read_parquet('{fjc_judges_path.as_posix()}')"
            ).fetchall():
                fjc_meta[str(nid)] = (_extract_year(by_raw), _extract_year(dy_raw))

        people_p = (linked_dir / "people.parquet").as_posix()
        ids_p = (linked_dir / "entity-identifiers.parquet").as_posix()
        orgs_p = (linked_dir / "organizations.parquet").as_posix()
        labels_p = (linked_dir / "entity-labels.parquet").as_posix()
        queue_p = (linked_dir / "review-queue.parquet").as_posix()

        active_publishable_bioguides: dict[str, tuple[str, str]] = {}
        for bid, pid, cname in con.execute(f"""
            SELECT ei.source_identifier, p.person_id, p.canonical_name
            FROM read_parquet('{ids_p}') ei
            JOIN read_parquet('{people_p}') p ON p.person_id = ei.person_id
            WHERE ei.source_system = 'bioguide'
              AND ei.valid_through IS NULL
              AND p.status = 'active'
              AND p.audience = 'publishable'
        """).fetchall():
            active_publishable_bioguides[str(bid)] = (str(pid), str(cname))

        active_fjc_judges: list[FjcTarget] = []
        for fid, pid, cname, pby, aud in con.execute(f"""
            SELECT ei.source_identifier, p.person_id, p.canonical_name, p.birth_year, p.audience
            FROM read_parquet('{ids_p}') ei
            JOIN read_parquet('{people_p}') p ON p.person_id = ei.person_id
            WHERE ei.source_system = 'fjc'
              AND ei.valid_through IS NULL
              AND p.status = 'active'
            ORDER BY ei.source_identifier, p.person_id
        """).fetchall():
            mby, mdy = fjc_meta.get(str(fid), (None, None))
            active_fjc_judges.append(
                FjcTarget(
                    fjc_nid=str(fid),
                    person_id=str(pid),
                    canonical_name=str(cname),
                    birth_year=mby if mby is not None else (int(pby) if pby is not None else None),
                    death_year=mdy,
                    audience=str(aud),
                )
            )

        existing_witness_keys = frozenset(
            str(r[0])
            for r in con.execute(f"""
                SELECT DISTINCT source_identifier
                FROM read_parquet('{ids_p}')
                WHERE source_system = '{SYSTEM_WITNESS}'
            """).fetchall()
        )

        # Preserve EVERY witness_key touched by an unratified/held identity-review-quarantine pair.
        held_quarantine_witness_keys = frozenset(
            str(r[0])
            for r in con.execute(f"""
                SELECT left_source_identifier AS wk
                FROM read_parquet('{queue_p}')
                WHERE category = 'identity-review-quarantine'
                  AND (disposition IS DISTINCT FROM 'closed'
                       OR ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted')
                  AND left_source_system = '{SYSTEM_WITNESS}'
                  AND left_source_identifier IS NOT NULL
                UNION
                SELECT right_source_identifier AS wk
                FROM read_parquet('{queue_p}')
                WHERE category = 'identity-review-quarantine'
                  AND (disposition IS DISTINCT FROM 'closed'
                       OR ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted')
                  AND right_source_system = '{SYSTEM_WITNESS}'
                  AND right_source_identifier IS NOT NULL
            """).fetchall()
        )

        fr_agency_to_se_org: dict[str, str] = {}
        wikidata_to_se_org: dict[str, str] = {}
        se_org_parent: dict[str, str] = {}
        se_org_name: dict[str, str] = {}
        se_org_kind: dict[str, str] = {}
        se_org_slug_to_id: dict[str, str] = {}
        se_org_name_variants: dict[str, set[str]] = defaultdict(set)

        for oid, cname, okind, pid, ssys, sid in con.execute(f"""
            SELECT o.org_id, o.canonical_name, o.org_kind, o.parent_org_id,
                   ei.source_system, ei.source_identifier
            FROM read_parquet('{orgs_p}') o
            JOIN read_parquet('{ids_p}') ei ON ei.org_id = o.org_id
            WHERE o.org_kind IN ('federal_agency', 'court')
        """).fetchall():
            soid = str(oid)
            se_org_name[soid] = str(cname)
            se_org_kind[soid] = str(okind)
            if pid:
                se_org_parent[soid] = str(pid)
            if ssys == "federal_register_agency":
                fr_agency_to_se_org[str(sid)] = soid
            elif ssys == "wikidata_org":
                wikidata_to_se_org[str(sid)] = soid
            elif ssys == "federal_agencies":
                se_org_slug_to_id[str(sid)] = soid
            for variant in _org_name_variants(str(cname)):
                se_org_name_variants[variant].add(soid)

        for eid, label in con.execute(f"""
            SELECT l.entity_id, l.label
            FROM read_parquet('{labels_p}') l
            JOIN read_parquet('{orgs_p}') o ON o.org_id = l.entity_id
            WHERE o.org_kind IN ('federal_agency', 'court')
        """).fetchall():
            for variant in _org_name_variants(str(label)):
                se_org_name_variants[variant].add(str(eid))

        return CatalogReference(
            active_publishable_bioguides=active_publishable_bioguides,
            active_fjc_judges=active_fjc_judges,
            existing_witness_keys=existing_witness_keys,
            held_quarantine_witness_keys=held_quarantine_witness_keys,
            fr_agency_to_se_org=fr_agency_to_se_org,
            wikidata_to_se_org=wikidata_to_se_org,
            se_org_parent=se_org_parent,
            se_org_name=se_org_name,
            se_org_kind=se_org_kind,
            se_org_slug_to_id=se_org_slug_to_id,
            se_org_name_variants=dict(se_org_name_variants),
        )
    finally:
        con.close()


def dedupe_and_cluster_nominations(
    nominations_table: pa.Table,
    *,
    org_resolver: Callable[[str | None], str | None],
) -> tuple[list[NomineeCluster], Counter[str]]:
    """Deduplicate, filter single-named civilian rows, and cluster Senate nominations.

    Each resulting ``NomineeCluster`` is anchored on the earliest
    ``(congress, int(number), part_number or 0)`` ``senate_nomination`` ID, matching Stream 3A.
    """
    stats: Counter[str] = Counter()
    stats["nominations:raw_rows"] = nominations_table.num_rows

    con = duckdb.connect(":memory:")
    try:
        con.register("nom_raw", nominations_table)
        deduped = con.execute("""
            SELECT nomination_id, congress, number, part_number, organization,
                   received_date, is_civilian, is_military, description
            FROM (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY nomination_id
                    ORDER BY update_date DESC NULLS LAST,
                             detail_update_date DESC NULLS LAST,
                             list_update_date DESC NULLS LAST,
                             source_revision_sha256 DESC NULLS LAST
                ) AS _rn
                FROM nom_raw
            )
            WHERE _rn = 1
            ORDER BY nomination_id
        """).fetchall()
    finally:
        con.close()

    stats["nominations:deduped_rows"] = len(deduped)

    parsed: list[NominationRecord] = []
    for nid_raw, cong_raw, num_raw, part_raw, org_raw, rdate, _is_civ, is_mil, desc in deduped:
        if bool(is_mil):
            stats["nominations:excluded_military"] += 1
            continue
        desc_text = _clean_str(desc)
        if not desc_text or _BULK_NOM_LIST_RE.match(desc_text):
            stats["nominations:excluded_bulk_or_blank"] += 1
            continue
        nid = validate_senate_nomination_id(_clean_str(nid_raw))
        parsed_desc = parse_civilian_nomination_description(desc_text)
        if parsed_desc is None:
            stats["nominations:unparsed"] += 1
            continue
        raw_name, clean_name, state = parsed_desc
        norm = sdp.normalize_person_name(clean_name)
        if not (norm.first and norm.last):
            stats["nominations:unnormalizable_name"] += 1
            continue
        cong = int(cong_raw)
        num = int(num_raw)
        part = int(part_raw) if (part_raw is not None and str(part_raw).strip() != "") else 0
        nom_year = _extract_year(rdate) or (1789 + (cong - 1) * 2)
        se_org = org_resolver(org_raw)
        parsed.append(
            NominationRecord(
                nomination_id=nid,
                sort_key=(cong, num, part),
                raw_name=raw_name,
                clean_name=clean_name,
                normalized=norm,
                state=state,
                org_raw=_clean_str(org_raw) or None,
                se_org_id=se_org,
                nom_year=nom_year,
                description=desc_text,
            )
        )

    stats["nominations:civilian_single_named"] = len(parsed)

    by_fl: dict[tuple[str, str], list[NominationRecord]] = defaultdict(list)
    for rec in parsed:
        by_fl[(rec.normalized.first, rec.normalized.last)].append(rec)

    clusters: list[NomineeCluster] = []
    for (first, last), recs in sorted(by_fl.items()):
        recs_sorted = sorted(recs, key=lambda r: (r.sort_key, r.nomination_id))
        n = len(recs_sorted)
        parent = list(range(n))

        def _find(x: int) -> int:
            while parent[x] != x:
                parent[x] = parent[parent[x]]
                x = parent[x]
            return x

        def _can_merge_components(ri: int, rj: int) -> bool:
            members_i = [recs_sorted[k] for k in range(n) if _find(k) == ri]
            members_j = [recs_sorted[k] for k in range(n) if _find(k) == rj]
            for mi in members_i:
                for mj in members_j:
                    if sdp.middle_names_conflict(mi.normalized.middle, mj.normalized.middle):
                        return False
                    if sdp.suffixes_conflict(mi.normalized.suffix, mj.normalized.suffix):
                        return False
            return True

        for i in range(n):
            for j in range(i + 1, n):
                a, b = recs_sorted[i], recs_sorted[j]
                if sdp.middle_names_conflict(a.normalized.middle, b.normalized.middle):
                    continue
                if sdp.suffixes_conflict(a.normalized.suffix, b.normalized.suffix):
                    continue
                same_state = bool(a.state and b.state and a.state.lower() == b.state.lower())
                same_org = bool(a.org_raw and b.org_raw and a.org_raw.lower() == b.org_raw.lower())
                full_mid = bool(
                    a.normalized.middle
                    and b.normalized.middle
                    and len(a.normalized.middle) >= 2
                    and a.normalized.middle == b.normalized.middle
                )
                if not (same_state or same_org or full_mid):
                    continue
                ri, rj = _find(i), _find(j)
                if ri != rj and _can_merge_components(ri, rj):
                    parent[rj] = ri

        comps: dict[int, list[NominationRecord]] = defaultdict(list)
        for i in range(n):
            comps[_find(i)].append(recs_sorted[i])
        for comp in comps.values():
            comp.sort(key=lambda r: (r.sort_key, r.nomination_id))
            # Prefer longest display name in cluster as canonical_name (most complete middle/suffix).
            best_name = max(comp, key=lambda r: (len(r.clean_name), -r.sort_key[0], -r.sort_key[1])).clean_name
            clusters.append(
                NomineeCluster(
                    anchor_nomination_id=comp[0].nomination_id,
                    canonical_name=best_name,
                    first=first,
                    last=last,
                    records=tuple(comp),
                )
            )

    clusters.sort(key=lambda c: (c.records[0].sort_key, c.anchor_nomination_id))
    stats["nominations:nominee_clusters"] = len(clusters)
    return clusters, stats


# --- Bundle builder -------------------------------------------------------------------------------


def build_ct_official_witnesses_bundle(
    raw_dir: Path,
    output_dir: Path,
    *,
    catalog_ref: CatalogReference | None = None,
    catalog_linked_dir: Path | None = None,
    nominee_clusters: Sequence[NomineeCluster] | None = None,
    receipts_path: Path | None = None,
    raw_receipts: Sequence[Mapping[str, Any]] | None = None,
    verify_pins: bool = True,
) -> dict[str, Any]:
    """Build deterministic link-only CT-OFFICIALS Parquet outputs and ``RECEIPTS.json``."""
    raw_dir = Path(raw_dir).expanduser().resolve()
    output_dir = Path(output_dir).expanduser().resolve()
    if verify_pins:
        verify_raw_pins(raw_dir)

    fjc_judges_path = raw_dir / "fjc_judges.parquet"
    if catalog_ref is None:
        if catalog_linked_dir is None:
            raise ValueError("Either catalog_ref or catalog_linked_dir must be supplied")
        catalog_ref = build_catalog_reference(
            catalog_linked_dir,
            fjc_judges_path=fjc_judges_path if fjc_judges_path.is_file() else None,
        )

    stats: Counter[str] = Counter()

    # 1. Load & cluster Senate nominations unless pre-clustered nominee table was provided.
    if nominee_clusters is None:
        nom_path = raw_dir / "nominations.parquet"
        if not nom_path.is_file():
            raise FileNotFoundError(f"Missing nominations.parquet in {raw_dir}")
        nom_table = pq.read_table(nom_path)
        nominee_clusters_list, nom_stats = dedupe_and_cluster_nominations(
            nom_table,
            org_resolver=catalog_ref.resolve_nomination_org,
        )
        stats.update(nom_stats)
    else:
        nominee_clusters_list = list(nominee_clusters)
        stats["nominations:nominee_clusters"] = len(nominee_clusters_list)

    nom_by_fl: dict[tuple[str, str], list[NomineeCluster]] = defaultdict(list)
    for cl in nominee_clusters_list:
        nom_by_fl[(cl.first, cl.last)].append(cl)

    # 2. Index active FJC judges by normalized (first, last).
    fjc_by_fl: dict[tuple[str, str], list[tuple[FjcTarget, sdp.NormalizedPersonName]]] = defaultdict(list)
    for target in catalog_ref.active_fjc_judges:
        norm = sdp.normalize_person_name(target.canonical_name)
        if norm.first and norm.last:
            fjc_by_fl[(norm.first, norm.last)].append((target, norm))

    # 3. Load CT tables via DuckDB and build CT org -> seed-v32 federal org bridge.
    wit_p = (raw_dir / "witnesses.parquet").as_posix()
    ppl_p = (raw_dir / "people.parquet").as_posix()
    mtg_p = (raw_dir / "meetings.parquet").as_posix()
    worg_p = (raw_dir / "witness_organizations.parquet").as_posix()
    org_p = (raw_dir / "organizations.parquet").as_posix()
    oid_p = (raw_dir / "organization_ids.parquet").as_posix()

    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")

        all_ct_person_keys: frozenset[str] = frozenset(
            str(r[0])
            for r in con.execute(
                f"SELECT person_key FROM read_parquet('{ppl_p}') WHERE person_key IS NOT NULL"
            ).fetchall()
        )

        # Bridge CT org_id -> live seed-v32 org_id via `fr_agency` (293/293) and `wikidata` (when federal/court).
        ct_org_to_se_org: dict[str, str] = {}
        for ct_oid, scheme, val in con.execute(
            f"SELECT org_id, scheme, value FROM read_parquet('{oid_p}') WHERE scheme IN ('fr_agency', 'wikidata')"
        ).fetchall():
            sct = str(ct_oid)
            sval = str(val)
            if scheme == "fr_agency" and sval in catalog_ref.fr_agency_to_se_org:
                ct_org_to_se_org[sct] = catalog_ref.fr_agency_to_se_org[sval]
            elif scheme == "wikidata" and sct not in ct_org_to_se_org and sval in catalog_ref.wikidata_to_se_org:
                ct_org_to_se_org[sct] = catalog_ref.wikidata_to_se_org[sval]
        stats["ct_org_bridge:bridged_orgs"] = len(ct_org_to_se_org)

        total_rows, superseded_rows = con.execute(
            f"SELECT COUNT(*), COUNT(*) FILTER (WHERE superseded_by IS NOT NULL) FROM read_parquet('{wit_p}')"
        ).fetchone()
        stats["witnesses:total"] = int(total_rows)
        stats["witnesses:excluded_superseded"] = int(superseded_rows)

        wit_rows = con.execute(f"""
            SELECT
                w.witness_key,
                w.person_key,
                w.name,
                w.rank,
                w.position,
                w.organization,
                w.witness_type,
                w.bioguide_id,
                w.matched_bioguide_id,
                w.match_basis,
                w.occasion,
                w.package_id,
                m.meeting_date,
                m.congress,
                p.first_seen_date,
                p.last_seen_date,
                w.last_listed_on,
                wo.org_id AS ct_org_id,
                o.kind AS ct_org_kind,
                o.display_name AS ct_org_name
            FROM read_parquet('{wit_p}') w
            LEFT JOIN read_parquet('{mtg_p}') m ON m.event_id = w.event_id
            LEFT JOIN read_parquet('{ppl_p}') p ON p.person_key = w.person_key
            LEFT JOIN read_parquet('{worg_p}') wo ON wo.witness_key = w.witness_key AND wo.field = 'organization'
            LEFT JOIN read_parquet('{org_p}') o ON o.org_id = wo.org_id
            WHERE w.superseded_by IS NULL
            ORDER BY w.witness_key, wo.org_id NULLS LAST
        """).fetchall()

        # Pre-index observed middle initials per CT person_key (including people.name_variants if present)
        # and per (first, last, bridged_se_org_id) across all active CT witnesses to guard against
        # same-agency homonyms when an individual appearance omits a middle initial.
        pk_middles: dict[str, set[str]] = defaultdict(set)
        org_fl_middles: dict[tuple[str, str, str], set[str]] = defaultdict(set)
        ppl_cols = {
            c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{ppl_p}')").fetchall()
        }
        if "name_variants" in ppl_cols:
            for pk_val, p_name_val, variants in con.execute(
                f"SELECT person_key, name, name_variants FROM read_parquet('{ppl_p}') WHERE person_key IS NOT NULL"
            ).fetchall():
                spk = str(pk_val)
                for nm in (p_name_val, *(variants or ())):
                    if nm:
                        pk_middles[spk] |= _middle_initial_set(sdp.normalize_person_name(str(nm)))
    finally:
        con.close()

    for row in wit_rows:
        w_pk = _clean_str(row[1]) or None
        w_nm = _clean_str(row[2])
        w_ct_oid = _clean_str(row[17]) or None
        if not w_nm:
            continue
        w_norm = sdp.normalize_person_name(w_nm)
        w_mis = _middle_initial_set(w_norm)
        if not w_mis:
            continue
        if w_pk:
            pk_middles[w_pk] |= w_mis
        if w_ct_oid and w_ct_oid in ct_org_to_se_org and w_norm.first and w_norm.last:
            se_oid = ct_org_to_se_org[w_ct_oid]
            for anc_oid in catalog_ref.ancestors(se_oid):
                org_fl_middles[(w_norm.first, w_norm.last, anc_oid)] |= w_mis

    excluded_wks = catalog_ref.excluded_witness_keys
    bio_targets = catalog_ref.active_publishable_bioguides

    bio_links: list[dict[str, Any]] = []
    fjc_links: list[dict[str, Any]] = []
    nom_links: list[dict[str, Any]] = []
    seen_output_wks: set[str] = set()

    for row in wit_rows:
        (
            wk_raw,
            pk_raw,
            name_raw,
            rank_raw,
            pos_raw,
            org_raw,
            wtype_raw,
            bio_direct,
            bio_matched,
            match_basis_raw,
            occasion_raw,
            pkg_raw,
            meeting_date,
            congress,
            p_first_seen,
            p_last_seen,
            last_listed_on,
            ct_oid_raw,
            ct_okind_raw,
            ct_oname_raw,
        ) = row

        wk = _clean_str(wk_raw)
        pk = _clean_str(pk_raw) or None
        wtype = _clean_str(wtype_raw) or None
        name = _clean_str(name_raw)
        pos = _clean_str(pos_raw) or None
        org_txt = _clean_str(org_raw) or None
        ct_oid = _clean_str(ct_oid_raw) or None
        ct_okind = _clean_str(ct_okind_raw) or None
        ct_oname = _clean_str(ct_oname_raw) or None
        match_basis = _clean_str(match_basis_raw) or None

        if wk in excluded_wks:
            if wk in catalog_ref.held_quarantine_witness_keys:
                stats["witnesses:excluded_quarantine_held"] += 1
            else:
                stats["witnesses:excluded_existing_v32"] += 1
            continue

        if wtype in NON_TESTIFYING_WITNESS_TYPES:
            stats["witnesses:excluded_non_testifying"] += 1
            continue

        if wtype == "member_statement" and pk is None:
            stats["witnesses:excluded_member_statement_null_pk"] += 1
            continue

        if not name:
            stats["witnesses:excluded_blank_name"] += 1
            continue

        # Validate CT witness_key grammar & enforce `guard:no-person-key-as-witness-key` BEFORE any stratum.
        try:
            wk_valid = validate_witness_key(wk)
        except KeyErrorDiagnostic:
            stats["witnesses:excluded_invalid_witness_key"] += 1
            continue
        if wk_valid == pk or wk_valid in all_ct_person_keys:
            raise ValueError(
                f"guard:no-person-key-as-witness-key violation: witness_key={wk_valid!r} collides with CT person_key"
            )
        if wk_valid in seen_output_wks:
            stats["witnesses:excluded_duplicate_witness_key"] += 1
            continue

        # --- Stratum 1: 3C:ct_bio (direct bioguide_id -> fallback matched_bioguide_id -> active publishable bioguide) ---
        # Checked BEFORE military-rank, ALLOWED_CT_ORG_KINDS, and is_non_person_or_error_name filters so sitting
        # Members tagged with a state/university/caucus org or MODS committee prefix are not falsely dropped.
        bio_direct_s = _clean_str(bio_direct)
        bio_matched_s = _clean_str(bio_matched)
        if bio_direct_s or bio_matched_s:
            bio_cand = ""
            if bio_direct_s and bio_direct_s in bio_targets:
                bio_cand = bio_direct_s
            elif bio_matched_s and bio_matched_s in bio_targets:
                bio_cand = bio_matched_s
            if bio_cand:
                stats["witnesses:public_federal_candidates"] += 1
                hyear = extract_hearing_year(
                    meeting_date=meeting_date,
                    congress=congress,
                    package_id=pkg_raw,
                    occasion=occasion_raw,
                    person_first_seen=p_first_seen,
                    person_last_seen=p_last_seen,
                    last_listed_on=last_listed_on,
                )
                locator = f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#witness_key={wk_valid}"
                bio_id = validate_bioguide_id(bio_cand)
                _pid, target_cname = bio_targets[bio_id]
                seen_output_wks.add(wk_valid)
                bio_links.append({
                    "witness_key": wk_valid,
                    "person_key": pk,
                    "target_system": SYSTEM_BIOGUIDE,
                    "target_identifier": bio_id,
                    "witness_name": name,
                    "witness_position": pos,
                    "witness_organization": org_txt,
                    "ct_org_kind": ct_okind,
                    "target_canonical_name": target_cname,
                    "match_basis": match_basis,
                    "hearing_year": hyear,
                    "evidence_grade": GRADE_CT_BIO,
                    "method_version": METHOD_CT_BIO,
                    "actor": ACTOR,
                    "locator": locator,
                    "rationale": (
                        f"CT release {CT_RELEASE[:8]} witness appearance {wk_valid} ({name!r}) carries "
                        f"direct bioguide match {bio_id} ({target_cname!r}, basis={match_basis or 'direct'})"
                    ),
                })
                stats["3C:ct_bio:matched"] += 1
            else:
                stats["3C:ct_bio:unresolved_or_non_publishable"] += 1
            continue

        if has_military_rank(rank_raw, name):
            stats["witnesses:excluded_military_rank"] += 1
            continue

        if ct_okind not in ALLOWED_CT_ORG_KINDS:
            stats["witnesses:excluded_non_federal_org"] += 1
            continue

        if sdp.is_non_person_or_error_name(name):
            stats["witnesses:excluded_non_person_name"] += 1
            continue

        stats["witnesses:public_federal_candidates"] += 1

        hyear = extract_hearing_year(
            meeting_date=meeting_date,
            congress=congress,
            package_id=pkg_raw,
            occasion=occasion_raw,
            person_first_seen=p_first_seen,
            person_last_seen=p_last_seen,
            last_listed_on=last_listed_on,
        )
        locator = f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#witness_key={wk_valid}"

        wn = sdp.normalize_person_name(name)
        if wn.is_initial_only_given or not (wn.first and wn.last):
            stats["witnesses:excluded_initial_only_or_incomplete_name"] += 1
            continue

        # --- Stratum 2: 3C:ct_fjc (judicial cue + exact (first, last) + middle/suffix + [25,95]y age, 1:1) ---
        is_jud, jud_cue = is_federal_judicial_cue(ct_okind, pos, org_txt)
        if is_jud:
            fjc_cands: dict[str, tuple[FjcTarget, int | None]] = {}
            for target, fn in fjc_by_fl.get((wn.first, wn.last), ()):
                if sdp.middle_names_conflict(wn.middle, fn.middle):
                    continue
                if sdp.suffixes_conflict(wn.suffix, fn.suffix):
                    continue
                age: int | None = None
                if hyear is not None and target.birth_year is not None:
                    age = hyear - target.birth_year
                    if not (FJC_MIN_HEARING_AGE <= age <= FJC_MAX_HEARING_AGE):
                        continue
                if hyear is not None and target.death_year is not None and hyear > target.death_year + 1:
                    continue
                fjc_cands[target.person_id] = (target, age)
            if len(fjc_cands) == 1:
                target, age = next(iter(fjc_cands.values()))
                fjc_id = validate_fjc_nid(target.fjc_nid)
                seen_output_wks.add(wk_valid)
                fjc_links.append({
                    "witness_key": wk_valid,
                    "person_key": pk,
                    "target_system": SYSTEM_FJC,
                    "target_identifier": fjc_id,
                    "witness_name": name,
                    "witness_position": pos,
                    "witness_organization": org_txt,
                    "ct_org_kind": ct_okind,
                    "target_canonical_name": target.canonical_name,
                    "target_birth_year": target.birth_year,
                    "target_death_year": target.death_year,
                    "hearing_year": hyear,
                    "judge_age_at_hearing": age,
                    "judicial_cue_source": jud_cue,
                    "evidence_grade": GRADE_CT_FJC,
                    "method_version": METHOD_CT_FJC,
                    "actor": ACTOR,
                    "locator": locator,
                    "rationale": (
                        f"CT judicial witness {wk_valid} ({name!r}, cue={jud_cue}, year={hyear}) uniquely "
                        f"matches active FJC judge fjc:{fjc_id} ({target.canonical_name!r}, "
                        f"birth={target.birth_year}, age={age})"
                    ),
                })
                stats["3C:ct_fjc:matched"] += 1
                continue
            if len(fjc_cands) > 1:
                stats["3C:ct_fjc:abstained_ambiguous"] += 1
                continue

        # --- Stratum 3: 3C:ct_nom (bridged federal org lineage + [-4, +15]y window + 1:1 nominee cluster) ---
        if ct_oid is None or ct_oid not in ct_org_to_se_org:
            continue
        if hyear is None:
            stats["3C:ct_nom:skipped_undated"] += 1
            continue
        nom_pool = nom_by_fl.get((wn.first, wn.last))
        if not nom_pool:
            continue

        w_se_org = ct_org_to_se_org[ct_oid]
        w_pos_org = f"{pos or ''} {org_txt or ''}".strip()
        w_is_oig = bool(_OIG_ROLE_RE.search(w_pos_org))
        w_has_un_cue = bool(_UN_WITNESS_CUE_RE.search(w_pos_org))
        w_mis = _middle_initial_set(wn)
        obs_pk_mis = pk_middles.get(pk, set()) if pk else set()
        obs_org_mis = org_fl_middles.get((wn.first, wn.last, w_se_org), set())

        matched_clusters: list[tuple[NomineeCluster, NominationRecord, str, int]] = []
        any_name_window_uncorrob = False

        for cl in nom_pool:
            if any(
                sdp.middle_names_conflict(wn.middle, nr.normalized.middle)
                or sdp.suffixes_conflict(wn.suffix, nr.normalized.suffix)
                for nr in cl.records
            ):
                continue
            if any(NOM_MIN_YEAR_GAP <= (hyear - nr.nom_year) <= NOM_MAX_YEAR_GAP for nr in cl.records):
                any_name_window_uncorrob = True

            cl_mis: set[str] = set()
            for nr in cl.records:
                cl_mis |= _middle_initial_set(nr.normalized)
            # Guard: when witness omits middle name/initial while nominee has one, detect whether CT
            # observes a conflicting middle initial on the same person_key or at the same agency.
            has_conflicting_ct_mi = (
                not wn.middle
                and bool(cl_mis)
                and (
                    any(mi not in cl_mis for mi in obs_pk_mis)
                    or any(mi not in cl_mis for mi in obs_org_mis)
                )
            )

            # Find all same-org-lineage nominations in this cluster inside [-4, +15] years.
            org_hits: list[tuple[NominationRecord, str, int]] = []
            for nr in cl.records:
                rel = catalog_ref.org_lineage_relation(w_se_org, nr.se_org_id)
                if rel is None:
                    continue
                gap = hyear - nr.nom_year
                if not (NOM_MIN_YEAR_GAP <= gap <= NOM_MAX_YEAR_GAP):
                    continue
                # P0-2: Sessional UNGA delegate nominations (often Members of Congress) must not match
                # non-UN State Department witnesses lacking a shared middle initial unless UN/GA/Rep cue present.
                if _UNGA_SESSION_NOM_RE.search(nr.description):
                    shared_mid = bool(w_mis and cl_mis and (w_mis & cl_mis))
                    if not shared_mid and not w_has_un_cue:
                        stats["3C:ct_nom:abstained_unga_delegate"] += 1
                        continue
                # P0-3 (OIG isolation): Never match an OIG/Inspector General witness onto a non-IG
                # Cabinet Secretary / Deputy Secretary / Attorney General / Trust Fund nomination.
                if w_is_oig and not _OIG_ROLE_RE.search(nr.description) and _NON_IG_EXEC_NOM_RE.search(nr.description):
                    stats["3C:ct_nom:abstained_oig_role_mismatch"] += 1
                    continue
                # P0-3 (conflicting middle-initial homonym guard): When witness omits middle initial
                # and CT records a conflicting middle initial for this person_key or same agency,
                # abstain unless the witness position explicitly matches the nominated office.
                if has_conflicting_ct_mi and not _position_matches_nominated_office(pos, nr.description):
                    stats["3C:ct_nom:abstained_conflicting_middle_homonym"] += 1
                    continue
                org_hits.append((nr, rel, gap))
            if org_hits:
                # Prefer exact org match, then smallest |gap|, then earliest nomination sort_key.
                org_hits.sort(key=lambda item: (0 if item[1] == "exact" else 1, abs(item[2]), item[0].sort_key))
                best_nr, best_rel, best_gap = org_hits[0]
                matched_clusters.append((cl, best_nr, best_rel, best_gap))

        if len(matched_clusters) == 1:
            cl, best_nr, best_rel, best_gap = matched_clusters[0]
            anchor_nid = validate_senate_nomination_id(cl.anchor_nomination_id)
            matched_nid = validate_senate_nomination_id(best_nr.nomination_id)
            seen_output_wks.add(wk_valid)
            nom_links.append({
                "witness_key": wk_valid,
                "person_key": pk,
                "target_system": SYSTEM_NOMINATION,
                "target_identifier": anchor_nid,
                "matched_nomination_id": matched_nid,
                "nomination_ids": list(cl.nomination_ids),
                "witness_name": name,
                "witness_position": pos,
                "witness_organization": org_txt,
                "ct_org_id": ct_oid,
                "ct_org_name": ct_oname,
                "ct_org_kind": ct_okind,
                "bridged_se_org_id": w_se_org,
                "bridged_se_org_name": catalog_ref.se_org_name.get(w_se_org),
                "nominee_canonical_name": cl.canonical_name,
                "nominee_org_raw": best_nr.org_raw,
                "nominee_se_org_id": best_nr.se_org_id or "",
                "nominee_se_org_name": catalog_ref.se_org_name.get(best_nr.se_org_id or ""),
                "org_match_kind": best_rel,
                "hearing_year": hyear,
                "nom_year": best_nr.nom_year,
                "year_gap": best_gap,
                "evidence_grade": GRADE_CT_NOM,
                "method_version": METHOD_CT_NOM,
                "actor": ACTOR,
                "locator": locator,
                "rationale": (
                    f"CT federal official witness {wk_valid} ({name!r}, org={catalog_ref.se_org_name.get(w_se_org)!r}, "
                    f"year={hyear}) uniquely matches Senate nominee senate_nomination:{anchor_nid} "
                    f"({cl.canonical_name!r}, nom={matched_nid}, nom_org={best_nr.org_raw!r}, "
                    f"org_match={best_rel}, year_gap={best_gap:+d}y)"
                ),
            })
            stats["3C:ct_nom:matched"] += 1
            stats[f"3C:ct_nom:org_match:{best_rel}"] += 1
        elif len(matched_clusters) > 1:
            stats["3C:ct_nom:abstained_ambiguous"] += 1
        elif any_name_window_uncorrob:
            stats["3C:ct_nom:abstained_uncorroborated_org"] += 1

    # Record distinct CT person_key coverage metrics (purely informational; never attached as identifiers).
    stats["3C:ct_bio:distinct_ct_people"] = len({r["person_key"] for r in bio_links if r["person_key"]})
    stats["3C:ct_fjc:distinct_ct_people"] = len({r["person_key"] for r in fjc_links if r["person_key"]})
    stats["3C:ct_nom:distinct_ct_people"] = len({r["person_key"] for r in nom_links if r["person_key"]})
    stats["3C:ct_nom:distinct_nominee_clusters"] = len({r["target_identifier"] for r in nom_links})
    stats["3C:total_links"] = len(bio_links) + len(fjc_links) + len(nom_links)
    stats["3C:new_ledger_ids"] = 0

    bio_links.sort(key=lambda r: r["witness_key"])
    fjc_links.sort(key=lambda r: r["witness_key"])
    nom_links.sort(key=lambda r: r["witness_key"])

    tables: Mapping[str, tuple[pa.Table, str]] = {
        "ct_bio_links": (_table_from_rows(bio_links, CT_BIO_LINKS_SCHEMA), OUTPUT_FILENAMES["ct_bio_links"]),
        "ct_fjc_links": (_table_from_rows(fjc_links, CT_FJC_LINKS_SCHEMA), OUTPUT_FILENAMES["ct_fjc_links"]),
        "ct_nom_links": (_table_from_rows(nom_links, CT_NOM_LINKS_SCHEMA), OUTPUT_FILENAMES["ct_nom_links"]),
    }

    output_dir.mkdir(parents=True, exist_ok=True)
    bundle_root = receipts_path.parent if receipts_path is not None else output_dir.parent
    output_receipts: list[dict[str, Any]] = []
    outputs_summary: dict[str, dict[str, Any]] = {}

    for key, (table, filename) in tables.items():
        out_path = output_dir / filename
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="zstd")
        payload = buf.getvalue()
        atomic_write_bytes(out_path, payload)
        digest = sha256_bytes(payload)
        rel_path = relative_posix(out_path, bundle_root)
        entry = {
            "name": key,
            "path": rel_path,
            "sha256": digest,
            "bytes": len(payload),
            "rows": table.num_rows,
        }
        output_receipts.append(entry)
        outputs_summary[key] = entry

    if receipts_path is not None:
        if raw_receipts is None:
            raw_entries: list[dict[str, Any]] = []
            for pin in PINNED_UPSTREAM_FILES:
                raw_file = raw_dir / pin.filename
                if raw_file.is_file():
                    raw_entries.append({
                        "path": relative_posix(raw_file, bundle_root),
                        "family": pin.family,
                        "url": pin.url,
                        "sha256": sha256_file(raw_file),
                        "bytes": raw_file.stat().st_size,
                        "user_agent": USER_AGENT,
                    })
        else:
            raw_entries = [dict(r) for r in raw_receipts]

        audit_receipts: list[dict[str, Any]] = []
        audit_dir = bundle_root / "audit"
        for audit_key, audit_filename in AUDIT_FILENAMES.items():
            audit_file = audit_dir / audit_filename
            if audit_file.is_file():
                audit_payload = json.loads(audit_file.read_text(encoding="utf-8"))
                audit_receipts.append({
                    "name": audit_key,
                    "path": relative_posix(audit_file, bundle_root),
                    "sha256": sha256_file(audit_file),
                    "bytes": audit_file.stat().st_size,
                    "stratum": audit_payload.get("stratum"),
                    "N_h": audit_payload.get("N_h"),
                    "n": audit_payload.get("n"),
                    "successes": audit_payload.get("successes"),
                    "errors": audit_payload.get("errors"),
                })

        receipts_doc = {
            "bundle": BUNDLE_NAME,
            "ticket": TICKET_ID,
            "ct_release": CT_RELEASE,
            "actor": ACTOR,
            "link_only": True,
            "new_ledger_ids": 0,
            "generated_at": utc_now_iso(),
            "methods": {
                "ct_bio": METHOD_CT_BIO,
                "ct_fjc": METHOD_CT_FJC,
                "ct_nom": METHOD_CT_NOM,
            },
            "strata": {
                "ct_bio": STRATUM_CT_BIO,
                "ct_fjc": STRATUM_CT_FJC,
                "ct_nom": STRATUM_CT_NOM,
            },
            "files": raw_entries,
            "outputs": output_receipts,
            "audits": audit_receipts,
            "counts": dict(sorted(stats.items())),
        }
        atomic_write_json(receipts_path, receipts_doc)

    return {
        "counts": dict(sorted(stats.items())),
        "outputs": outputs_summary,
    }


# --- Bundle loader & Integrator 3 landing API -----------------------------------------------------


def load_ct_official_witnesses_bundle(
    source: Pins | Path,
    *,
    verify_receipts: bool = False,
) -> CtOfficialWitnessesBundle | None:
    """Load the verified CT-OFFICIALS link-only bundle from a ``Pins`` snapshot or bundle directory."""
    if isinstance(source, Pins):
        present = [key for key in CT_OFFICIALS_PIN_KEYS.values() if key in source]
        if not present:
            return None
        if len(present) != len(CT_OFFICIALS_PIN_KEYS):
            missing = sorted(set(CT_OFFICIALS_PIN_KEYS.values()) - set(present))
            raise ValueError(f"CT-OFFICIALS pins incomplete; missing {missing}")
        receipts_doc = json.loads(source.bytes(CT_OFFICIALS_PIN_KEYS["receipts"]))
        outputs_by_name = {
            entry["name"]: entry
            for entry in receipts_doc.get("outputs", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for table_key in OUTPUT_FILENAMES:
            pin_file = source[CT_OFFICIALS_PIN_KEYS[table_key]]
            rec = outputs_by_name.get(table_key)
            if rec is None or rec.get("sha256") != pin_file.sha256 or int(rec.get("bytes", -1)) != pin_file.byte_size:
                raise ValueError(
                    f"CT-OFFICIALS RECEIPTS.json output entry for {table_key!r} does not match pinned digest/size"
                )
        sha_map = {k: source[CT_OFFICIALS_PIN_KEYS[k]].sha256 for k in OUTPUT_FILENAMES}
        name_map = {k: CT_OFFICIALS_PIN_KEYS[k] for k in OUTPUT_FILENAMES}
        fetched_at = _parse_iso_timestamp(source[CT_OFFICIALS_PIN_KEYS["ct_bio_links"]].fetched_at)
        return CtOfficialWitnessesBundle(
            ct_bio_links=source.table(CT_OFFICIALS_PIN_KEYS["ct_bio_links"]),
            ct_fjc_links=source.table(CT_OFFICIALS_PIN_KEYS["ct_fjc_links"]),
            ct_nom_links=source.table(CT_OFFICIALS_PIN_KEYS["ct_nom_links"]),
            sources=frozenset(sha_map.values()),
            source_sha_by_table=sha_map,
            source_name_by_table=name_map,
            fetched_at=fetched_at,
        )

    bundle_path = Path(source)
    out_dir = bundle_path / "out" if (bundle_path / "out").is_dir() else bundle_path
    receipts_path = (
        bundle_path / "RECEIPTS.json"
        if (bundle_path / "RECEIPTS.json").is_file()
        else out_dir.parent / "RECEIPTS.json"
    )
    fetched_at = datetime(2026, 12, 8, 0, 0, tzinfo=UTC)
    if receipts_path.is_file():
        receipts_doc = json.loads(receipts_path.read_text(encoding="utf-8"))
        if verify_receipts:
            outputs_by_name = {
                entry["name"]: entry
                for entry in receipts_doc.get("outputs", ())
                if isinstance(entry, Mapping) and "name" in entry
            }
            missing_outputs = sorted(set(OUTPUT_FILENAMES) - set(outputs_by_name))
            if missing_outputs:
                raise ValueError(
                    f"CT-OFFICIALS RECEIPTS.json missing required output entries: {missing_outputs}"
                )
            all_entries = [
                *receipts_doc.get("files", ()),
                *receipts_doc.get("outputs", ()),
                *receipts_doc.get("audits", ()),
            ]
            if errs := verify_receipt_digests(receipts_path.parent, all_entries):
                raise ValueError(f"CT-OFFICIALS receipt verification failed: {'; '.join(errs)}")
        ts = receipts_doc.get("generated_at")
        if ts:
            fetched_at = _parse_iso_timestamp(ts)
    elif verify_receipts:
        raise FileNotFoundError(f"CT-OFFICIALS RECEIPTS.json not found near {bundle_path}")

    loaded: dict[str, pa.Table] = {}
    sha_map: dict[str, str] = {}
    name_map: dict[str, str] = {}
    for key, filename in OUTPUT_FILENAMES.items():
        body = (out_dir / filename).read_bytes()
        sha_map[key] = sha256_bytes(body)
        name_map[key] = CT_OFFICIALS_PIN_KEYS[key]
        loaded[key] = pq.read_table(io.BytesIO(body))

    return CtOfficialWitnessesBundle(
        ct_bio_links=loaded["ct_bio_links"],
        ct_fjc_links=loaded["ct_fjc_links"],
        ct_nom_links=loaded["ct_nom_links"],
        sources=frozenset(sha_map.values()),
        source_sha_by_table=sha_map,
        source_name_by_table=name_map,
        fetched_at=fetched_at,
    )


def _claim_row(
    *,
    source_name: str,
    source_sha256: str,
    source_system: str,
    source_identifier: str,
    raw_value: str,
    holder: tuple[str, str],
    claim_source: str,
    locator: str,
) -> dict[str, Any]:
    claim_id = f"clm-{_sha16(source_name, locator, source_system, raw_value, *holder, None)}"
    return {
        "claim_id": claim_id,
        "source_system": source_system,
        "source_identifier": source_identifier,
        "raw_value": raw_value,
        "entity_kind": "person",
        "holder_system": holder[0],
        "holder_identifier": holder[1],
        "claim_source": claim_source,
        "upstream_status": None,
        "valid_from": None,
        "valid_through": None,
        "locator": locator,
        "source_sha256": source_sha256,
    }


def _resolve_target_audience(
    target_key: tuple[str, str],
    target_audience_by_key: Mapping[tuple[str, str], str | tuple[str, str]] | None,
) -> tuple[str, str | None]:
    """Inherit target entity audience fail-closed so ``guard:judgement-audience-within-participants`` holds."""
    if target_audience_by_key is None:
        return INTERNAL_AUDIENCE, None
    entry = target_audience_by_key.get(target_key)
    if entry is None:
        return INTERNAL_AUDIENCE, None
    if isinstance(entry, tuple):
        return entry[0], entry[1]
    return entry, None


def build_ct_official_witnesses_landing(
    bundle: CtOfficialWitnessesBundle,
    *,
    existing_targets: Iterable[tuple[str, str]] | None = None,
    target_audience_by_key: Mapping[tuple[str, str], str | tuple[str, str]] | None = None,
    reserved_witness_keys: Iterable[str] = (),
    nomination_anchor_by_id: Mapping[str, str] | None = None,
    actor: str = ACTOR,
) -> CtOfficialWitnessesLanding:
    """Transform a loaded ``CtOfficialWitnessesBundle`` into Integrator-3-ready link-only structures.

    Invariants:
    - Strictly **link-only**: ``result.new_person_specs == ()`` (``+0`` new ledger IDs).
    - Every ``ct_identifiers`` entry names ``target_system`` and ``target_identifier`` rather than
      assuming ``target_system`` is the entity's ledger anchor (crucial for ``bioguide``-anchored
      FJC judges and ``bioguide``/``fjc``-anchored Senate nominees).
    - Every ``ct_judgements`` entry uses canonical pair ordering ``left <= right`` and inherits
      the target entity's live audience via ``target_audience_by_key``.
    - Emits one L1 ``bundle-identifier-claims`` row per attached ``witness_key``.
    """
    live_targets = frozenset(existing_targets) if existing_targets is not None else None
    reserved_wks = frozenset(reserved_witness_keys)
    result = CtOfficialWitnessesLanding(sources=bundle.sources)
    seen_wks: set[str] = set()
    seen_claim_ids: set[str] = set()

    table_specs: tuple[tuple[str, pa.Table, str, str], ...] = (
        ("ct_bio_links", bundle.ct_bio_links, SYSTEM_BIOGUIDE, METHOD_CT_BIO),
        ("ct_fjc_links", bundle.ct_fjc_links, SYSTEM_FJC, METHOD_CT_FJC),
        ("ct_nom_links", bundle.ct_nom_links, SYSTEM_NOMINATION, METHOD_CT_NOM),
    )

    for table_key, table, expected_sys, expected_method in table_specs:
        source_name = bundle.source_name_by_table[table_key]
        source_sha = bundle.source_sha_by_table[table_key]

        for row in table.to_pylist():
            wk = validate_witness_key(row["witness_key"])
            if wk in reserved_wks:
                result.stats[f"{table_key}:skipped_reserved_witness_key"] += 1
                continue
            if wk in seen_wks:
                raise ValueError(f"Duplicate witness_key {wk!r} across CT-OFFICIALS tables")

            target_sys = row["target_system"]
            if target_sys != expected_sys:
                raise ValueError(f"Unexpected target_system {target_sys!r} in {table_key} (expected {expected_sys!r})")
            method = row["method_version"]
            if method != expected_method:
                raise ValueError(f"Unexpected method_version {method!r} in {table_key} (expected {expected_method!r})")

            target_id = str(row["target_identifier"])
            if target_sys == SYSTEM_BIOGUIDE:
                target_id = validate_bioguide_id(target_id)
            elif target_sys == SYSTEM_FJC:
                target_id = validate_fjc_nid(target_id)
            elif target_sys == SYSTEM_NOMINATION:
                target_id = validate_senate_nomination_id(target_id)
                if nomination_anchor_by_id is not None:
                    remap_candidates = [
                        target_id,
                        row.get("matched_nomination_id"),
                        *(row.get("nomination_ids") or ()),
                    ]
                    for cand_nid in remap_candidates:
                        if cand_nid and str(cand_nid) in nomination_anchor_by_id:
                            target_id = validate_senate_nomination_id(nomination_anchor_by_id[str(cand_nid)])
                            break

            target_key = (target_sys, target_id)
            if live_targets is not None and target_key not in live_targets:
                # Fallback for Senate nominations: check matched_nomination_id or other cluster IDs in live_targets.
                fallback_found = False
                if target_sys == SYSTEM_NOMINATION:
                    candidates = [row.get("matched_nomination_id"), *(row.get("nomination_ids") or ())]
                    for cand_nid in candidates:
                        if cand_nid and (SYSTEM_NOMINATION, str(cand_nid)) in live_targets:
                            target_id = validate_senate_nomination_id(str(cand_nid))
                            target_key = (SYSTEM_NOMINATION, target_id)
                            fallback_found = True
                            break
                if not fallback_found:
                    result.stats[f"{table_key}:target_not_in_spine"] += 1
                    continue

            seen_wks.add(wk)

            claim = _claim_row(
                source_name=source_name,
                source_sha256=source_sha,
                source_system=SYSTEM_WITNESS,
                source_identifier=wk,
                raw_value=wk,
                holder=target_key,
                claim_source=method,
                locator=row["locator"],
            )
            if claim["claim_id"] not in seen_claim_ids:
                seen_claim_ids.add(claim["claim_id"])
                result.claims.append(claim)

            result.ct_identifiers.append({
                "entity_kind": "person",
                "target_system": target_key[0],
                "target_identifier": target_key[1],
                "source_system": SYSTEM_WITNESS,
                "source_identifier": wk,
                "valid_from": None,
                "valid_through": None,
                "method_version": method,
                "locator": row["locator"],
                "source_name": source_name,
                "source_sha256": source_sha,
            })

            left, right = sorted(((SYSTEM_WITNESS, wk), target_key))
            judgement_aud, judgement_ruling = _resolve_target_audience(target_key, target_audience_by_key)
            judgement_row: dict[str, Any] = {
                "kind": "person",
                "left": left,
                "right": right,
                "judgement": "positive",
                "grade": row["evidence_grade"],
                "method": method,
                "actor": actor,
                "created_at": bundle.fetched_at,
                "rationale": row["rationale"],
                "locator": row["locator"],
                "source": source_name,
                "audience": judgement_aud,
            }
            if judgement_ruling is not None:
                judgement_row["audience_ruling"] = judgement_ruling
            result.ct_judgements.append(judgement_row)
            result.stats[f"{table_key}:ready"] += 1

    result.claims.sort(key=lambda r: r["claim_id"])
    result.stats["total:ready"] = len(result.ct_identifiers)
    result.stats["total:new_ledger_ids"] = 0
    return result


# --- Stratified blind-audit sampler & precision registry entries ----------------------------------


def draw_blind_audit_samples(
    bundle: CtOfficialWitnessesBundle,
    *,
    sample_sizes: Mapping[str, int] = AUDIT_SAMPLE_SIZES,
    seed: str = AUDIT_SAMPLE_SEED,
) -> dict[str, list[dict[str, Any]]]:
    """Draw deterministic seeded simple random samples across all three 3C strata."""
    rng = random.Random(seed)
    pools: tuple[tuple[str, pa.Table], ...] = (
        ("ct_bio", bundle.ct_bio_links),
        ("ct_fjc", bundle.ct_fjc_links),
        ("ct_nom", bundle.ct_nom_links),
    )
    out: dict[str, list[dict[str, Any]]] = {}
    for key, table in pools:
        rows = sorted(table.to_pylist(), key=lambda r: r["witness_key"])
        quota = sample_sizes[key]
        if quota > len(rows):
            raise ValueError(f"Audit sample size {quota} for {key!r} exceeds frame size {len(rows)}")
        picked = sorted(rng.sample(rows, quota), key=lambda r: r["witness_key"])
        out[key] = picked
    return out


def audit_registry_entries(
    *,
    optional: bool = True,
    ct_bio_sha256: str | None = AUDIT_CT_BIO_SHA256,
    ct_fjc_sha256: str | None = AUDIT_CT_FJC_SHA256,
    ct_nom_sha256: str | None = AUDIT_CT_NOM_SHA256,
) -> tuple[PostEstimateAuditEntry, PostEstimateAuditEntry, PostEstimateAuditEntry]:
    """Return the three digest-pinned ``PostEstimateAuditEntry`` objects for Wave 3C precision gating."""
    return (
        PostEstimateAuditEntry(
            stratum=STRATUM_CT_BIO,
            evidence_pin=CT_OFFICIALS_AUDIT_PIN_KEYS["ct_bio_audit"],
            N_h=AUDIT_CT_BIO_N_H,
            n=AUDIT_CT_BIO_N,
            successes=AUDIT_CT_BIO_SUCCESSES,
            census=False,
            optional=optional,
            expected_sha256=ct_bio_sha256 or None,
            validator=make_json_audit_validator(
                stratum=STRATUM_CT_BIO,
                N_h=AUDIT_CT_BIO_N_H,
                n=AUDIT_CT_BIO_N,
                successes=AUDIT_CT_BIO_SUCCESSES,
                census=False,
            ),
        ),
        PostEstimateAuditEntry(
            stratum=STRATUM_CT_FJC,
            evidence_pin=CT_OFFICIALS_AUDIT_PIN_KEYS["ct_fjc_audit"],
            N_h=AUDIT_CT_FJC_N_H,
            n=AUDIT_CT_FJC_N,
            successes=AUDIT_CT_FJC_SUCCESSES,
            census=False,
            optional=optional,
            expected_sha256=ct_fjc_sha256 or None,
            validator=make_json_audit_validator(
                stratum=STRATUM_CT_FJC,
                N_h=AUDIT_CT_FJC_N_H,
                n=AUDIT_CT_FJC_N,
                successes=AUDIT_CT_FJC_SUCCESSES,
                census=False,
            ),
        ),
        PostEstimateAuditEntry(
            stratum=STRATUM_CT_NOM,
            evidence_pin=CT_OFFICIALS_AUDIT_PIN_KEYS["ct_nom_audit"],
            N_h=AUDIT_CT_NOM_N_H,
            n=AUDIT_CT_NOM_N,
            successes=AUDIT_CT_NOM_SUCCESSES,
            census=False,
            optional=optional,
            expected_sha256=ct_nom_sha256 or None,
            validator=make_json_audit_validator(
                stratum=STRATUM_CT_NOM,
                N_h=AUDIT_CT_NOM_N_H,
                n=AUDIT_CT_NOM_N,
                successes=AUDIT_CT_NOM_SUCCESSES,
                census=False,
            ),
        ),
    )


# --- CLI entrypoint -------------------------------------------------------------------------------


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for acquiring pinned CT/nominations tables and building the CT-OFFICIALS bundle."""
    parser = argparse.ArgumentParser(
        description="Build the link-only CT Federal Civilian Officials bundle (CT-OFFICIALS, Wave 3C)."
    )
    parser.add_argument(
        "--bundle-dir",
        type=Path,
        required=True,
        help="Target CT-OFFICIALS acquisition directory (creates raw/, out/, and RECEIPTS.json).",
    )
    parser.add_argument(
        "--catalog-dir",
        type=Path,
        required=True,
        help="Live SpicyEntities catalog data directory (containing tables/linked/*.parquet or linked/*.parquet).",
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="Download missing or unverified pinned upstream Parquets with explicit User-Agent.",
    )
    parser.add_argument(
        "--force-fetch",
        action="store_true",
        help="Re-download all pinned upstream Parquets even if already cached with matching SHA-256.",
    )
    parser.add_argument(
        "--no-verify-pins",
        action="store_true",
        help="Skip upstream SHA-256 pin verification (intended only for synthetic test fixtures).",
    )
    args = parser.parse_args(argv)

    bundle_dir = args.bundle_dir.expanduser().resolve()
    raw_dir = bundle_dir / "raw"
    output_dir = bundle_dir / "out"
    receipts_path = bundle_dir / "RECEIPTS.json"

    raw_receipts: list[dict[str, Any]] | None = None
    if args.fetch or args.force_fetch:
        raw_receipts = fetch_pinned_parquets(raw_dir, force=args.force_fetch)

    summary = build_ct_official_witnesses_bundle(
        raw_dir,
        output_dir,
        catalog_linked_dir=args.catalog_dir.expanduser().resolve(),
        receipts_path=receipts_path,
        raw_receipts=raw_receipts,
        verify_pins=not args.no_verify_pins,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
