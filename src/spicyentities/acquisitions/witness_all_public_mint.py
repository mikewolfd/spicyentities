"""Wave 4 All Clean Human Congressional Witness Public Mint acquisition & landing (`WITNESS-ALL-PUBLIC-MINT`, `seed-v37`).

Deduplicates and creates canonical public `spicyentities` profiles for all remaining clean human
congressional hearing witnesses in `congressional-tech` (CT release `679a3112`) NOT already linked
in `seed-v36`, while strictly preserving every privacy, hygiene, quarantine, and precision wall:

1. **Hard Zero-PII Wall (NEVER relaxed):**
   - Any optional read of `internal_dedupe_signals.parquet` uses strictly non-PII corroboration
     (`work_city_states` + `career_years`). ZERO raw emails, phones, streets, DOBs, SSNs, or
     HMAC tokens may EVER appear in emitted Parquets, judgements, rationales, review-queue rows,
     audit JSONs, or `RECEIPTS.json` (enforced fail-closed by `assert_zero_bio_pii()`).

2. **Strict Anti-Org / Anti-Shifted-Column / Anti-Garbage Hygiene (`clean_witness_name_strict()`):**
   - Reuses and strengthens `witness_public_mint.clean_witness_name()`, catching shifted columns
     (org/country/agency in `name` while person name or honorific sits in `position`/`organization`),
     document/newspaper headings, prepositional/question phrases, leading `The `/status tokens,
     embedded roles/honorifics, and leftover non-suffix commas while preserving legitimate accented,
     hyphenated, nobiliary, and credentialed human witnesses (`length` in `[5, 60]`).
   - Excludes ALL open `identity-review-quarantine` holds (`31` open holds), ALL WBE held ambiguous
     targets (including `bd30b46eef994185`), ALL non-testifying witness types (`record_material`,
     `statement_for_record`, `member_statement`), and any `witness_key` matching a CT `person_key`.

3. **Three Strict, Disjoint Passes (ZERO overlap with `seed-v36` `ct_witness_appearance`):**
   - **Pass 1 (`witness-all-link-existing@v1`, `+0` ledger IDs):**
     High-precision links of remaining clean witnesses onto existing active publishable `seed-v36`
     people (preferring `hearing_witness`, `executive_official`, `lobbyist`, `legislator`; never
     `clinician` or `sec_insider`; rejecting ambiguous multi-target hits into `held_candidates`),
     requiring exact normalized surname + exact normalized `effective_given` + strict suffix &
     middle-initial non-conflict + strong non-generic corroboration (distinctive non-mega org with
     IDF proper-noun floor, shared CT `person_key` with matching cue, or exact non-mega-city
     `location` + distinctive position token).
   - **Pass 2 (`witness-all-dedupe@v1`, `tier_4_deduped_witness`):**
     High-precision intra-witness deduplication across remaining clean unlinked witnesses via
     exact normalized surname + compatible given name + strict suffix/middle non-conflict +
     corroboration (distinctive non-mega org, exact `location` + org/position cue, `work_city_states`
     + `>= 2` `career_years`, or corroborated `person_key`), refined by pure-Python Louvain/Leiden
     (`matcher.apply_anti_chaining_gate(..., enable_community_refinement=True)`) and component-level
     conflict enforcement so transitive chains never merge distinct people.
   - **Pass 3 (`tier_4_single_hearing_witness`):**
     Clean single-hearing congressional witness public mint, one canonical
     `('person', 'ct_witness_appearance')` profile per remaining verified human witness, pinned in
     `witness_public_mint_admissions.parquet` under `WITNESS_PUBLICATION_V3`
     (`owner-witness-publication@2026-12-08-v3`), with `valid_from` clamped to
     `min(valid_from, as_of)` using `skip_nulls=False`.

Nothing in this module performs network or filesystem I/O at import time.
"""

from __future__ import annotations

import argparse
import io
import json
import re
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import spicy_docs_persons as sdp
from refspec.spicyentities import KeyErrorDiagnostic

from spicyentities.acquisitions.ct_official_witnesses import (
    CT_RELEASE,
    extract_hearing_year,
    validate_witness_key,
)
from spicyentities.acquisitions.fec_candidates import (
    assert_no_emitted_pii,
    redact_pii_for_detail,
)
from spicyentities.acquisitions.manifest import (
    atomic_write_bytes,
    atomic_write_json,
    relative_posix,
    sha256_bytes,
    sha256_file,
    verify_receipt_digests,
)
from spicyentities.acquisitions.witness_bio_expansion import (
    FORBIDDEN_TARGET_ROLES,
    FORBIDDEN_TARGET_SYSTEMS,
    WBE_LINK_SCHEMA,
    _FEC_CAMPAIGN_REL_TYPES,
    _format_pair_order,
    _resolve_catalog_tables_dir,
    _temporal_and_generation_ok,
    assert_zero_bio_pii,
    strict_person_name_compatible,
)
from spicyentities.acquisitions.witness_public_mint import (
    BUNDLE_CLAIMS_SCHEMA,
    DEFAULT_FALLBACK_VALID_FROM,
    EXCLUDED_WITNESS_TYPES,
    GENERIC_ORGS,
    GENERIC_TOKEN_PAIRS,
    HELD_WITNESS_CANDIDATES_SCHEMA,
    INTERNAL_AUDIENCE,
    MAX_WITNESS_CAREER_SPAN_YEARS,
    MEGA_ORG_STRINGS,
    PINNED_CT_UPSTREAM_FILES,
    PRIMARY_ROLE_WITNESS,
    PUBLIC_AUDIENCE,
    SYSTEM_WITNESS,
    WITNESS_PUBLICATION_V3,
    WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA,
    WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA,
    WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA,
    WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA,
    CleanedWitnessName,
    _SHIFTED_BULLET_POS_RE,
    _SHIFTED_LEGAL_POS_RE,
    _build_claims_bulk_arrow,
    _clean_str,
    _distinctive_org_tokens,
    _distinctive_position_tokens,
    _empty_table,
    _given_canon_sdp,
    _parse_iso_timestamp,
    _receipt_bytes_match,
    _table_from_rows,
    clean_witness_name,
    supported_employers,
    extract_witness_state,
    load_challenge_negatives,
    normalize_witness_org,
    verify_ct_raw_pins,
)
from spicyentities.bundles import Pins
from spicyentities.guards import PERSON_PRIMARY_ROLES, system_pattern
from spicyentities.landing import _sha16
from spicyentities.landing_people import PeopleLanding, empty_people_landing, land_people_bulk
from spicyentities.matcher import (
    MatcherConfig,
    PersonMatchInput,
    ProjectedPersonRecord,
    ScoredCandidatePair,
    SpicyDocsPersonsNormalizer,
    apply_anti_chaining_gate,
    project_person_record,
)
from spicyentities.precision import PostEstimateAuditEntry, make_json_audit_validator
from spicyentities.witness_v2 import MAX_TEMPORAL_GAP_YEARS

# --- Bundle identity, methods, tiers, rulings, and pin constants ----------------------------------

BUNDLE_NAME = "WITNESS-ALL-PUBLIC-MINT"
TICKET_ID = "wave4-witness-all-public-mint"
ACTOR = "witness-all-public-mint@v1"
DEFAULT_CREATED_AT = datetime(2026, 12, 9, 5, 0, tzinfo=UTC)

METHOD_MINT = "witness-all-public-mint@v1"
METHOD_LINK_EXISTING = "witness-all-link-existing@v1"
METHOD_DEDUPE = "witness-all-dedupe@v1"
GRADE_E4 = "E4"

TIER_4_DEDUPED_WITNESS = "tier_4_deduped_witness"
TIER_4_SINGLE_HEARING_WITNESS = "tier_4_single_hearing_witness"

# Held ambiguous target from Wave 3 WITNESS-BIO-EXPANSION (MUST remain excluded!)
DEFAULT_HELD_WITNESS_KEYS: frozenset[str] = frozenset({"bd30b46eef994185"})

# Review-queue categories & rulings (wired into rulings.py)
CATEGORY_DIRTY_EXCLUDED = "witness-all-public-mint-dirty-excluded"
RULING_DIRTY_EXCLUDED = "witness-all-public-mint-dirty-excluded"
CATEGORY_COMMUNITY_CUT = "witness-all-public-mint-community-cut"
RULING_COMMUNITY_CUT = "witness-all-public-mint-community-cut"
CATEGORY_AMBIGUOUS_TARGET = "witness-all-public-mint-ambiguous-target"
RULING_AMBIGUOUS_TARGET = "witness-all-public-mint-ambiguous-target"

WAPM_RULING_SPECS: Mapping[str, tuple[str, str]] = {
    RULING_DIRTY_EXCLUDED: (
        "closed",
        "CT witness appearance carries a non-person, org-as-person, shifted-column, document-heading, "
        "placeholder, or embedded-PII name (Wave 4 witness-all-public-mint@v1): excluded without minting",
    ),
    RULING_COMMUNITY_CUT: (
        "held",
        "Intra-witness candidate merge cut by pure-Python Louvain/Leiden community, bridge, or conflict gate "
        "(Wave 4 witness-all-public-mint@v1): held split",
    ),
    RULING_AMBIGUOUS_TARGET: (
        "held",
        "Existing-person witness link matched multiple incompatible active publishable seed-v36 people "
        "(Wave 4 witness-all-public-mint@v1): held without merging distinct entities",
    ),
}

WAPM_CATEGORY_RULINGS: Mapping[str, str] = {
    CATEGORY_DIRTY_EXCLUDED: RULING_DIRTY_EXCLUDED,
    CATEGORY_COMMUNITY_CUT: RULING_COMMUNITY_CUT,
    CATEGORY_AMBIGUOUS_TARGET: RULING_AMBIGUOUS_TARGET,
}

# Pin keys in bundles.py / phase2.pin.json
WAPM_PIN_KEYS: Mapping[str, str] = {
    "receipts": "wit-all-mint-receipts",
    "existing_links": "wit-all-mint-existing-links",
    "mint_people": "wit-all-mint-people",
    "mint_memberships": "wit-all-mint-memberships",
    "dedupe_links": "wit-all-mint-dedupe-links",
    "mint_admissions": "wit-all-mint-admissions",
    "held_candidates": "wit-all-mint-held",
}

OUTPUT_FILENAMES: Mapping[str, str] = {
    "existing_links": "wapm_existing_links.parquet",
    "mint_people": "wapm_mint_people.parquet",
    "mint_memberships": "wapm_mint_memberships.parquet",
    "dedupe_links": "wapm_dedupe_links.parquet",
    "mint_admissions": "wapm_mint_admissions.parquet",
    "held_candidates": "wapm_held_candidates.parquet",
}

# Target role preference order for Pass 1 diagnostics / deterministic tie-free selection
TARGET_ROLE_PRIORITY: Mapping[str, int] = {
    "hearing_witness": 0,
    "executive_official": 1,
    "lobbyist": 2,
    "legislator": 3,
    "judge": 4,
    "non_article_iii_judge": 5,
    "federal_candidate": 6,
}

# Stratum constants (left_source_system <= right_source_system)
STRATUM_LINK_EXISTING_CT = f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_LINK_EXISTING}"
STRATUM_LINK_EXISTING_BIO = f"person:bioguide~{SYSTEM_WITNESS}@{METHOD_LINK_EXISTING}"
STRATUM_LINK_EXISTING_CL = f"person:courtlistener_person~{SYSTEM_WITNESS}@{METHOD_LINK_EXISTING}"
STRATUM_LINK_EXISTING_FEC = f"person:{SYSTEM_WITNESS}~fec_candidate@{METHOD_LINK_EXISTING}"
STRATUM_LINK_EXISTING_FJC = f"person:{SYSTEM_WITNESS}~fjc@{METHOD_LINK_EXISTING}"
STRATUM_LINK_EXISTING_LDA = f"person:{SYSTEM_WITNESS}~lda_lobbyist@{METHOD_LINK_EXISTING}"
STRATUM_LINK_EXISTING_NOM = f"person:{SYSTEM_WITNESS}~senate_nomination@{METHOD_LINK_EXISTING}"
STRATUM_DEDUPE_CT = f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_DEDUPE}"

WAPM_AUDIT_PIN_KEYS: Mapping[str, str] = {
    "link_existing_ct_audit": "wit-all-mint-link-existing-ct-audit",
    "link_existing_bio_audit": "wit-all-mint-link-existing-bio-audit",
    "link_existing_lda_audit": "wit-all-mint-link-existing-lda-audit",
    "link_existing_nom_audit": "wit-all-mint-link-existing-nom-audit",
    "dedupe_ct_audit": "wit-all-mint-dedupe-ct-audit",
    "single_hearing_spotcheck_audit": "wit-all-mint-single-hearing-audit",
}

AUDIT_FILENAMES: Mapping[str, str] = {
    "link_existing_ct_audit": "wapm_link_existing_ct_audit.json",
    "link_existing_bio_audit": "wapm_link_existing_bio_audit.json",
    "link_existing_lda_audit": "wapm_link_existing_lda_audit.json",
    "link_existing_nom_audit": "wapm_link_existing_nom_audit.json",
    "dedupe_ct_audit": "wapm_dedupe_ct_audit.json",
    "single_hearing_spotcheck_audit": "wapm_single_hearing_audit.json",
}

# Digest-pinned blind-audit metadata for all 5 active merge-bearing strata (0 errors, 0 PII).
AUDIT_PINNED_META: Mapping[str, Mapping[str, Any]] = {
    "link_existing_bio_audit": {
        "stratum": STRATUM_LINK_EXISTING_BIO,
        "evidence_pin": WAPM_AUDIT_PIN_KEYS["link_existing_bio_audit"],
        "N_h": 1,
        "n": 1,
        "successes": 1,
        "census": True,
        "expected_sha256": "91684348fd99ab5ad165b3b8727c5bc73d3250db498df0398a3c0f3ab81825d2",
    },
    "link_existing_lda_audit": {
        "stratum": STRATUM_LINK_EXISTING_LDA,
        "evidence_pin": WAPM_AUDIT_PIN_KEYS["link_existing_lda_audit"],
        "N_h": 1,
        "n": 1,
        "successes": 1,
        "census": True,
        "expected_sha256": "94da8176c648fc44445f8ecb8c31942850de80c117249cb9aefb0b4af176e4ae",
    },
    "link_existing_nom_audit": {
        "stratum": STRATUM_LINK_EXISTING_NOM,
        "evidence_pin": WAPM_AUDIT_PIN_KEYS["link_existing_nom_audit"],
        "N_h": 60,
        "n": 60,
        "successes": 60,
        "census": True,
        "expected_sha256": "16c56e21b8b0fbfc011685b540ac89bb33cdb46f6bfbefbdb0029fd0ed9664cf",
    },
    "link_existing_ct_audit": {
        "stratum": STRATUM_LINK_EXISTING_CT,
        "evidence_pin": WAPM_AUDIT_PIN_KEYS["link_existing_ct_audit"],
        "N_h": 715,
        "n": 100,
        "successes": 100,
        "census": False,
        "expected_sha256": "b9fbfbde1752dca93ca892cb989ecf80c2e59204b57172edc9fcf2f41ca16583",
    },
    "dedupe_ct_audit": {
        "stratum": STRATUM_DEDUPE_CT,
        "evidence_pin": WAPM_AUDIT_PIN_KEYS["dedupe_ct_audit"],
        "N_h": 597,
        "n": 100,
        "successes": 100,
        "census": False,
        "expected_sha256": "1301f2336dc3ef1e056faeacac58227eedcdc27a9d3ac211a41e8a0a6193cadf",
    },
}

# --- Strict Hygiene, Anti-Org, Anti-Shifted-Column & Anti-Generic Matching Patterns ---------------

MAX_PASS1_TEMPORAL_GAP_YEARS = 25
MAX_DISTINCTIVE_TOKEN_DOC_FREQ = 300
MIN_CANONICAL_LEN = 5
MAX_CANONICAL_LEN = 60

# Extra leading honorifics/titles stripped cleanly before calling `clean_witness_name()`
_EXTRA_LEADING_HONORIFIC_RE = re.compile(
    r"^(?:"
    r"The\s+Right\s+Hon(?:orable|\.)|"
    r"Rt\.?\s+Hon\.?|"
    r"The\s+Honor[ab]{1,2}le|"
    r"The\s+Very\s+Rev(?:'?d\.?|erend|\.)|"
    r"The\s+Right\s+Rev(?:erend|\.)|"
    r"Rt\.?\s+Rev(?:erend|\.)?|"
    r"Revd\.?|"
    r"His\s+Eminence|His\s+Grace|"
    r"Her\s+Excellency|"
    r"His\s+Excellency|"
    r"The\s+Venerable|"
    r"Monsignor|Msgr\.?|"
    r"Cardinal|Archbishop|"
    r"Elder|Brother|Sister|Deacon|"
    r"Detective(?:\s+Sergeant)?|Trooper|"
    r"Assistant\s+Commander|Deputy(?=\s+[A-Z][a-z]+\s+[A-Z])|"
    r"Congressman|Congresswoman|Senator|"
    r"Lord|Lady|Sir|Dame|"
    r"Midshipman(?:\s+(?:First|Second|Third)\s+Class)?"
    r")\s+",
    re.IGNORECASE,
)

_TRAILING_PAREN_PRE_RE = re.compile(r"\s*\([^)]*\)\s*$")

# Trailing comma-separated professional/academic credentials & parliamentary suffixes
# (strictly requires comma OR all-caps dotted form so surnames like Ma/Ba/Do/Wu are NEVER touched!)
_EXTRA_TRAILING_COMMA_CRED_RE = re.compile(
    r",\s*(?:"
    r"B\.?Sc\.?Pharm\.?|C\.?P\.?C\.?|A\.?H\.?F\.?I\.?|C\.?F\.?E\.?|L\.?S\.?W\.?|O\.?C\.?P\.?S\.?|"
    r"M\.?E\.?P\.?|C\.?B\.?C\.?P\.?|J\.?S\.?D\.?|S\.?J\.?D\.?|L\.?L\.?M\.?|E\.?D\.?P\.?|"
    r"M\.?M\.?M\.?|F\.?C\.?C\.?P\.?|C\.?E\.?c\.?D\.?|M\.?T\.?|R\.?A\.?|D\.?C\.?|M\.?P\.?|"
    r"F\.?B\.?A\.?|K\.?T\.?|F\.?I\.?D\.?S\.?A\.?|F\.?A\.?C\.?C\.?|M\.?H\.?A\.?|D\.?N\.?P\.?|"
    r"C\.?R\.?N\.?A\.?|A\.?P\.?R\.?N\.?|C\.?F\.?P\.?|C\.?I\.?S\.?S\.?P\.?|P\.?M\.?P\.?|"
    r"A\.?I\.?A\.?|F\.?A\.?I\.?A\.?|B\.?S\.?N\.?|R\.?D\.?|L\.?M\.?F\.?T\.?|L\.?P\.?C\.?|"
    r"C\.?P\.?A\.?|M\.?A\.?|M\.?S\.?|M\.?P\.?H\.?|P\.?E\.?|R\.?N\.?|N\.?P\.?|"
    r"Former\s+Member\s+of\s+Congress"
    r")\.?\s*$",
    re.IGNORECASE,
)

# Trailing stray honorifics/parliamentary letters at end of name (`James Patrick Gelfand Mr.`, `Shelby Oakley Ms`, `Margaret Beckett MP`)
_EXTRA_TRAILING_HON_RE = re.compile(
    r"(?:[\s,]+)(?:Mr\.?|Ms\.?|Mrs\.?|MP|Mp|KT|FBA)\s*$"
)

# Position looks like a shifted personal name starting with an honorific (`Hon. Constance Cohen`, `Hon. Alvin`)
_POS_HONORIFIC_PERSON_RE = re.compile(
    r"^(?:The\s+)?(?:Hon\.?|Honorable|His\s+Excellency|Her\s+Excellency|Reverend|Rev\.?|"
    r"Dr\.?|Mr\.?|Mrs\.?|Ms\.?|Sen\.?|Rep\.?|Gen\.?|Adm\.?|Col\.?|Major\s+General|Maj\.?\s*Gen\.?)\s+[A-Z]"
)
_POS_ENDOWED_CHAIR_RE = re.compile(
    r"(?i)\b(?:professor|chair|fellow|lecturer|scholar|dean|distinguished|endowed|chairperson|director\s+of)\b"
)

# Organization cell is ONLY a generational suffix or personal credential -> shifted column when name is an org!
_ORG_IS_PERSON_CRED_RE = re.compile(
    r"(?i)^\s*(?:jr\.?|sr\.?|ii|iii|iv|m\.?d\.?|ph\.?d\.?|ed\.?d\.?|j\.?d\.?|esq\.?)\s*$"
)
_POS_LOOKS_LIKE_PERSON_NAME_RE = re.compile(
    r"^(?:(?:Hon\.?|Rev\.?|Reverend|Dr\.?|Mr\.?|Mrs\.?|Ms\.?|Major\s+General|Gen\.?|Col\.?)\s+)?"
    r"[A-Z][a-zA-Z.'-]+(?:\s+[A-Z][a-zA-Z.'-]+){1,3}$"
)
_POS_PROTECTED_OR_PLACEHOLDER_RE = re.compile(
    r"(?i)^(?:identity\s+protected|anonymous|confidential|withheld|name\s+withheld|redacted)$"
)
# Organization cell is a calendar date (`March 9, 2007`) or GPO quote/citation -> newspaper/doc excerpt!
_ORG_IS_DATE_RE = re.compile(
    r"(?i)^\s*(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|"
    r"aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\s+\d{1,2},?\s+\d{4}\s*$"
)
_GPO_QUOTE_START_RE = re.compile(r"^\s*(?:''|``)")
_POS_REPRESENTED_BY_RE = re.compile(r"(?i)^\s*represented\s+by\b")
_ORG_STATE_STATEMENT_RE = re.compile(r"^[A-Z]{2},\s*(?:statement|letter|independent\s+journal)\b", re.IGNORECASE)
_ORG_STARTS_WITH_CRED_RE = re.compile(
    r"(?i)^\s*(?:ph\.?d|m\.?d|ed\.?d|j\.?d|esq|jr|sr|iii)\.?,\s*"
)
_ORG_ORAL_STATEMENT_RE = re.compile(r"(?i)\boral\s+statement\s+of\s*$")
_NAME_VON_PREFIX_RE = re.compile(r"^Von\s+[A-Z]")

# Ambiguous tokens excluded from first-name inversion checks (cities, titles, states, common org words)
_AMBIGUOUS_FIRST_NAME_WORDS: frozenset[str] = frozenset({
    "dean", "roman", "georgia", "hope", "brooks", "art", "wayne", "carol", "wilson", "virginia",
    "florence", "paris", "jordan", "austin", "dallas", "houston", "madison", "jackson", "lincoln",
    "washington", "hamilton", "garfield", "grant", "pierce", "taylor", "tyler", "monroe", "adams",
    "jefferson", "clinton", "franklin", "marshall", "warren", "gary", "brandon", "troy", "carson",
    "chester", "frederick", "lawrence", "floyd", "howard", "morgan", "stewart", "ross", "chase",
    "clay", "cole", "wade", "lane", "dale", "glen", "glenn", "heath", "reed", "foster", "parker",
    "hunter", "mason", "carter", "cooper", "porter", "miller", "baker", "fisher", "walker", "turner",
    "clark", "lewis", "davis", "harris", "smith", "jones", "brown", "green", "white", "black", "gray",
    "young", "king", "wright", "hill", "scott", "hall", "allen", "nelson", "mitchell", "roberts",
    "campbell", "evans", "edwards", "collins", "morris", "rogers", "cook", "bell", "murphy", "bailey",
    "rivera", "cox", "ward", "wood", "kelly", "price", "bennett", "barnes", "henderson", "coleman",
    "jenkins", "perry", "powell", "long", "patterson", "hughes", "flores", "butler", "simmons",
    "bryant", "alexander", "russell", "griffin", "diaz", "hayes", "myers", "ford", "graham", "sullivan",
    "wallace", "woods", "west", "owens", "reynolds", "ellis", "harrison", "gibson", "cruz", "ortiz",
    "gomez", "murray", "freeman", "wells", "webb", "simpson", "stevens", "tucker", "hicks", "crawford",
    "henry", "boyd", "morales", "kennedy", "burns", "gordon", "shaw", "holmes", "rice", "robertson",
    "hunt", "daniels", "palmer", "mills", "nichols", "knight", "ferguson", "rose", "stone", "hawkins",
    "dunn", "perkins", "hudson", "spencer", "gardner", "stephens", "payne", "berry", "matthews",
    "arnold", "wagner", "willis", "ray", "watkins", "olson", "carroll", "duncan", "snyder", "hart",
    "bradley", "andrews", "ruiz", "harper", "fox", "riley", "armstrong", "carpenter", "weaver",
    "greene", "elliott", "chavez", "sims", "peters", "kelley", "lawson", "homer", "oscar", "will",
    "harry", "leonard", "sandra", "norman", "stuart", "bill", "mark", "frank", "john", "paul",
    "george", "charles", "robert", "james", "william", "richard", "thomas", "david", "michael",
})
# Pure single-word / 1-2 token given name in `position` (`Alvin`, `Mary Clarke`, `Rafael A.`, `Judith A.`)
_POS_PURE_GIVEN_RE = re.compile(
    r"^[A-Z][a-z]{2,15}(?:\s+(?:[A-Z]\.?|[A-Z][a-z]{1,15}|II|III|IV))?$"
)
# Shifted `First [M.] <TitleWord> ...` in `position` (`Heather Head of ...`, `Sarah President Urban Institute`, `Mark A. Director ...`)
_POS_FIRST_PLUS_TITLE_RE = re.compile(
    r"^[A-Z][a-z]{2,15}(?:\s+[A-Z]\.?)?\s+"
    r"(?:Co-?Executive\s+Director|Executive\s+Director|Assistant\s+Secretary|Principal\s+Deputy|"
    r"Senior\s+(?:Attorney|Fellow|Director|Advisor|Policy)|"
    r"President|Director|Head\s+of|Principal|Chairman|Chairwoman|Chairperson|Chief|Dean|Founder)\b"
)
# Job/org words that prove `position` is a real job/org description, NOT a bare shifted person name
_POS_NON_PERSON_DESC_RE = re.compile(
    r"(?i)\b(?:professor|chair|fellow|lecturer|scholar|dean|president|director|chairman|secretary|"
    r"commissioner|chief|officer|manager|partner|founder|owner|counsel|attorney|lawyer|judge|justice|"
    r"sheriff|mayor|governor|senator|representative|doctor|physician|nurse|therapist|teacher|farmer|"
    r"school|college|university|center|institute|foundation|association|hospital|clinic|medical|"
    r"department|agency|bureau|office|committee|commission|board|council|company|corp|inc|llc|llp|"
    r"group|firm|bank|church|sons|neurology|county|city|state|beneficiary|applicant|stakeholder|"
    r"servicemember|spouse|caregiver|shareholder|claimant|reservist|songwriter|grocer|skater|champion|"
    r"paleontologist|operator|skipper|fencer|counselor|sub|subs|records|sports|adventures|therapeutics|"
    r"plastics|properties|excavating|renewables|communities|americas|technologies|economics|farm|paper|"
    r"productions|liberty|origin|lobbyists|sector|consumers|storage|services|solutions|systems)\b|&"
)

# Hard forbidden characters inside cleaned human canonical names
_FORBIDDEN_NAME_CHAR_RE = re.compile(r"[?!()\[\]{}*#$%+=_\\|~^`<>@/;:]")
_DOMAIN_SUFFIX_IN_NAME_RE = re.compile(r"(?i)\.(?:com|org|net|gov|edu|mil|io|co|us|tv|info|biz)\b")
_POSSESSIVE_IN_NAME_RE = re.compile(r"[A-Za-z]{2,}(?:['\u2019]s|s['\u2019])\b")
_HYPHEN_ACRONYM_RE = re.compile(r"\b[A-Z]{2,}-[A-Z]{2,}\b")

# Leading status / placeholder / shifted-credential / document tokens that NEVER start a clean human name
_FORBIDDEN_LEADING_TOKEN_RE = re.compile(
    r"(?i)^(?:"
    r"the|retired|former|acting|interim|invited|pending|welcome|panel|witness|witnesses|"
    r"staff|member|members|representative|representatives|submitted|parent|parents|"
    r"unknown|various|anonymous|confidential|redacted|withheld|unidentified|vacant|empty|tba|tbd|"
    r"esq\.?|mph|md|crms|jr\.?|sr\.?|mr\.?|mrs\.?|ms\.?|dr\.?|doctors|letter|"
    r"ph\.?d\.?|ed\.?d\.?|m\.?d\.?|j\.?d\.?|ch\.?e\.?|d\.?d\.?s\.?|c\.?p\.?s\.?sc\.?|d\.?v\.?m\.?|r\.?n\.?|c\.?p\.?a\.?|"
    r"u\.?s\.?(?:[\s.-]|$)|"
    r"list|measures|settlement|agreement|discussion|clarification|substitution|principles|"
    r"financial|decontamination|newspaper|students|use|decade|alphabetical|identity|"
    r"examining|rebuilding|safeguarding|ending|protecting|improving|modernizing|strengthening|"
    r"addressing|assessing|ensuring|promoting|advancing|combating|enforcement|executive|"
    r"export-import|nuclear|rural|high-tech|local|neighborhood|biomass|grain|marriage|"
    r"republic|government|commonwealth|kingdom|state|county|city|town|village|borough|"
    r"federal|national|international|american|united|municipal|metropolitan|"
    r"department|office|bureau|agency|commission|committee|council|board|authority|center|institute|"
    r"foundation|association|coalition|alliance|federation|society|network|partnership|consortium|"
    r"independent|internal|congressional|military|fraternal|grand|specialty|taxpayers|"
    r"defenders|constituency|resources|lutheran|catholic|mental|business|human|world|voice|"
    r"call|grace|zero|give|soldier|keys|people|new\s+york|el\s+paso|hennepin|palm\s+beach|"
    r"saint\s+paul|san\s+rafael|maryland|texas|california|florida|minnesota|colorado|arlington|"
    r"ellsworth|aetna|freddie|fannie|warner|watson|group|sierra\s+club|third\s+millennium|"
    r"legal\s+momentum|nature\s+conservancy|disabled\s+sports|advertising\s+council|"
    r"trilogy\s+integrated|enoff\s+associates|job\s+opportunities|pension\s+benefit|genworth|"
    r"cascade\s+engineering|delta\s+associates|rivermine|meijer|bradford\s+research|mel-delin|"
    r"seattle\s+times|oxford\s+health|market\s+basket|western\s+united|family\s+farms|luntz\s+research|"
    r"heinz\s+family|denim\s+north|yazaki\s+north|coats\s+north|federally\s+employed|fox\s+ridge|"
    r"bohemia\s+manor|south\s+river|outpatient\s+ophthalmic|ranchers-cattleman|parkway\s+christian|"
    r"veterans\s+entrepreneurship"
    r")\b"
)

# US state/country 2-letter ALL-CAPS abbreviations that are NEVER valid human first names
_TWO_LETTER_GEO_ABBREVS: frozenset[str] = frozenset({
    "US", "UK", "UN", "EU", "DC",
    "AK", "AL", "AR", "AZ", "CA", "CO", "CT", "DE", "FL", "GA",
    "HI", "IA", "ID", "IL", "IN", "KS", "KY", "LA", "MA", "MD",
    "ME", "MI", "MN", "MO", "MS", "MT", "NC", "ND", "NE", "NH",
    "NJ", "NM", "NV", "NY", "OH", "OK", "OR", "PA", "PR", "RI",
    "SC", "SD", "TN", "TX", "UT", "VA", "VI", "VT", "WA", "WI",
    "WV", "WY", "GU",
})

# Prepositions/conjunctions inside a cleaned name (never occur in standalone personal names,
# while allowing legitimate nobiliary/surname particles `de`, `del`, `della`, `da`, `di`, `do`,
# `dos`, `das`, `du`, `la`, `le`, `el`, `al`, `van`, `von`, `der`, `den`, `y`, `e`, `af`, `av`, `zu`, `st.`).
_INTERNAL_ENGLISH_PREP_RE = re.compile(
    r"(?i)\s+(?:of|for|to|in|on|by|with|from|between|against|after|under|over|about|"
    r"regarding|concerning|serving|facing|coordinating|modernizing|and|or|the|an|a)\s+"
)


def has_internal_phrase(name: str) -> bool:
    """Allow an uppercase middle A only between two name tokens."""
    if re.fullmatch(r"[A-Z][a-zA-Z'’\-]+ A [A-Z][a-zA-Z'’\-]+", name):
        return False
    return bool(_INTERNAL_ENGLISH_PREP_RE.search(name))


# Spliced/inverted honorific, title, credential, or org marker inside or trailing a cleaned name
_SPLICED_OR_TRAILING_ROLE_RE = re.compile(
    r"(?i)(?:"
    r"\s+(?:mr\.?|mrs\.?|ms\.?|dr\.?|hon\.?|rev\.?|reverend|esq\.?|retired|cfe|ceo|cfo|coo|cto|cio|svp|evp|vp|"
    r"co-?head|co-?chair|secretary-treasurer|"
    r"senator|congressman|congresswoman|representative|mayor|governor|sheriff|commissioner|"
    r"administrator|director|president|vice-president|chairman|chairwoman|chairperson|"
    r"secretary|treasurer|comptroller|superintendent|chancellor|provost|"
    r"senior|deputy|assistant|associate|acting|former|interim|adjunct|executive|managing|"
    r"consultant|analyst|advisor|adviser|scholar|lecturer|professor|attorney|counsel|"
    r"manager|officer|leader|specialist|coordinator|partner|founder|fellow|member|panel)\s+[A-Z]"
    r"|(?:[\s.])+(?:secretary|president|commissioner|chairman|chairwoman|chairperson|senator|"
    r"congressman|congresswoman|senior\s+manager|policy\s+advisor|policy\s+analyst|"
    r"legislative\s+representative|guest\s+scholar|adjunct\s+lecturer|vice\s+president|"
    r"acting\s+associate\s+commissioner|former\s+member|cpa\s+firm|law\s+firm|"
    r"health\s+care\s+system|healthcare|health\s+cooperative|child\s+support\s+division|"
    r"workforce\s+development\s+board|new\s+testament\s+church|reserve\s+system|"
    r"revenue\s+service|revenue\s+serivce|budget\s+office|rights\s+watch|air\s+force\s+base|"
    r"national\s+guard|national\s+cemetery|proxy\s+statement\s+excerpt|world\s+bank|"
    r"purple\s+heart|independent\s+living|against\s+fraud|of\s+police|of\s+wildlife|"
    r"united\s+steel|newspaper\s+\w+)\s*$"
    r")"
)

# Multi-word organizational/institutional/document phrases anywhere in cleaned name
_STRONG_ORG_PHRASE_RE = re.compile(
    r"(?i)\b(?:"
    r"federal\s+reserve|internal\s+revenue|congressional\s+budget|world\s+bank|freddie\s+mac|fannie\s+mae|"
    r"warner\s+bros|business\s+roundtable|human\s+rights|defenders\s+of|amnesty\s+international|"
    r"catholic\s+charities|mental\s+health|independent\s+sector|independent\s+budget|"
    r"fraternal\s+order|military\s+order|national\s+guard|air\s+force\s+base|national\s+cemetery|"
    r"health\s+care\s+system|health\s+cooperative|u\.?s\.?\s+healthcare|child\s+support|"
    r"workforce\s+development|new\s+testament|cpa\s+firm|law\s+firm|law\s+office|law\s+group|"
    r"geological\s+survey|service\s+employees|united\s+steel|united\s+auto|united\s+mine|"
    r"texas\s+observer|marcellus\s+shale|proxy\s+statement|control\s+measure|nonbank\s+designations|"
    r"financial\s+security|financial\s+stability|mission\s+costs|turnaround\s+time|older\s+americans|"
    r"serving\s+consumers|prisoner\s+of\s+conscience|high-ranking\s+government|government\s+official|"
    r"watson\s+wyatt|palm\s+beach\s+county|hennepin\s+county|el\s+paso\s+county|"
    r"new\s+york\s+senate|saint\s+paul\s+minnesota|maryland\s+baltimore|secret\s+service|"
    r"executive\s+order|task\s+force|legal\s+fund|high\s+school|north\s+america|business\s+forum|"
    r"health\s+plans|family\s+practice|food\s+stores|integrated\s+resources|advertising\s+council|"
    r"disabled\s+sports|pension\s+benefit|marriage\s+savers|sierra\s+club|times-picayune|"
    r"reauthorization|legislation|enforcement|priorities|homelessness|applications|details|secrecy|"
    r"philanthropies|software|conservancy|consultants|investments|engineering|associates|companies|"
    r"dairymen|survivors|cardiology|symposium|fellowship|surgery\s+society|outbound|"
    r"inc\.?|llc|llp|corp\.?|corporation|company|holdings|enterprises|industries|"
    r"association|coalition|foundation|institute|federation|consortium|cooperative|"
    r"committee|commission|department|agency|bureau|authority|administration|university|college|hospital|"
    r"ministry|ministries|charities|worldwide|roundtable|observer|amendments|excerpt|newspaper|"
    r"serivce|system|division|district|county|senate|republic|government|municipality|township|borough|"
    r"cemetery|airlines|railroad|motors|pharmaceuticals|laboratories|broadcasting|communications|solutions|technologies"
    r")\b"
)

# Pure US state names & DC (never a person name alone!)
_US_STATE_NAMES: frozenset[str] = frozenset({
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado", "connecticut",
    "delaware", "florida", "georgia", "hawaii", "idaho", "illinois", "indiana", "iowa",
    "kansas", "kentucky", "louisiana", "maine", "maryland", "massachusetts", "michigan",
    "minnesota", "mississippi", "missouri", "montana", "nebraska", "nevada", "new hampshire",
    "new jersey", "new mexico", "new york", "north carolina", "north dakota", "ohio",
    "oklahoma", "oregon", "pennsylvania", "rhode island", "south carolina", "south dakota",
    "tennessee", "texas", "utah", "vermont", "virginia", "washington", "west virginia",
    "wisconsin", "wyoming", "district of columbia", "puerto rico", "guam", "virgin islands",
    "united states", "united kingdom",
})

# Allowed lowercase surname / nobiliary particles
_ALLOWED_LOWER_PARTICLES: frozenset[str] = frozenset({
    "de", "del", "della", "da", "di", "do", "dos", "das", "du", "la", "le", "las", "los",
    "van", "von", "der", "den", "ter", "ten", "al", "el", "bin", "ibn", "ben", "y", "e",
    "af", "av", "zu", "zum", "zur", "st", "st.", "d", "o", "mac", "mc",
})

# Suffix tokens allowed after a comma or at the end of a 5-token human name
_GEN_SUFFIX_RE = re.compile(r"^(?:Jr\.?|Sr\.?|II|III|IV|V)$", re.IGNORECASE)

# Geographic & generic org tokens excluded from `org_tokens_ge2` matching (NEVER allow city/state-only org overlaps!)
_GEO_AND_GENERIC_ORG_TOKENS: frozenset[str] = frozenset({
    # All US states & DC & Puerto Rico
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado", "connecticut",
    "delaware", "florida", "georgia", "hawaii", "idaho", "illinois", "indiana", "iowa",
    "kansas", "kentucky", "louisiana", "maine", "maryland", "massachusetts", "michigan",
    "minnesota", "mississippi", "missouri", "montana", "nebraska", "nevada", "hampshire",
    "jersey", "mexico", "york", "carolina", "dakota", "ohio", "oklahoma", "oregon",
    "pennsylvania", "rhode", "island", "tennessee", "texas", "utah", "vermont", "virginia",
    "washington", "wisconsin", "wyoming", "columbia", "district", "puerto", "rico",
    # Major US cities & directional/geographic terms
    "new", "los", "angeles", "san", "francisco", "diego", "jose", "antonio", "chicago",
    "houston", "phoenix", "philadelphia", "dallas", "austin", "jacksonville", "fort", "worth",
    "columbus", "charlotte", "indianapolis", "seattle", "denver", "boston", "nashville",
    "detroit", "portland", "memphis", "oklahoma", "las", "vegas", "louisville", "baltimore",
    "milwaukee", "albuquerque", "tucson", "fresno", "sacramento", "mesa", "kansas", "atlanta",
    "omaha", "raleigh", "miami", "oakland", "minneapolis", "tulsa", "cleveland", "wichita",
    "arlington", "orleans", "tampa", "honolulu", "anaheim", "aurora", "santa", "ana",
    "st", "saint", "louis", "pittsburgh", "cincinnati", "anchorage", "henderson", "greensboro",
    "plano", "newark", "lincoln", "orlando", "irvine", "toledo", "durham", "chula", "vista",
    "jersey", "chandler", "laredo", "madison", "lubbock", "scottsdale", "reno", "buffalo",
    "gilbert", "glendale", "winston", "salem", "chesapeake", "norfolk", "fremont", "garland",
    "irving", "hialeah", "richmond", "boise", "spokane", "baton", "rouge", "tacoma",
    "alexandria", "bethesda", "rockville", "fairfax", "cambridge", "berkeley", "pasadena",
    "north", "south", "east", "west", "northern", "southern", "eastern", "western",
    "central", "midwest", "midwestern", "pacific", "atlantic", "mountain", "valley",
    "metro", "metropolitan", "greater", "upper", "lower", "rural", "urban", "coastal",
    # Ultra-generic org/industry words
    "america", "americas", "usa", "world", "global", "international", "economic", "development",
    "strategic", "studies", "research", "policy", "health", "care", "healthcare", "medical",
    "legal", "community", "affordable", "housing", "financial", "energy", "environmental",
    "security", "defense", "education", "higher", "science", "technology", "technologies",
    "management", "consulting", "advisory", "partners", "associates", "capital", "ventures",
    "holdings", "enterprises", "industries", "solutions", "resources", "business", "small",
    "human", "social", "civil", "rights", "justice", "labor", "workers", "trade", "commerce",
    "agriculture", "agricultural", "water", "natural", "climate", "clean", "transportation",
    "infrastructure", "banking", "insurance", "credit", "hospital", "school", "college",
    "university", "law", "children", "family", "families", "women", "veterans", "seniors",
    "citizens", "consumers", "taxpayers", "voters", "action", "project", "initiative",
    "coalition", "alliance", "federation", "union", "league", "network", "forum", "trust",
    "fund", "bank", "company", "corporation", "corp", "group", "firm", "practice", "private",
    "general", "special", "first", "united", "independent", "mutual", "standard", "chamber",
    "president", "chairman", "chair", "director", "chief", "executive", "officer", "member",
    "senior", "fellow", "professor", "attorney", "counsel", "representative", "prepared",
    "statement", "testimony", "behalf", "representing",
})

# Large national / 50K+ employer orgs: exact org match requires extra corroboration
# (rare surname <= 8 OR shared middle initial/name OR shared state OR shared distinctive position token).
LARGE_NATIONAL_ORGS: frozenset[str] = frozenset({
    "bank of america", "jpmorgan chase", "jp morgan chase", "wells fargo", "citigroup", "citibank",
    "goldman sachs", "morgan stanley", "walmart", "wal mart", "amazon", "google", "alphabet",
    "microsoft", "apple", "meta", "facebook", "at and t", "att", "verizon", "comcast", "boeing",
    "lockheed martin", "raytheon", "rtx", "northrop grumman", "general dynamics", "general electric",
    "general motors", "ford motor", "exxon mobil", "exxonmobil", "chevron", "deloitte",
    "pricewaterhousecoopers", "pwc", "ernst and young", "ey", "kpmg", "mckinsey", "accenture",
    "ibm", "oracle", "cisco", "intel", "pfizer", "johnson and johnson", "unitedhealth", "cvs health",
    "fedex", "ups", "united parcel service", "united airlines", "american airlines", "delta air lines",
    "southwest airlines", "united states postal service", "usps", "internal revenue service", "irs",
    "federal bureau of investigation", "fbi", "central intelligence agency", "cia",
    "environmental protection agency", "epa", "social security administration", "ssa",
    "federal aviation administration", "faa", "food and drug administration", "fda",
    "centers for disease control and prevention", "cdc", "national institutes of health", "nih",
    "nasa", "national aeronautics and space administration", "government accountability office", "gao",
    "general accounting office", "congressional research service", "crs", "congressional budget office", "cbo",
    "harvard university", "stanford university", "yale university", "columbia university",
    "georgetown university", "george washington university", "university of california",
    "university of texas", "university of michigan", "university of florida", "new york university",
    "american university", "johns hopkins university", "massachusetts institute of technology", "mit",
    "brookings institution", "heritage foundation", "american enterprise institute", "cato institute",
    "rand corporation", "aarp", "afl cio", "united states chamber of commerce", "chamber of commerce",
    "american bar association", "american medical association", "national association of manufacturers",
    "national association of realtors", "national federation of independent business",
    "american farm bureau federation", "sierra club", "aclu", "american civil liberties union",
    "naacp", "american red cross", "veterans of foreign wars", "american legion",
    "disabled american veterans", "fraternal order of police", "united states border patrol",
    "border patrol", "customs and border protection", "federal reserve",
})

# Generic position tokens that MUST NOT corroborate a `loc_plus_pos` match on their own
_GENERIC_LOC_POS_TOKENS: frozenset[str] = frozenset({
    "partner", "founder", "cofounder", "owner", "president", "director", "chair", "chairman",
    "chairwoman", "chairperson", "chief", "executive", "officer", "manager", "principal",
    "counsel", "attorney", "lawyer", "professor", "lecturer", "fellow", "scholar", "researcher",
    "scientist", "engineer", "analyst", "advisor", "adviser", "consultant", "economist",
    "member", "board", "trustee", "coordinator", "specialist", "representative", "agent",
    "doctor", "physician", "nurse", "teacher", "student", "parent", "citizen", "advocate",
    "author", "writer", "editor", "journalist", "reporter", "pastor", "minister", "rabbi",
    "bishop", "priest", "reverend", "farmer", "rancher", "producer", "grower", "developer",
    "contractor", "builder", "broker", "banker", "investor", "certified", "licensed",
    "registered", "retired", "former", "acting", "interim", "senior", "deputy", "assistant",
    "associate", "managing", "general", "special", "national", "regional", "state", "local",
    "public", "private", "corporate", "federal", "government", "governmental", "policy",
    "affairs", "relations", "operations", "development", "research", "strategy", "strategic",
    "clinical", "medical", "legal", "financial", "economic", "technical", "program", "project",
    "practice", "group", "team", "unit", "office", "center", "institute", "committee", "council",
    "employment", "labor", "health", "healthcare", "education", "energy", "environment",
    "security", "defense", "housing", "finance", "business", "industry", "trade", "commerce",
    "communications", "technology", "information", "services", "management", "consulting",
    "washington", "district", "columbia", "york", "america", "american", "united", "states",
})

# Mega-cities where `city, st` is too broad for weak location-only corroboration
_MEGA_CITY_STATES: frozenset[str] = frozenset({
    "washington, dc", "new york, ny", "los angeles, ca", "chicago, il",
    "houston, tx", "boston, ma", "san francisco, ca", "atlanta, ga",
    "philadelphia, pa", "dallas, tx", "seattle, wa",
})

# Strict `city, st` parser (`City Name, ST` with >= 3 alpha letters in city and valid 2-letter US state)
_CITY_STATE_NORM_RE = re.compile(r"^([a-z][a-z .'-]{2,35}),\s*([a-z]{2})\b")
_FULL_STATE_TO_2 = {
    "alabama": "al", "alaska": "ak", "arizona": "az", "arkansas": "ar", "california": "ca",
    "colorado": "co", "connecticut": "ct", "delaware": "de", "florida": "fl", "georgia": "ga",
    "hawaii": "hi", "idaho": "id", "illinois": "il", "indiana": "in", "iowa": "ia",
    "kansas": "ks", "kentucky": "ky", "louisiana": "la", "maine": "me", "maryland": "md",
    "massachusetts": "ma", "michigan": "mi", "minnesota": "mn", "mississippi": "ms", "missouri": "mo",
    "montana": "mt", "nebraska": "ne", "nevada": "nv", "new hampshire": "nh", "new jersey": "nj",
    "new mexico": "nm", "new york": "ny", "north carolina": "nc", "north dakota": "nd", "ohio": "oh",
    "oklahoma": "ok", "oregon": "or", "pennsylvania": "pa", "rhode island": "ri", "south carolina": "sc",
    "south dakota": "sd", "tennessee": "tn", "texas": "tx", "utah": "ut", "vermont": "vt",
    "virginia": "va", "washington": "wa", "west virginia": "wv", "wisconsin": "wi", "wyoming": "wy",
    "district of columbia": "dc", "d.c.": "dc", "d.c": "dc", "dc": "dc",
}
_VALID_STATE_2: frozenset[str] = frozenset(_FULL_STATE_TO_2.values())


# --- Data structures ------------------------------------------------------------------------------


@dataclass(slots=True)
class CleanWitnessRecord:
    """Strict hygiene-checked active CT witness appearance ready for Passes 1, 2, and 3."""

    witness_key: str
    person_key: str
    raw_name: str
    cleaned: CleanedWitnessName
    last_compact: str
    given_canon: str
    organization: str | None
    position: str | None
    on_behalf_of: str | None
    location: str | None
    norm_city_state: str
    witness_type: str | None
    ct_org_name: str | None
    ct_org_kind: str | None
    orgs: frozenset[str]
    org_tokens: frozenset[str]
    pos_tokens: frozenset[str]
    distinctive_pos_tokens: frozenset[str]
    state: str | None
    hearing_key: str
    hearing_year: int | None
    valid_from: date
    work_city_states: frozenset[str]
    career_years: frozenset[int]
    locator: str


@dataclass(slots=True)
class ExistingSeedTarget:
    """Active publishable `seed-v36` person eligible for Pass 1 link-only attachments."""

    person_id: str
    canonical_name: str
    cleaned: CleanedWitnessName
    primary_role: str
    primary_anchor: tuple[str, str]
    witness_keys: list[str] = field(default_factory=list)
    person_keys: set[str] = field(default_factory=set)
    years: set[int] = field(default_factory=set)
    orgs: set[str] = field(default_factory=set)
    org_tokens: set[str] = field(default_factory=set)
    pos_tokens: set[str] = field(default_factory=set)
    distinctive_pos_tokens: set[str] = field(default_factory=set)
    city_states: set[str] = field(default_factory=set)
    states: set[str] = field(default_factory=set)


@dataclass(frozen=True, slots=True)
class WitnessAllPublicMintBundle:
    """Verified, digest-checked `WITNESS-ALL-PUBLIC-MINT` acquisition bundle."""

    existing_links: pa.Table
    mint_people: pa.Table
    mint_memberships: pa.Table
    dedupe_links: pa.Table
    mint_admissions: pa.Table
    held_candidates: pa.Table
    receipts: dict[str, Any]
    source_sha_by_table: dict[str, str]
    source_name_by_table: dict[str, str]
    sources: frozenset[str]


@dataclass(slots=True)
class WitnessAllPublicMintLanding:
    """Landed Pass 1 link-only attachments + Pass 2/3 BulkRows people/admissions/dedupe."""

    link_identifiers: list[dict[str, Any]] = field(default_factory=list)
    link_judgements: list[dict[str, Any]] = field(default_factory=list)
    link_claims: pa.Table = field(default_factory=lambda: _empty_table(BUNDLE_CLAIMS_SCHEMA))
    people_landing: PeopleLanding = field(default_factory=empty_people_landing)
    admissions: pa.Table = field(default_factory=lambda: _empty_table(WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA))
    mint_claims_bulk: pa.Table = field(default_factory=lambda: _empty_table(BUNDLE_CLAIMS_SCHEMA))
    mint_judgements: list[dict[str, Any]] = field(default_factory=list)
    held_queue: list[dict[str, Any]] = field(default_factory=list)
    held_decided: dict[str, str] = field(default_factory=dict)
    sources: frozenset[str] = field(default_factory=frozenset)
    stats: Counter[str] = field(default_factory=Counter)


# --- Strict Hygiene & Feature Helpers -------------------------------------------------------------


def normalize_city_state(raw_loc: str | None) -> str:
    """Normalize a `City, State` location strictly to `city, st`; returns `''` if incomplete."""
    txt = _clean_str(raw_loc)
    if not txt or "," not in txt:
        return ""
    parts = [p.strip() for p in txt.split(",") if p.strip()]
    if len(parts) < 2:
        return ""
    city = re.sub(r"[^a-z\s.'-]", "", parts[0].lower()).strip()
    city = re.sub(r"\s+", " ", city)
    if len(re.sub(r"[^a-z]", "", city)) < 3:
        return ""
    st_raw = re.sub(r"[^a-z.\s]", "", parts[1].lower()).strip()
    st_2 = _FULL_STATE_TO_2.get(st_raw)
    if st_2 is None:
        tok0 = st_raw.split()[0].rstrip(".") if st_raw.split() else ""
        if tok0 in _VALID_STATE_2:
            st_2 = tok0
        else:
            st_2 = _FULL_STATE_TO_2.get(tok0)
    if not st_2 or st_2 not in _VALID_STATE_2:
        return ""
    return f"{city}, {st_2}"


def _non_geo_distinctive_org_tokens(norm_org: str) -> frozenset[str]:
    """Return distinctive org tokens excluding ALL US states, major cities, and ultra-generic words."""
    base = _distinctive_org_tokens(norm_org)
    if not base:
        return frozenset()
    return frozenset(t for t in base if t not in _GEO_AND_GENERIC_ORG_TOKENS and len(t) >= 3)


def _distinctive_non_generic_pos_tokens(position: str | None) -> frozenset[str]:
    """Return distinctive non-generic position tokens (excludes bare Partner/Director/President/Counsel)."""
    if not position:
        return frozenset()
    base = _distinctive_position_tokens(position, None)
    return frozenset(t for t in base if t not in _GENERIC_LOC_POS_TOKENS and len(t) >= 5)


def is_shifted_column_row(
    raw_name: str | None,
    position: str | None,
    organization: str | None,
    *,
    common_first_names: frozenset[str] = frozenset(),
    first_name_freq: Mapping[str, int] | None = None,
) -> str | None:
    """Detect CT shifted-column / inverted org-as-name / surname-only rows before name cleaning."""
    name_txt = _clean_str(raw_name)
    pos_txt = _clean_str(position)
    org_txt = _clean_str(organization)

    if (_POS_PROTECTED_OR_PLACEHOLDER_RE.fullmatch(name_txt)
            or _POS_PROTECTED_OR_PLACEHOLDER_RE.fullmatch(org_txt)
            or re.search(r"(?i)\b(?:anonymous|withheld|redacted|unidentified|identity protected)\b", name_txt)):
        return "protected_or_anonymous_witness"
    if pos_txt:
        if _SHIFTED_LEGAL_POS_RE.search(pos_txt) or _SHIFTED_BULLET_POS_RE.search(pos_txt):
            return "shifted_column_org_or_bullet_splice"
        if _POS_PROTECTED_OR_PLACEHOLDER_RE.match(pos_txt):
            return "protected_or_anonymous_witness"
        if _GPO_QUOTE_START_RE.match(pos_txt):
            return "gpo_quote_title_in_position"
        if _POS_REPRESENTED_BY_RE.match(pos_txt):
            return "org_represented_by_in_position"
        # Position starts with an honorific + capitalized person name that does NOT share a token with `name`
        if _POS_HONORIFIC_PERSON_RE.match(pos_txt) and not _POS_ENDOWED_CHAIR_RE.search(pos_txt):
            name_alpha_toks = {
                t.lower()
                for t in re.findall(r"[A-Za-z]{3,}", name_txt)
                if t.lower() not in {"the", "hon", "honorable", "rev", "reverend", "mrs", "esq"}
            }
            pos_alpha_toks = {t.lower() for t in re.findall(r"[A-Za-z]{3,}", pos_txt)}
            if not (name_alpha_toks & pos_alpha_toks):
                return "shifted_column_person_in_position"

    if org_txt:
        if _ORG_IS_DATE_RE.match(org_txt):
            return "newspaper_date_in_organization"
        if _GPO_QUOTE_START_RE.match(org_txt):
            return "gpo_quote_title_in_organization"
        if _ORG_STATE_STATEMENT_RE.match(org_txt):
            return "shifted_state_statement_in_organization"
        if _ORG_IS_PERSON_CRED_RE.match(org_txt) and pos_txt and _POS_LOOKS_LIKE_PERSON_NAME_RE.match(pos_txt):
            name_low = name_txt.lower()
            if org_txt.strip().upper() != "MD" or any(
                w in name_low for w in ("health", "group", "system", "clinic", "hospital", "center", "assoc", "corp", "church", "board", "division")
            ):
                return "shifted_column_cred_in_org_person_in_pos"
        # Credential-prefixed org (`Ph.D., ...`, `M.D., ...`, `Esq., ...`) or `Oral statement of` with pure given-name in `pos`
        if (
            (_ORG_STARTS_WITH_CRED_RE.match(org_txt) or _ORG_ORAL_STATEMENT_RE.search(org_txt))
            and pos_txt
            and _POS_PURE_GIVEN_RE.match(pos_txt)
            and not _POS_NON_PERSON_DESC_RE.search(pos_txt)
            and not _POS_ENDOWED_CHAIR_RE.search(org_txt)
        ):
            return "shifted_surname_only_cred_org_given_pos"

    if _NAME_VON_PREFIX_RE.match(name_txt) and pos_txt and _POS_PURE_GIVEN_RE.match(pos_txt) and not _POS_NON_PERSON_DESC_RE.search(pos_txt):
        return "shifted_surname_only_von_given_pos"

    # First-name frequency inversion detector: catches CT double-surname splits (`Windy Boy | pos='Alvin'`,
    # `Rosen Wartell | pos='Sarah President Urban Institute'`) and zero-keyword org-as-name rows
    # (`Third Millennium | pos='Richard Thau'`, `Nature Conservancy | pos='Steven J. McCormick'`)!
    if pos_txt and common_first_names:
        name_toks = name_txt.split()
        pos_toks = pos_txt.split()
        if name_toks and pos_toks:
            n0_low = name_toks[0].lower().rstrip(".,")
            n_last_low = name_toks[-1].lower().rstrip(".,")
            p0_low = pos_toks[0].lower().rstrip(".,")
            n0_freq = first_name_freq.get(n0_low, 0) if first_name_freq is not None else 0
            shares_surname = bool(n_last_low and len(n_last_low) >= 3 and n_last_low in pos_txt.lower())
            if (
                n0_freq < 5
                and p0_low in common_first_names
                and p0_low not in _AMBIGUOUS_FIRST_NAME_WORDS
                and not shares_surname
                and not _POS_ENDOWED_CHAIR_RE.search(pos_txt)
            ):
                # Shape A: `pos` is purely a 1-2 word given/middle name (`Alvin`, `Mary Clarke`, `Rafael A.`)
                # and `org` is not a bare US state (to avoid flagging US cities like `Gary, IN`)
                if _POS_PURE_GIVEN_RE.match(pos_txt) and not _POS_NON_PERSON_DESC_RE.search(pos_txt):
                    if not (org_txt and org_txt.strip().lower() in _US_STATE_NAMES):
                        return "shifted_surname_only_given_in_position"
                # Shape B: `pos` starts with `<CommonFirstName> [M.] <TitleWord>` (`Sarah President Urban Institute`)
                if _POS_FIRST_PLUS_TITLE_RE.match(pos_txt):
                    return "shifted_surname_only_first_title_in_position"
                # Shape C: `org` is None and `pos` is a 2-3 word human `First [M.] Last` name with no job/org words
                if not org_txt and _POS_LOOKS_LIKE_PERSON_NAME_RE.match(pos_txt) and not _POS_NON_PERSON_DESC_RE.search(pos_txt):
                    return "shifted_org_name_person_in_position"

    return None


def clean_witness_name_strict(
    raw_name: str | None,
    *,
    position: str | None = None,
    organization: str | None = None,
    ct_org_names_lower: frozenset[str] = frozenset(),
    common_first_names: frozenset[str] = frozenset(),
    first_name_freq: Mapping[str, int] | None = None,
) -> CleanedWitnessName:
    """Strict Wave 4 human-name cleaner & anti-org/anti-garbage gate.

    Layered on top of ``witness_public_mint.clean_witness_name()`` so every admitted witness
    is a verified genuine human name with length in ``[5, 60]``, zero PII, zero org-as-person
    leaks, zero shifted-column rows, zero placeholders, and zero initial-only names.
    """
    raw = _clean_str(raw_name)
    if not raw:
        return CleanedWitnessName(raw_name="", display_name=None, normalized=None, quarantine_reason="blank_name")

    if _DOMAIN_SUFFIX_IN_NAME_RE.search(raw):
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="domain_url_in_name")

    shifted_reason = is_shifted_column_row(
        raw,
        position,
        organization,
        common_first_names=common_first_names,
        first_name_freq=first_name_freq,
    )
    if shifted_reason is not None:
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason=shifted_reason)

    # Pre-clean unambiguous leading honorifics, trailing parentheticals, & trailing comma credentials
    pre = raw
    for _ in range(3):
        nxt = _EXTRA_LEADING_HONORIFIC_RE.sub("", pre).strip()
        if nxt == pre or not nxt or len(nxt.split()) < 2:
            break
        pre = nxt

    for _ in range(5):
        nxt = _TRAILING_PAREN_PRE_RE.sub("", pre).strip()
        nxt = _EXTRA_TRAILING_COMMA_CRED_RE.sub("", nxt).strip().rstrip(",").strip()
        if nxt == pre or not nxt or len(nxt.split()) < 2:
            break
        pre = nxt

    if m_th := _EXTRA_TRAILING_HON_RE.search(pre):
        cand = pre[: m_th.start()].strip().rstrip(",").strip()
        if len(cand.split()) >= 2:
            pre = cand

    base = clean_witness_name(pre)
    if base.quarantine_reason or base.display_name is None or base.normalized is None:
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason=base.quarantine_reason or "dirty_witness_name",
        )

    disp = base.display_name
    norm = base.normalized

    # 1. Strict length [5, 60]
    if len(disp) < MIN_CANONICAL_LEN or len(disp) > MAX_CANONICAL_LEN:
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="length_out_of_bounds")

    # 2. Hard forbidden punctuation, embedded domains, possessives (`America's`, `Veterans'`), hyphenated acronyms (`AFL-CIO`)
    if _FORBIDDEN_NAME_CHAR_RE.search(disp):
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="forbidden_punctuation")
    if _DOMAIN_SUFFIX_IN_NAME_RE.search(disp):
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="domain_url_in_name")
    if _POSSESSIVE_IN_NAME_RE.search(disp):
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="possessive_org_or_title")
    if _HYPHEN_ACRONYM_RE.search(disp):
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="acronym_token_in_name")

    # 3. Leftover comma NOT immediately before a generational suffix (`Jr.`, `Sr.`, `II`, `III`, `IV`, `V`)
    if "," in disp and not re.search(r",\s*(?:Jr\.?|Sr\.?|II|III|IV|V)$", disp):
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="non_suffix_comma")

    # 4. Token count & repeated-token / weird-casing check
    toks = disp.split()
    if len(toks) < 2:
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="single_token_name")
    if len(toks) > 5:
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="too_many_tokens")
    if len(toks) == 5:
        # 5 tokens allowed ONLY with nobiliary particle OR generational suffix
        has_particle = any(t.lower().rstrip(".") in _ALLOWED_LOWER_PARTICLES for t in toks[1:-1])
        has_suffix = bool(_GEN_SUFFIX_RE.match(toks[-1]))
        if not (has_particle or has_suffix):
            return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="five_token_non_person")

    # Reject identical 2-token repeats (`Uhl Uhl`) when pos/org hints shifted column OR identical words <= 4 chars
    if len(toks) == 2:
        t0_alpha = re.sub(r"[^a-z]", "", toks[0].lower())
        t1_alpha = re.sub(r"[^a-z]", "", toks[1].lower())
        if t0_alpha and t0_alpha == t1_alpha and (position or len(t0_alpha) <= 4):
            return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="duplicated_token_name")

    # Reject 2-letter ALL-CAPS US state / country codes as first token (`US Geological Survey`, `CA Rafael`, `NE newspaper`)
    t0_clean = toks[0].rstrip(".")
    if len(t0_clean) == 2 and t0_clean.isupper() and t0_clean in _TWO_LETTER_GEO_ABBREVS:
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="geo_abbrev_prefix")

    # Reject ALL-CAPS 3+ letter acronym tokens (e.g. `CRMS Anderson`, `AFL-CIO`, `USA`, `USAF`)
    for idx, tok in enumerate(toks):
        bare = tok.strip(",.")
        if idx == len(toks) - 1 and _GEN_SUFFIX_RE.match(bare):
            continue
        if len(bare) >= 3 and bare.isupper() and bare.isalpha():
            return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="acronym_token_in_name")

    # Reject unexpected lowercase tokens (outside nobiliary particles and camelCase surnames like `d'Arbeloff`, `diGenova`, `al-Suwaij`, `deBrum`)
    for idx, tok in enumerate(toks):
        if not tok or not tok[0].islower():
            continue
        low_bare = tok.lower().rstrip(".")
        if idx > 0 and (
            low_bare in _ALLOWED_LOWER_PARTICLES
            or "'" in tok
            or "\u2019" in tok
            or "-" in tok
            or any(ch.isupper() for ch in tok[1:])
        ):
            continue
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="unexpected_lowercase_token")

    # 5. Leading status / org / document / placeholder token check
    if _FORBIDDEN_LEADING_TOKEN_RE.match(disp):
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="forbidden_leading_token")

    # 6. Internal English prepositions/conjunctions (`of`, `for`, `to`, `in`, `on`, `by`, `between`, etc.)
    if has_internal_phrase(disp):
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="internal_preposition_phrase")

    # 7. Spliced/inverted honorific or title inside or trailing name
    if _SPLICED_OR_TRAILING_ROLE_RE.search(disp):
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="spliced_or_trailing_role")

    # 8. Pure US state / country name or strong org/document phrase
    disp_low = disp.lower().strip()
    if disp_low in _US_STATE_NAMES:
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="geographic_state_name")
    if _STRONG_ORG_PHRASE_RE.search(disp):
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="org_or_institutional_phrase")

    # An employer repeated in different records is stronger evidence than
    # one contaminated label. A reversed listing can also fail on its own.
    if disp_low.rstrip(".") in ct_org_names_lower:
        return CleanedWitnessName(raw, None, None, "matched_ct_org_display_name")
    if (re.match(r"(?i)^prepared statement of\b", _clean_str(organization))
            and not re.search(r"(?i)\b(?:representative in congress|senator from the state)\b", _clean_str(position))):
        return CleanedWitnessName(raw, None, None, "shifted_statement")

    # 10. Unicode-aware last-token length check (protects `Christine Hà`, rejects single-letter trailing junk except suffix `V`)
    last_tok = toks[-1].rstrip(".,")
    if not _GEN_SUFFIX_RE.match(last_tok):
        alpha_last = "".join(ch for ch in last_tok if ch.isalpha())
        if len(alpha_last) < 2:
            return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="short_last_token")

    return CleanedWitnessName(raw_name=raw, display_name=disp, normalized=norm, quarantine_reason=None)


# --- Pass 1 & Pass 2 Corroboration Scoring --------------------------------------------------------


def _corroborate_org_pair(
    orgs1: frozenset[str] | set[str],
    toks1: frozenset[str] | set[str],
    orgs2: frozenset[str] | set[str],
    toks2: frozenset[str] | set[str],
    *,
    cl1: CleanedWitnessName,
    cl2: CleanedWitnessName,
    state1: str | None,
    states2: set[str] | frozenset[str],
    pos_toks1: frozenset[str] | set[str],
    pos_toks2: frozenset[str] | set[str],
    surname_freq: int,
    token_doc_freq: Mapping[str, int],
) -> tuple[float, str, str] | None:
    """Return ``(weight, basis, evidence_token)`` if two records share high-precision org corroboration."""
    n1, n2 = cl1.normalized, cl2.normalized
    has_shared_middle = bool(
        n1 and n2 and n1.middle and n2.middle and n1.middle[0] == n2.middle[0]
    )
    has_shared_state = bool(state1 and state1 in states2)
    shared_pos = pos_toks1 & pos_toks2

    # 1. Exact non-mega organization match
    shared_orgs = (orgs1 & orgs2) - MEGA_ORG_STRINGS - GENERIC_ORGS
    if shared_orgs:
        candidates = sorted(
            o for o in shared_orgs
            if len(o) >= 4 and len(_distinctive_org_tokens(o)) >= 1
        )
        for org_str in candidates:
            if org_str in LARGE_NATIONAL_ORGS:
                # Large employer/agency/university requires extra corroboration!
                if surname_freq <= 8 or has_shared_middle or has_shared_state or bool(shared_pos):
                    return 13.5, "exact_large_org_corrob", f"org:{org_str[:48]}"
            else:
                return 14.5, "exact_non_mega_org", f"org:{org_str[:48]}"

    # 2. >= 2 shared distinctive non-geographic org tokens with >= 1 rare proper-noun token (IDF floor)
    shared_toks = toks1 & toks2
    if len(shared_toks) >= 2:
        if not (len(shared_toks) == 2 and frozenset(shared_toks) in GENERIC_TOKEN_PAIRS):
            rare_toks = sorted(
                t for t in shared_toks if token_doc_freq.get(t, 0) <= MAX_DISTINCTIVE_TOKEN_DOC_FREQ
            )
            if rare_toks:
                top_str = "+".join(sorted(shared_toks)[:3])
                return 13.0, "distinctive_org_tokens", f"org_toks:{top_str[:48]}"

    return None


def _corroborate_pass2_pair(
    u: CleanWitnessRecord,
    v: CleanWitnessRecord,
    *,
    surname_freq: int,
    token_doc_freq: Mapping[str, int],
) -> tuple[float, str, str] | None:
    """Evaluate high-precision Pass 2 intra-witness corroboration between two clean unlinked witnesses."""
    if not strict_person_name_compatible(u.cleaned, v.cleaned, require_exact_given=False):
        return None
    time_ok, _gap = _temporal_and_generation_ok(
        u.cleaned, u.hearing_year, v.cleaned, v.hearing_year, max_gap=MAX_TEMPORAL_GAP_YEARS
    )
    if not time_ok:
        return None

    # 1. Distinctive non-mega organization match
    org_res = _corroborate_org_pair(
        u.orgs, u.org_tokens, v.orgs, v.org_tokens,
        cl1=u.cleaned, cl2=v.cleaned,
        state1=u.state, states2=({v.state} if v.state else frozenset()),
        pos_toks1=u.distinctive_pos_tokens, pos_toks2=v.distinctive_pos_tokens,
        surname_freq=surname_freq,
        token_doc_freq=token_doc_freq,
    )
    if org_res is not None:
        return org_res

    # 2. Shared exact normalized `city, st` location + matching non-generic org or distinctive position token
    if u.norm_city_state and u.norm_city_state == v.norm_city_state:
        shared_ot = u.org_tokens & v.org_tokens
        shared_pt = u.distinctive_pos_tokens & v.distinctive_pos_tokens
        rare_ot = [t for t in shared_ot if token_doc_freq.get(t, 0) <= MAX_DISTINCTIVE_TOKEN_DOC_FREQ]
        if u.norm_city_state in _MEGA_CITY_STATES:
            if rare_ot or len(shared_pt) >= 2:
                cue = rare_ot[0] if rare_ot else "+".join(sorted(shared_pt)[:2])
                return 12.5, "loc_plus_distinctive_cue", f"loc:{u.norm_city_state}+{cue[:24]}"
        else:
            if shared_ot or shared_pt:
                cue = sorted(shared_ot)[0] if shared_ot else sorted(shared_pt)[0]
                return 12.5, "loc_plus_org_or_pos", f"loc:{u.norm_city_state}+{cue[:24]}"

    # 3. Shared `work_city_states` + `>= 2` shared `career_years` from internal_dedupe_signals (ZERO PII emitted!)
    shared_wcs = u.work_city_states & v.work_city_states
    shared_cy = u.career_years & v.career_years
    if shared_wcs and len(shared_cy) >= 2:
        non_mega_wcs = shared_wcs - _MEGA_CITY_STATES
        if non_mega_wcs or len(shared_cy) >= 3:
            return 13.0, "bio_city_state_career_years", f"bio:city_state+career_years({len(shared_cy)})"

    # 4. Shared CT `person_key` ONLY when strict name compatible + non-conflicting orgs + >= 1 shared cue
    if u.person_key and u.person_key == v.person_key:
        shared_any_org = bool(u.orgs & v.orgs)
        shared_ot = bool(u.org_tokens & v.org_tokens)
        shared_st = bool(u.state and u.state == v.state)
        shared_pt = bool(u.distinctive_pos_tokens & v.distinctive_pos_tokens)
        shared_loc = bool(u.norm_city_state and u.norm_city_state == v.norm_city_state)
        # Never blindly trust bare `person_key` across unrelated distinct non-generic orgs!
        both_have_distinct_orgs = bool(u.orgs - MEGA_ORG_STRINGS - GENERIC_ORGS) and bool(
            v.orgs - MEGA_ORG_STRINGS - GENERIC_ORGS
        )
        orgs_conflict = both_have_distinct_orgs and not shared_any_org and not shared_ot
        if not orgs_conflict and (shared_any_org or shared_loc or shared_pt or (shared_st and (surname_freq <= 25 or bool(u.pos_tokens & v.pos_tokens)))):
            cue = (
                "org" if shared_any_org
                else "loc" if shared_loc
                else "pos" if shared_pt
                else "state"
            )
            return 12.0, "pk_plus_corrob", f"pk+{cue}"

    return None


def _filter_component_conflicts(
    comp_nodes: Sequence[str],
    edges: Mapping[tuple[str, str], tuple[float, Any]],
    recs_by_wk: Mapping[str, CleanWitnessRecord],
) -> tuple[list[tuple[str, ...]], list[tuple[tuple[str, str], str]]]:
    """Iteratively cut weakest edge in any component with suffix, middle, or >45y span conflict."""
    active_edges: dict[tuple[str, str], tuple[float, Any]] = dict(edges)
    cut_log: list[tuple[tuple[str, str], str]] = []
    while True:
        adj: dict[str, list[str]] = {n: [] for n in comp_nodes}
        for u, v in active_edges:
            adj[u].append(v)
            adj[v].append(u)
        seen: set[str] = set()
        comps: list[list[str]] = []
        for n in sorted(comp_nodes):
            if n in seen:
                continue
            cur: list[str] = []
            stack = [n]
            seen.add(n)
            while stack:
                x = stack.pop()
                cur.append(x)
                for nb in sorted(adj[x]):
                    if nb not in seen:
                        seen.add(nb)
                        stack.append(nb)
            comps.append(sorted(cur))

        did_cut = False
        for comp in comps:
            if len(comp) < 2:
                continue
            reason: str | None = None
            for i in range(len(comp)):
                ri = recs_by_wk[comp[i]].cleaned.normalized
                assert ri is not None
                for j in range(i + 1, len(comp)):
                    rj = recs_by_wk[comp[j]].cleaned.normalized
                    assert rj is not None
                    if sdp.suffixes_conflict(ri.suffix, rj.suffix):
                        reason = "component_suffix_conflict"
                        break
                    if sdp.middle_names_conflict(ri.middle, rj.middle, allow_nicknames=True):
                        reason = "component_middle_conflict"
                        break
                if reason is not None:
                    break
            if reason is None:
                yrs = [recs_by_wk[wk].hearing_year for wk in comp if recs_by_wk[wk].hearing_year is not None]
                if yrs and (max(yrs) - min(yrs) > MAX_WITNESS_CAREER_SPAN_YEARS):
                    reason = "component_career_span_conflict"
            if reason is not None:
                cset = set(comp)
                sub_eks = [ek for ek in active_edges if ek[0] in cset and ek[1] in cset]
                if not sub_eks:
                    continue
                weakest = min(sub_eks, key=lambda ek: (active_edges[ek][0], ek[0], ek[1]))
                active_edges.pop(weakest)
                cut_log.append((weakest, reason))
                did_cut = True
                break
        if not did_cut:
            return [tuple(c) for c in comps], cut_log


def _choose_cluster_canonical_name(recs: Sequence[CleanWitnessRecord]) -> tuple[str, list[str]]:
    """Select the cleanest, richest zero-PII canonical name across a Pass 2 witness cluster."""
    name_counts = Counter(r.cleaned.display_name for r in recs if r.cleaned.display_name)
    best = max(
        recs,
        key=lambda r: (
            1 if (r.cleaned.normalized and len(r.cleaned.normalized.middle) >= 2 and " " not in r.cleaned.normalized.middle and len((r.cleaned.display_name or "").split()) <= 4) else 0,
            1 if (r.cleaned.normalized and r.cleaned.normalized.middle and " " not in r.cleaned.normalized.middle and len((r.cleaned.display_name or "").split()) <= 4) else 0,
            1 if (r.cleaned.normalized and r.cleaned.normalized.suffix) else 0,
            name_counts[r.cleaned.display_name or ""],
            r.hearing_year or 0,
            r.cleaned.display_name or "",
        ),
    )
    canonical = best.cleaned.display_name or ""
    assert_no_emitted_pii(canonical, context="wapm_canonical_name")
    aliases = sorted({r.cleaned.display_name for r in recs if r.cleaned.display_name and r.cleaned.display_name != canonical})
    for al in aliases:
        assert_no_emitted_pii(al, context="wapm_alias")
    return canonical, aliases


# --- Main Bundle Builder --------------------------------------------------------------------------


def _load_non_pii_bio_signals(
    signals_path: Path | None,
) -> tuple[dict[str, tuple[frozenset[str], frozenset[int]]], set[str]]:
    """Load ONLY non-PII `work_city_states` + `career_years` for Pass 2 corroboration,
    plus the set of upstream HMACs purely to feed into `assert_zero_bio_pii()` as forbidden tokens."""
    if signals_path is None or not signals_path.is_file():
        return {}, set()
    tbl = pq.read_table(
        signals_path,
        columns=[
            "witness_key",
            "work_city_states",
            "career_years",
            "email_hmacs",
            "phone_hmacs",
            "address_hmacs",
        ],
    )
    out: dict[str, tuple[frozenset[str], frozenset[int]]] = {}
    forbidden_hmacs: set[str] = set()
    for wk, wcs, cy, eh, ph, ah in zip(
        tbl["witness_key"].to_pylist(),
        tbl["work_city_states"].to_pylist(),
        tbl["career_years"].to_pylist(),
        tbl["email_hmacs"].to_pylist(),
        tbl["phone_hmacs"].to_pylist(),
        tbl["address_hmacs"].to_pylist(),
        strict=True,
    ):
        for bucket in (eh, ph, ah):
            for tok in bucket or ():
                if tok:
                    forbidden_hmacs.add(str(tok).strip().lower())
        w_str = _clean_str(wk)
        if not w_str:
            continue
        wcs_norm = frozenset(
            nc for raw in (wcs or ()) if (nc := normalize_city_state(str(raw)))
        )
        cy_norm = frozenset(
            int(y) for y in (cy or ()) if y is not None and 1950 <= int(y) <= 2030
        )
        if wcs_norm or cy_norm:
            prev = out.get(w_str)
            if prev is None:
                out[w_str] = (wcs_norm, cy_norm)
            else:
                out[w_str] = (prev[0] | wcs_norm, prev[1] | cy_norm)
    return out, forbidden_hmacs


def build_witness_all_public_mint_bundle(
    *,
    catalog_dir: Path,
    ct_raw_dir: Path,
    output_dir: Path,
    signals_path: Path | None = None,
    challenge_path: Path | None = None,
    extra_held_witness_keys: Iterable[str] = DEFAULT_HELD_WITNESS_KEYS,
    verify_ct_pins: bool = True,
    created_at: datetime = DEFAULT_CREATED_AT,
) -> tuple[WitnessAllPublicMintBundle, dict[str, Any]]:
    """Build deterministic, zero-PII `WITNESS-ALL-PUBLIC-MINT` Parquets and `RECEIPTS.json`."""
    cat_root = Path(catalog_dir).expanduser().resolve()
    ct_root = Path(ct_raw_dir).expanduser().resolve()
    out_root = Path(output_dir).expanduser().resolve()
    out_data_dir = out_root / "out"
    out_data_dir.mkdir(parents=True, exist_ok=True)

    if verify_ct_pins:
        verify_ct_raw_pins(ct_root)

    stats: Counter[str] = Counter()
    known_negatives = load_challenge_negatives(challenge_path)

    # 1. Load read-only certified `seed-v36` catalog tables
    tables_dir = _resolve_catalog_tables_dir(cat_root)
    people_p = tables_dir / "linked" / "people.parquet"
    ids_p = tables_dir / "linked" / "entity-identifiers.parquet"
    orgs_p = tables_dir / "linked" / "organizations.parquet"
    rels_p = tables_dir / "linked" / "entity-relationships.parquet"
    mentions_p = tables_dir / "source" / "relationship-mentions.parquet"
    queue_p = tables_dir / "linked" / "review-queue.parquet"

    ct_wit_p = ct_root / "witnesses.parquet"
    ct_ppl_p = ct_root / "people.parquet"
    ct_mtg_p = ct_root / "meetings.parquet"
    ct_worg_p = ct_root / "witness_organizations.parquet"
    ct_org_p = ct_root / "organizations.parquet"

    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")

        # 1a. All already-linked `ct_witness_appearance` keys in `seed-v36` (publishable + internal!)
        linked_wk_to_pid: dict[str, str] = {}
        for wk, pid in con.execute(
            f"""
            SELECT source_identifier, person_id
            FROM read_parquet('{ids_p.as_posix()}')
            WHERE entity_kind = 'person' AND source_system = '{SYSTEM_WITNESS}' AND person_id IS NOT NULL
            """
        ).fetchall():
            linked_wk_to_pid[str(wk)] = str(pid)
        v36_all_wks = frozenset(linked_wk_to_pid.keys())
        stats["v36:existing_linked_wks"] = len(v36_all_wks)

        # 1b. Open quarantine holds (ALL 31 holds) + WBE held ambiguous targets
        open_quarantine_wks: set[str] = set()
        open_quarantine_ids: set[tuple[str, str]] = set()
        for ls, li, rs, ri in con.execute(
            f"""
            SELECT left_source_system, left_source_identifier, right_source_system, right_source_identifier
            FROM read_parquet('{queue_p.as_posix()}')
            WHERE category = 'identity-review-quarantine'
              AND (disposition IS DISTINCT FROM 'closed' OR ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted')
            """
        ).fetchall():
            if ls and li:
                open_quarantine_ids.add((str(ls), str(li)))
                if ls == SYSTEM_WITNESS:
                    open_quarantine_wks.add(str(li))
            if rs and ri:
                open_quarantine_ids.add((str(rs), str(ri)))
                if rs == SYSTEM_WITNESS:
                    open_quarantine_wks.add(str(ri))

        held_ambig_wks: set[str] = {str(w).strip() for w in extra_held_witness_keys if w and str(w).strip()}
        for li in con.execute(
            f"""
            SELECT left_source_identifier
            FROM read_parquet('{queue_p.as_posix()}')
            WHERE category = 'witness-bio-expansion-ambiguous-target'
              AND disposition = 'held'
              AND left_source_system = '{SYSTEM_WITNESS}'
              AND left_source_identifier IS NOT NULL
            """
        ).fetchall():
            held_ambig_wks.add(str(li[0]))
        stats["exclusions:open_quarantine_wks"] = len(open_quarantine_wks)
        stats["exclusions:held_ambig_wks"] = len(held_ambig_wks)

        # 1c. Build active publishable `seed-v36` target person index (excluding quarantined & forbidden roles/systems)
        forbidden_roles_sql = ", ".join(f"'{r}'" for r in sorted(FORBIDDEN_TARGET_ROLES))
        target_rows = con.execute(
            f"""
            SELECT p.person_id, p.canonical_name, p.primary_role, i.source_system, i.source_identifier
            FROM read_parquet('{people_p.as_posix()}') AS p
            JOIN read_parquet('{ids_p.as_posix()}') AS i
              ON i.person_id = p.person_id AND i.entity_kind = 'person' AND i.is_primary = true
            WHERE p.audience = '{PUBLIC_AUDIENCE}'
              AND p.status = 'active'
              AND p.primary_role NOT IN ({forbidden_roles_sql})
            """
        ).fetchall()

        # Find any person holding a quarantined or forbidden identifier
        blocked_pids: set[str] = set()
        for pid, sys_n, src_id in con.execute(
            f"""
            SELECT person_id, source_system, source_identifier
            FROM read_parquet('{ids_p.as_posix()}')
            WHERE entity_kind = 'person' AND person_id IS NOT NULL
            """
        ).fetchall():
            if sys_n in FORBIDDEN_TARGET_SYSTEMS or (sys_n, src_id) in open_quarantine_ids:
                blocked_pids.add(str(pid))

        targets_by_pid: dict[str, ExistingSeedTarget] = {}
        first_name_freq: Counter[str] = Counter()
        for pid, cname, role, p_sys, p_id in target_rows:
            spid = str(pid)
            cname_s = str(cname)
            ctoks = cname_s.split()
            if len(ctoks) >= 2:
                first_name_freq[ctoks[0].lower().rstrip(".,")] += 1
            if spid in blocked_pids:
                continue
            cl = clean_witness_name(cname_s)
            if cl.quarantine_reason or cl.normalized is None:
                continue
            targets_by_pid[spid] = ExistingSeedTarget(
                person_id=spid,
                canonical_name=cname_s,
                cleaned=cl,
                primary_role=str(role),
                primary_anchor=(str(p_sys), str(p_id)),
            )
        common_first_names: frozenset[str] = frozenset(
            k for k, v in first_name_freq.items() if v >= 15 and len(k) >= 3
        )

        # Enrich targets with institutional relationship orgs (NEVER FEC campaign committees!)
        fec_rel_sql = ", ".join(f"'{r}'" for r in sorted(_FEC_CAMPAIGN_REL_TYPES))
        rel_rows = con.execute(
            f"""
            WITH subj AS (
              SELECT source_system, source_identifier, person_id
              FROM read_parquet('{ids_p.as_posix()}')
              WHERE entity_kind = 'person' AND person_id IS NOT NULL
            ),
            obj_org AS (
              SELECT i.source_system, i.source_identifier, o.canonical_name AS org_name
              FROM read_parquet('{ids_p.as_posix()}') AS i
              JOIN read_parquet('{orgs_p.as_posix()}') AS o ON o.org_id = i.org_id
              WHERE i.entity_kind = 'organization'
              UNION ALL
              SELECT mention_system, mention_identifier, mention_text
              FROM read_parquet('{mentions_p.as_posix()}')
              WHERE mention_system = 'org_mention'
            )
            SELECT DISTINCT s.person_id, o.org_name, r.role_detail
            FROM read_parquet('{rels_p.as_posix()}') AS r
            JOIN subj AS s ON s.source_system = r.subject_system AND s.source_identifier = r.subject_identifier
            JOIN obj_org AS o ON o.source_system = r.object_system AND o.source_identifier = r.object_identifier
            WHERE r.relationship_type NOT IN ({fec_rel_sql})
              AND r.relationship_type IN ('lobbyist_at', 'lobbied_for', 'appointed_to', 'former_official_of', 'committee_member')
            """
        ).fetchall()
        for pid, oname, rdet in rel_rows:
            tgt = targets_by_pid.get(str(pid))
            if tgt is None:
                continue
            if oname:
                no = normalize_witness_org(str(oname))
                if no and no not in GENERIC_ORGS:
                    tgt.orgs.add(no)
                    tgt.org_tokens.update(_non_geo_distinctive_org_tokens(no))
            if rdet:
                tgt.pos_tokens.update(_distinctive_position_tokens(str(rdet), None))
                tgt.distinctive_pos_tokens.update(_distinctive_non_generic_pos_tokens(str(rdet)))

        # 1d. Load CT person_keys (REF-085 guard) and CT organization display_names (anti-org hygiene)
        all_ct_person_keys: frozenset[str] = frozenset(
            str(r[0])
            for r in con.execute(
                f"SELECT person_key FROM read_parquet('{ct_ppl_p.as_posix()}') WHERE person_key IS NOT NULL"
            ).fetchall()
        )
        employers = supported_employers(ct_wit_p, ct_org_p)

        # 1e. Read ALL active CT witnesses
        raw_ct_rows = con.execute(
            f"""
            SELECT
                w.witness_key,
                w.person_key,
                w.name,
                w.position,
                w.organization,
                w.on_behalf_of,
                w.location,
                w.witness_type,
                w.event_id,
                w.package_id,
                w.occasion,
                m.meeting_date,
                m.congress,
                p.first_seen_date,
                p.last_seen_date,
                w.last_listed_on,
                o.display_name AS ct_org_name,
                o.kind AS ct_org_kind
            FROM read_parquet('{ct_wit_p.as_posix()}') AS w
            LEFT JOIN read_parquet('{ct_mtg_p.as_posix()}') AS m ON m.event_id = w.event_id
            LEFT JOIN read_parquet('{ct_ppl_p.as_posix()}') AS p ON p.person_key = w.person_key
            LEFT JOIN (
                SELECT witness_key, MIN(org_id) AS org_id
                FROM read_parquet('{ct_worg_p.as_posix()}')
                WHERE field = 'organization'
                GROUP BY witness_key
            ) AS wo ON wo.witness_key = w.witness_key
            LEFT JOIN read_parquet('{ct_org_p.as_posix()}') AS o ON o.org_id = wo.org_id
            WHERE (w.superseded_by IS NULL OR TRIM(w.superseded_by) = '')
              AND w.witness_key IS NOT NULL AND TRIM(w.witness_key) <> ''
            ORDER BY w.witness_key
            """
        ).fetchall()
    finally:
        con.close()

    stats["ct:active_witness_rows"] = len(raw_ct_rows)

    # Load optional non-PII bio signals (`work_city_states` + `career_years`) & forbidden HMAC set
    bio_signals, forbidden_hmacs = _load_non_pii_bio_signals(signals_path)
    stats["signals:loaded_city_career_wks"] = len(bio_signals)

    # 2. Enrich existing `seed-v36` targets with their linked CT appearances, compute corpus IDF/surname stats,
    #    and apply strict Wave 4 hygiene to every unlinked active CT witness.
    surname_freq: Counter[str] = Counter()
    token_doc_freq: Counter[str] = Counter()
    unlinked_clean: dict[str, CleanWitnessRecord] = {}
    held_rows: list[dict[str, Any]] = []
    seen_wks: set[str] = set()

    for row in raw_ct_rows:
        (
            wk_raw, pk_raw, name_raw, pos_raw, org_raw, obo_raw, loc_raw, wtype_raw,
            event_id, pkg_raw, occ_raw, meeting_date, congress, p_first_seen, p_last_seen,
            last_listed_on, ct_oname_raw, ct_okind_raw,
        ) = row

        wk = _clean_str(wk_raw)
        if not wk or wk in seen_wks:
            continue
        seen_wks.add(wk)

        pk = _clean_str(pk_raw)
        pos = _clean_str(pos_raw) or None
        org_txt = _clean_str(org_raw) or None
        obo_txt = _clean_str(obo_raw) or None
        loc_txt = _clean_str(loc_raw) or None
        wtype = _clean_str(wtype_raw) or None
        ct_oname = _clean_str(ct_oname_raw) or None
        ct_okind = _clean_str(ct_okind_raw) or None

        # Compute corpus org-token doc frequency across ALL active CT witnesses
        row_orgs: set[str] = set()
        row_org_tokens: set[str] = set()
        for raw_o in (org_txt, ct_oname, obo_txt):
            if raw_o:
                no = normalize_witness_org(raw_o)
                if no and no not in GENERIC_ORGS:
                    row_orgs.add(no)
                    row_org_tokens.update(_non_geo_distinctive_org_tokens(no))
        for tok in row_org_tokens:
            token_doc_freq[tok] += 1

        hyear = extract_hearing_year(
            meeting_date=meeting_date,
            congress=congress,
            package_id=_clean_str(pkg_raw) or None,
            occasion=_clean_str(occ_raw) or None,
            person_first_seen=p_first_seen,
            person_last_seen=p_last_seen,
            last_listed_on=last_listed_on,
        )
        if isinstance(meeting_date, date):
            valid_from = meeting_date
        elif hyear is not None and 1789 <= hyear <= 2100:
            valid_from = date(hyear, 1, 1)
        elif isinstance(last_listed_on, date):
            valid_from = last_listed_on
        else:
            valid_from = DEFAULT_FALLBACK_VALID_FROM

        # Already linked in `seed-v36` -> enrich target person features only, NEVER re-emit!
        if wk in v36_all_wks:
            pid = linked_wk_to_pid[wk]
            tgt = targets_by_pid.get(pid)
            if tgt is not None:
                tgt.witness_keys.append(wk)
                if pk:
                    tgt.person_keys.add(pk)
                if hyear is not None:
                    tgt.years.add(hyear)
                tgt.orgs.update(row_orgs)
                tgt.org_tokens.update(row_org_tokens)
                if pos:
                    tgt.pos_tokens.update(_distinctive_position_tokens(pos, None))
                    tgt.distinctive_pos_tokens.update(_distinctive_non_generic_pos_tokens(pos))
                ncs = normalize_city_state(loc_txt)
                if ncs:
                    tgt.city_states.add(ncs)
                st = extract_witness_state(loc_txt, org_txt, pos)
                if st:
                    tgt.states.add(st)
                if tgt.cleaned.normalized and tgt.cleaned.normalized.last:
                    surname_freq[tgt.cleaned.normalized.last] += 1
            continue

        stats["unlinked:total_active"] += 1

        # Hard exclusions: open quarantine holds, held ambiguous targets, non-testifying witness types
        if wk in open_quarantine_wks:
            stats["excluded:open_quarantine_hold"] += 1
            continue
        if wk in held_ambig_wks:
            stats["excluded:wbe_held_ambiguous_target"] += 1
            continue
        if wtype in EXCLUDED_WITNESS_TYPES:
            stats[f"excluded:non_testifying_type:{wtype}"] += 1
            continue

        try:
            wk_valid = validate_witness_key(wk)
        except KeyErrorDiagnostic:
            stats["excluded:invalid_witness_key"] += 1
            continue
        if wk_valid == pk or wk_valid in all_ct_person_keys:
            raise ValueError(
                f"guard:no-person-key-as-witness-key violation: witness_key={wk_valid!r} equals a CT person_key"
            )

        locator = f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#witness_key={wk_valid}"
        cleaned = clean_witness_name_strict(
            name_raw,
            position=pos,
            organization=org_txt,
            ct_org_names_lower=employers.exclusions(wk, name_raw),
            common_first_names=common_first_names,
            first_name_freq=first_name_freq,
        )
        if cleaned.quarantine_reason or cleaned.display_name is None or cleaned.normalized is None:
            reason = cleaned.quarantine_reason or "dirty_witness_name"
            stats[f"excluded_dirty:{reason}"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": CATEGORY_DIRTY_EXCLUDED,
                "ruling": RULING_DIRTY_EXCLUDED,
                "reason": reason,
                "left_source_system": SYSTEM_WITNESS,
                "left_source_identifier": wk_valid,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": METHOD_MINT,
                "locator": locator,
                "detail": (
                    f"excluded dirty/non-person/org/shifted witness ({reason}): "
                    f"name={redact_pii_for_detail(name_raw)!r}"
                ),
            })
            continue

        norm = cleaned.normalized
        surname_freq[norm.last] += 1
        last_compact = re.sub(r"\s+", "", norm.last)

        if event_id is not None:
            hearing_key = f"event:{event_id}"
        elif _clean_str(pkg_raw):
            hearing_key = f"pkg:{_clean_str(pkg_raw)}"
        elif _clean_str(occ_raw):
            hearing_key = f"occ:{_clean_str(occ_raw)}"
        else:
            hearing_key = f"wk:{wk_valid}"

        wcs_set, cy_set = bio_signals.get(wk_valid, (frozenset(), frozenset()))
        unlinked_clean[wk_valid] = CleanWitnessRecord(
            witness_key=wk_valid,
            person_key=pk,
            raw_name=_clean_str(name_raw),
            cleaned=cleaned,
            last_compact=last_compact,
            given_canon=_given_canon_sdp(norm.effective_given),
            organization=org_txt,
            position=pos,
            on_behalf_of=obo_txt,
            location=loc_txt,
            norm_city_state=normalize_city_state(loc_txt),
            witness_type=wtype,
            ct_org_name=ct_oname,
            ct_org_kind=ct_okind,
            orgs=frozenset(row_orgs),
            org_tokens=frozenset(row_org_tokens),
            pos_tokens=_distinctive_position_tokens(pos, None) if pos else frozenset(),
            distinctive_pos_tokens=_distinctive_non_generic_pos_tokens(pos),
            state=extract_witness_state(loc_txt, org_txt, pos),
            hearing_key=hearing_key,
            hearing_year=hyear,
            valid_from=valid_from,
            work_city_states=wcs_set,
            career_years=cy_set,
            locator=locator,
        )

    stats["unlinked:clean_human_pool"] = len(unlinked_clean)

    # 3. PASS 1: High-Precision Links onto Existing Active Publishable `seed-v36` People (+0 ledger IDs)
    targets_by_exact_name: dict[tuple[str, str], list[ExistingSeedTarget]] = defaultdict(list)
    for tgt in targets_by_pid.values():
        nt = tgt.cleaned.normalized
        if nt is not None:
            targets_by_exact_name[(nt.last, nt.effective_given)].append(tgt)
            tgt.witness_keys.sort()

    existing_link_rows: list[dict[str, Any]] = []
    pass1_claimed_wks: set[str] = set()

    for wk in sorted(unlinked_clean):
        rec = unlinked_clean[wk]
        nu = rec.cleaned.normalized
        assert nu is not None
        cand_targets = targets_by_exact_name.get((nu.last, nu.effective_given), ())
        if not cand_targets:
            continue

        sfreq = surname_freq.get(nu.last, 1)
        matched_hits: list[tuple[ExistingSeedTarget, float, str, str, int | None]] = []
        for tgt in cand_targets:
            if not strict_person_name_compatible(rec.cleaned, tgt.cleaned, require_exact_given=True):
                continue
            # Temporal & generational suffix-asymmetry check against target's known hearing years
            ygap: int | None = None
            if rec.hearing_year is not None and tgt.years:
                nearest_yr = min(tgt.years, key=lambda y: abs(rec.hearing_year - y))
                t_ok, ygap = _temporal_and_generation_ok(
                    rec.cleaned,
                    rec.hearing_year,
                    tgt.cleaned,
                    nearest_yr,
                    max_gap=MAX_PASS1_TEMPORAL_GAP_YEARS,
                )
                if not t_ok:
                    continue

            # Pick strongest corroboration basis
            hit_score: tuple[float, str, str] | None = _corroborate_org_pair(
                rec.orgs, rec.org_tokens, tgt.orgs, tgt.org_tokens,
                cl1=rec.cleaned, cl2=tgt.cleaned,
                state1=rec.state, states2=tgt.states,
                pos_toks1=rec.distinctive_pos_tokens, pos_toks2=tgt.distinctive_pos_tokens,
                surname_freq=sfreq,
                token_doc_freq=token_doc_freq,
            )
            if hit_score is None and rec.person_key and rec.person_key in tgt.person_keys:
                shared_any_org = bool(rec.orgs & tgt.orgs)
                shared_ot = bool(rec.org_tokens & tgt.org_tokens)
                shared_st = bool(rec.state and rec.state in tgt.states)
                shared_pt = bool(rec.distinctive_pos_tokens & tgt.distinctive_pos_tokens)
                both_distinct = bool(rec.orgs - MEGA_ORG_STRINGS - GENERIC_ORGS) and bool(
                    tgt.orgs - MEGA_ORG_STRINGS - GENERIC_ORGS
                )
                orgs_conflict = both_distinct and not shared_any_org and not shared_ot
                if not orgs_conflict and (
                    shared_any_org
                    or shared_pt
                    or (shared_st and (sfreq <= 30 or bool(rec.pos_tokens & tgt.pos_tokens)))
                ):
                    cue = "org" if shared_any_org else "pos" if shared_pt else "state"
                    hit_score = (12.5, "pk_plus_corrob", f"pk+{cue}")

            if hit_score is None and rec.norm_city_state and rec.norm_city_state in tgt.city_states:
                shared_pt = rec.distinctive_pos_tokens & tgt.distinctive_pos_tokens
                if rec.norm_city_state in _MEGA_CITY_STATES:
                    if len(shared_pt) >= 2:
                        hit_score = (12.0, "loc_plus_pos", f"loc:{rec.norm_city_state}+{'+'.join(sorted(shared_pt)[:2])}")
                elif shared_pt:
                    hit_score = (12.0, "loc_plus_pos", f"loc:{rec.norm_city_state}+{sorted(shared_pt)[0]}")

            if hit_score is not None:
                weight, basis, ev_tok = hit_score
                matched_hits.append((tgt, weight, basis, ev_tok, ygap))

        if not matched_hits:
            continue

        if len(matched_hits) > 1:
            # NEVER guess across multiple distinct `seed-v36` people -> hold!
            stats["pass1:ambiguous_multi_target_held"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": CATEGORY_AMBIGUOUS_TARGET,
                "ruling": RULING_AMBIGUOUS_TARGET,
                "reason": f"matched {len(matched_hits)} incompatible active publishable seed-v36 people",
                "left_source_system": SYSTEM_WITNESS,
                "left_source_identifier": wk,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": GRADE_E4,
                "method_version": METHOD_LINK_EXISTING,
                "locator": rec.locator,
                "detail": (
                    f"ambiguous Pass 1 target across {len(matched_hits)} seed-v36 people: "
                    f"{', '.join(sorted(h[0].person_id for h in matched_hits)[:4])}"
                ),
            })
            # Keep ambiguous Pass 1 witness out of Pass 2/3 minting as well so it isn't duplicated!
            pass1_claimed_wks.add(wk)
            continue

        tgt, _weight, basis, ev_tok, ygap = matched_hits[0]
        # Prefer an existing non-quarantined `ct_witness_appearance` identifier on the target person if present;
        # otherwise use the target person's primary external anchor (`bioguide`, `senate_nomination`, `lda_lobbyist`, etc.).
        if tgt.witness_keys:
            t_sys, t_id = SYSTEM_WITNESS, tgt.witness_keys[0]
        else:
            t_sys, t_id = tgt.primary_anchor

        # Never violate challenge known negatives!
        lsys, lid, rsys, rid = _format_pair_order(SYSTEM_WITNESS, wk, t_sys, t_id)
        if ((lsys, lid), (rsys, rid)) in known_negatives:
            stats["pass1:skipped_known_negative"] += 1
            continue

        pass1_claimed_wks.add(wk)
        stats["pass1:linked_total"] += 1
        stats[f"pass1:basis:{basis}"] += 1
        stats[f"pass1:role:{tgt.primary_role}"] += 1
        existing_link_rows.append({
            "witness_key": wk,
            "target_system": t_sys,
            "target_identifier": t_id,
            "target_person_id": tgt.person_id,
            "target_primary_role": tgt.primary_role,
            "target_canonical_name": tgt.canonical_name,
            "witness_name": rec.cleaned.display_name,
            "witness_organization": rec.organization,
            "ct_org_kind": rec.ct_org_kind,
            "hearing_year": rec.hearing_year,
            "valid_from": rec.valid_from,
            "corroboration_basis": basis,
            "evidence_token": ev_tok,
            "year_gap": ygap,
            "evidence_grade": GRADE_E4,
            "method_version": METHOD_LINK_EXISTING,
            "actor": ACTOR,
            "locator": rec.locator,
            "rationale": f"{METHOD_LINK_EXISTING}:{basis} ({ev_tok})",
        })

    # 4. PASS 2: High-Precision Intra-Witness Deduplication via Pure-Python Louvain/Leiden (`matcher.py`)
    rem_by_wk: dict[str, CleanWitnessRecord] = {
        wk: rec for wk, rec in unlinked_clean.items() if wk not in pass1_claimed_wks
    }
    stats["pass2_3:remaining_pool"] = len(rem_by_wk)

    by_surname: dict[str, list[CleanWitnessRecord]] = defaultdict(list)
    for rec in rem_by_wk.values():
        by_surname[rec.last_compact].append(rec)

    normalizer = SpicyDocsPersonsNormalizer()
    matcher_cfg = MatcherConfig(
        mode="dedupe_only",
        accept_weight_threshold=11.0,
        review_weight_threshold=7.5,
        high_weight_threshold=14.0,
        bridge_min_margin=2.5,
        max_career_span_years=MAX_WITNESS_CAREER_SPAN_YEARS + 10,
        max_career_gap_years=MAX_TEMPORAL_GAP_YEARS - 10,
        require_corroboration_for_auto_accept=True,
        enable_community_refinement=True,
        community_min_component_size=4,
        community_resolution=1.0,
        community_min_modularity_gain=1e-6,
        community_min_split_modularity=0.35,
        community_min_internal_density_ratio=0.25,
    )

    all_clusters: list[tuple[str, ...]] = []
    accepted_edges_global: dict[tuple[str, str], tuple[float, float, str, str, str]] = {}

    for _surname, block in sorted(by_surname.items()):
        if len(block) == 1:
            all_clusters.append((block[0].witness_key,))
            continue

        block_sorted = sorted(block, key=lambda r: r.witness_key)
        by_given_bucket: dict[str, list[CleanWitnessRecord]] = defaultdict(list)
        for rec in block_sorted:
            norm = rec.cleaned.normalized
            assert norm is not None
            g_keys = {norm.effective_given} | set(sdp.canonical_given_names(norm.effective_given))
            for gk in g_keys:
                if gk:
                    by_given_bucket[gk].append(rec)

        scored_pairs: list[ScoredCandidatePair] = []
        pair_meta: dict[tuple[str, str], tuple[str, str]] = {}
        seen_pair_keys: set[tuple[str, str]] = set()
        sfreq = surname_freq.get(block_sorted[0].cleaned.normalized.last if block_sorted[0].cleaned.normalized else "", 1)

        for bucket in by_given_bucket.values():
            nb = len(bucket)
            if nb < 2:
                continue
            for i in range(nb):
                u = bucket[i]
                for j in range(i + 1, nb):
                    v = bucket[j]
                    ek = (u.witness_key, v.witness_key) if u.witness_key < v.witness_key else (v.witness_key, u.witness_key)
                    if ek in seen_pair_keys:
                        continue
                    seen_pair_keys.add(ek)
                    if ((SYSTEM_WITNESS, ek[0]), (SYSTEM_WITNESS, ek[1])) in known_negatives:
                        continue
                    scored = _corroborate_pass2_pair(u, v, surname_freq=sfreq, token_doc_freq=token_doc_freq)
                    if scored is None:
                        continue
                    weight, basis, ev_tok = scored
                    prob = 1.0 / (1.0 + 2.0 ** (-weight))
                    scored_pairs.append(
                        ScoredCandidatePair(
                            left_id=ek[0],
                            right_id=ek[1],
                            match_weight=weight,
                            match_probability=prob,
                            left_system=SYSTEM_WITNESS,
                            left_source_id=ek[0],
                            right_system=SYSTEM_WITNESS,
                            right_source_id=ek[1],
                            has_corroboration=True,
                        )
                    )
                    pair_meta[ek] = (basis, ev_tok)

        if not scored_pairs:
            for r in block_sorted:
                all_clusters.append((r.witness_key,))
            continue

        touched_wks: set[str] = set()
        for sp in scored_pairs:
            touched_wks.add(sp.left_id)
            touched_wks.add(sp.right_id)
        for r in block_sorted:
            if r.witness_key not in touched_wks:
                all_clusters.append((r.witness_key,))

        records_by_id: dict[str, ProjectedPersonRecord] = {
            wk: project_person_record(
                PersonMatchInput(
                    record_id=wk,
                    system=SYSTEM_WITNESS,
                    source_id=wk,
                    name=rem_by_wk[wk].cleaned.display_name or "",
                    org=(sorted(rem_by_wk[wk].orgs)[0] if rem_by_wk[wk].orgs else None),
                    state=rem_by_wk[wk].state,
                    active_start_year=(rem_by_wk[wk].hearing_year - 5) if rem_by_wk[wk].hearing_year is not None else None,
                    active_end_year=(rem_by_wk[wk].hearing_year + 5) if rem_by_wk[wk].hearing_year is not None else None,
                ),
                normalizer=normalizer,
            )
            for wk in sorted(touched_wks)
        }

        accepted, review_queue, _rejected_cl, clusters = apply_anti_chaining_gate(
            records_by_id,
            scored_pairs,
            known_negatives=known_negatives,
            config=matcher_cfg,
        )

        for rq in review_queue:
            if rq.status in ("CUT_COMMUNITY", "CUT_BRIDGE", "CUT_TRANSITIVE_CONFLICT"):
                left_id, right_id = sorted((rq.left_id, rq.right_id))
                stats[f"pass2_matcher_cuts:{rq.status}"] += 1
                held_rows.append({
                    "entity_kind": "person",
                    "category": CATEGORY_COMMUNITY_CUT,
                    "ruling": RULING_COMMUNITY_CUT,
                    "reason": f"{rq.status}:{rq.reason}",
                    "left_source_system": SYSTEM_WITNESS,
                    "left_source_identifier": left_id,
                    "right_source_system": SYSTEM_WITNESS,
                    "right_source_identifier": right_id,
                    "proposed": "positive",
                    "evidence_grade": GRADE_E4,
                    "method_version": METHOD_DEDUPE,
                    "locator": f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#{left_id}<->{right_id}",
                    "detail": rq.detail,
                })

        block_acc_edges: dict[tuple[str, str], tuple[float, Any]] = {}
        for m in accepted:
            ek = (m.left_id, m.right_id) if m.left_id < m.right_id else (m.right_id, m.left_id)
            basis, ev_tok = pair_meta.get(ek, ("corroborated", "corroborated"))
            block_acc_edges[ek] = (m.match_weight, (m.match_weight, m.match_probability, basis, ev_tok, m.audit_stratum))

        for comp in clusters:
            if len(comp) == 1:
                all_clusters.append(comp)
                continue
            cset = set(comp)
            sub_edges = {ek: val for ek, val in block_acc_edges.items() if ek[0] in cset and ek[1] in cset}
            clean_comps, conflict_cuts = _filter_component_conflicts(comp, sub_edges, rem_by_wk)
            cut_set = {ek for ek, _r in conflict_cuts}
            for ek, reason in conflict_cuts:
                stats[f"pass2_conflict_cuts:{reason}"] += 1
                held_rows.append({
                    "entity_kind": "person",
                    "category": CATEGORY_COMMUNITY_CUT,
                    "ruling": RULING_COMMUNITY_CUT,
                    "reason": reason,
                    "left_source_system": SYSTEM_WITNESS,
                    "left_source_identifier": ek[0],
                    "right_source_system": SYSTEM_WITNESS,
                    "right_source_identifier": ek[1],
                    "proposed": "positive",
                    "evidence_grade": GRADE_E4,
                    "method_version": METHOD_DEDUPE,
                    "locator": f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#{ek[0]}<->{ek[1]}",
                    "detail": f"cut edge preventing intra-cluster {reason}",
                })
            for ek, (_w, payload) in sub_edges.items():
                if ek not in cut_set:
                    accepted_edges_global[ek] = payload
            all_clusters.extend(clean_comps)

    # 5. Materialize Pass 2 deduplicated clusters (`tier_4_deduped_witness`) & Pass 3 clean singletons (`tier_4_single_hearing_witness`)
    people_rows: list[dict[str, Any]] = []
    membership_rows: list[dict[str, Any]] = []
    dedupe_link_rows: list[dict[str, Any]] = []
    admission_rows: list[dict[str, Any]] = []

    ct_wit_sha = sha256_file(ct_wit_p)

    for comp in sorted(all_clusters, key=lambda c: min(c)):
        sorted_wks = sorted(comp)
        anchor_wk = sorted_wks[0]
        recs = [rem_by_wk[wk] for wk in sorted_wks]
        canonical_name, aliases = _choose_cluster_canonical_name(recs)
        distinct_hearings = len({r.hearing_key for r in recs})
        years = [r.hearing_year for r in recs if r.hearing_year is not None]
        min_yr = min(years) if years else None
        max_yr = max(years) if years else None
        okind_counts = Counter(r.ct_org_kind for r in recs if r.ct_org_kind)
        rep_okind = min(okind_counts.items(), key=lambda kv: (-kv[1], kv[0]))[0] if okind_counts else None

        if len(sorted_wks) >= 2:
            tier = TIER_4_DEDUPED_WITNESS
            adm_basis = f"deduped_cluster:{len(sorted_wks)}"
            stats["pass2:clusters"] += 1
            stats["pass2:appearances"] += len(sorted_wks)
            # Build deterministic Maximum-Weight Spanning Tree (Kruskal) for this cluster
            cset = set(sorted_wks)
            c_edges = [
                (ek, accepted_edges_global[ek])
                for ek in accepted_edges_global
                if ek[0] in cset and ek[1] in cset
            ]
            c_edges.sort(key=lambda item: (-item[1][0], item[0][0], item[0][1]))
            parent = {wk: wk for wk in sorted_wks}

            def _find(x: str) -> str:
                while parent[x] != x:
                    parent[x] = parent[parent[x]]
                    x = parent[x]
                return x

            mst_edges: list[tuple[tuple[str, str], tuple[float, float, str, str, str]]] = []
            for ek, payload in c_edges:
                ra, rb = _find(ek[0]), _find(ek[1])
                if ra != rb:
                    parent[rb] = ra
                    mst_edges.append((ek, payload))
            if len(mst_edges) != len(sorted_wks) - 1:
                raise ValueError(
                    f"Pass 2 cluster {anchor_wk} MST edge count mismatch: "
                    f"{len(mst_edges)} != {len(sorted_wks) - 1}"
                )
            for ek, (w, prob, basis, ev_tok, _stratum) in sorted(mst_edges, key=lambda x: x[0]):
                ua, ub = rem_by_wk[ek[0]], rem_by_wk[ek[1]]
                ygap = (
                    abs(ua.hearing_year - ub.hearing_year)
                    if (ua.hearing_year is not None and ub.hearing_year is not None)
                    else None
                )
                stats[f"pass2:edge_basis:{basis}"] += 1
                dedupe_link_rows.append({
                    "entity_kind": "person",
                    "left_source_system": SYSTEM_WITNESS,
                    "left_source_identifier": ek[0],
                    "right_source_system": SYSTEM_WITNESS,
                    "right_source_identifier": ek[1],
                    "judgement": "positive",
                    "evidence_grade": GRADE_E4,
                    "method_version": METHOD_DEDUPE,
                    "tier": tier,
                    "corroboration_basis": basis,
                    "audit_stratum": STRATUM_DEDUPE_CT,
                    "match_weight": float(w),
                    "match_probability": float(prob),
                    "left_name": ua.cleaned.display_name,
                    "right_name": ub.cleaned.display_name,
                    "left_org": ua.organization,
                    "right_org": ub.organization,
                    "left_position": ua.position,
                    "right_position": ub.position,
                    "left_year": ua.hearing_year,
                    "right_year": ub.hearing_year,
                    "year_gap": ygap,
                    "rationale": f"{METHOD_DEDUPE}:{basis} ({ev_tok})",
                    "locator": f"{ua.locator}|{ub.locator}",
                })
        else:
            tier = TIER_4_SINGLE_HEARING_WITNESS
            adm_basis = f"single_hearing_clean:{rep_okind or 'congressional_witness'}"
            stats["pass3:singletons"] += 1

        anchor_rec = rem_by_wk[anchor_wk]
        people_rows.append({
            "anchor_system": SYSTEM_WITNESS,
            "anchor_identifier": anchor_wk,
            "source_identifier_raw": anchor_wk,
            "canonical_name": canonical_name,
            "birth_year": None,
            "primary_role": PRIMARY_ROLE_WITNESS,
            "status": "active",
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": WITNESS_PUBLICATION_V3,
            "aliases": aliases,
            "admission_tier": tier,
            "admission_basis": adm_basis,
            "cluster_size": len(sorted_wks),
            "distinct_hearing_count": distinct_hearings,
            "min_hearing_year": min_yr,
            "max_hearing_year": max_yr,
            "ct_org_kind": rep_okind,
            "locator": anchor_rec.locator,
        })
        admission_rows.append({
            "anchor_witness_key": anchor_wk,
            "admission_tier": tier,
            "admission_basis": adm_basis,
            "appearance_count": len(sorted_wks),
            "distinct_hearing_count": distinct_hearings,
            "ct_org_kind": rep_okind,
            "primary_role": PRIMARY_ROLE_WITNESS,
            "method_version": METHOD_MINT,
            "actor": ACTOR,
            "ruling": WITNESS_PUBLICATION_V3,
            "audience": INTERNAL_AUDIENCE,
            "locator": anchor_rec.locator,
            "source_sha256": ct_wit_sha,
        })
        for rec in recs:
            membership_rows.append({
                "anchor_system": SYSTEM_WITNESS,
                "anchor_identifier": anchor_wk,
                "source_system": SYSTEM_WITNESS,
                "source_identifier": rec.witness_key,
                "is_primary": (rec.witness_key == anchor_wk),
                "valid_from": rec.valid_from,
                "valid_through": None,
                "scrubbed_name": rec.cleaned.display_name,
                "admission_tier": tier,
                "admission_basis": adm_basis,
                "hearing_key": rec.hearing_key,
                "hearing_year": rec.hearing_year,
                "ct_org_kind": rec.ct_org_kind,
                "locator": rec.locator,
            })

    # Sort all outputs deterministically
    existing_link_rows.sort(key=lambda r: r["witness_key"])
    people_rows.sort(key=lambda r: r["anchor_identifier"])
    membership_rows.sort(key=lambda r: (r["anchor_identifier"], r["source_identifier"]))
    dedupe_link_rows.sort(key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]))
    admission_rows.sort(key=lambda r: r["anchor_witness_key"])
    held_rows.sort(key=lambda r: (r["category"], r["left_source_identifier"], r["right_source_identifier"] or ""))

    tables: dict[str, pa.Table] = {
        "existing_links": _table_from_rows(existing_link_rows, WBE_LINK_SCHEMA),
        "mint_people": _table_from_rows(people_rows, WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA),
        "mint_memberships": _table_from_rows(membership_rows, WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA),
        "dedupe_links": _table_from_rows(dedupe_link_rows, WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA),
        "mint_admissions": _table_from_rows(admission_rows, WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA),
        "held_candidates": _table_from_rows(held_rows, HELD_WITNESS_CANDIDATES_SCHEMA),
    }

    # HARD INVARIANTS: strict disjointness across Pass 1, Pass 2/3, seed-v36, quarantine holds, & held ambiguous targets!
    all_p1_wks = {r["witness_key"] for r in existing_link_rows}
    all_p23_wks = {r["source_identifier"] for r in membership_rows}
    if all_p1_wks & all_p23_wks:
        raise ValueError(f"Pass 1 and Pass 2/3 overlap on {len(all_p1_wks & all_p23_wks)} witness_keys")
    if (all_p1_wks | all_p23_wks) & v36_all_wks:
        raise ValueError("WITNESS-ALL-PUBLIC-MINT collided with existing seed-v36 witness_keys")
    if (all_p1_wks | all_p23_wks) & open_quarantine_wks:
        raise ValueError("WITNESS-ALL-PUBLIC-MINT touched an open quarantine witness_key")
    if (all_p1_wks | all_p23_wks) & held_ambig_wks:
        raise ValueError("WITNESS-ALL-PUBLIC-MINT touched a held ambiguous witness_key")

    # HARD ZERO-PII GATE BEFORE WRITING ANY BYTE TO DISK!
    assert_zero_bio_pii(tables, forbidden_hmacs=forbidden_hmacs)

    output_entries: list[dict[str, Any]] = []
    source_sha_by_table: dict[str, str] = {}
    source_name_by_table: dict[str, str] = {}
    for key, fname in OUTPUT_FILENAMES.items():
        tbl = tables[key]
        buf = io.BytesIO()
        pq.write_table(tbl, buf, compression="zstd")
        payload = buf.getvalue()
        target_path = out_data_dir / fname
        atomic_write_bytes(target_path, payload)
        digest = sha256_bytes(payload)
        source_sha_by_table[key] = digest
        source_name_by_table[key] = WAPM_PIN_KEYS[key]
        output_entries.append({
            "name": key,
            "path": relative_posix(target_path, out_root),
            "bytes": len(payload),
            "rows": tbl.num_rows,
            "sha256": digest,
        })

    # Compute exact merge-bearing strata counts
    strata_counts: Counter[str] = Counter()
    for r in existing_link_rows:
        lsys, _, rsys, _ = _format_pair_order(SYSTEM_WITNESS, r["witness_key"], r["target_system"], r["target_identifier"])
        strata_counts[f"person:{lsys}~{rsys}@{METHOD_LINK_EXISTING}"] += 1
    if dedupe_link_rows:
        strata_counts[STRATUM_DEDUPE_CT] = len(dedupe_link_rows)

    stats["pass1:total_links"] = len(existing_link_rows)
    stats["pass2:total_dedupe_links"] = len(dedupe_link_rows)
    stats["mint:total_people"] = len(people_rows)
    stats["mint:total_memberships"] = len(membership_rows)
    stats["mint:total_admissions"] = len(admission_rows)
    stats["total_new_witness_keys"] = len(all_p1_wks) + len(all_p23_wks)
    stats["held_candidates:total"] = len(held_rows)

    inputs_meta: list[dict[str, Any]] = [
        {
            "family": pin.family,
            "name": pin.filename,
            "bytes": pin.byte_size,
            "sha256": pin.sha256,
        }
        for pin in PINNED_CT_UPSTREAM_FILES
    ]
    if signals_path is not None and signals_path.is_file():
        inputs_meta.append({
            "family": "ct-witness-bio-full-prepass",
            "name": signals_path.name,
            "bytes": signals_path.stat().st_size,
            "sha256": sha256_file(signals_path),
        })

    receipts: dict[str, Any] = {
        "bundle": BUNDLE_NAME,
        "ticket": TICKET_ID,
        "actor": ACTOR,
        "audience_ruling": WITNESS_PUBLICATION_V3,
        "primary_role": PRIMARY_ROLE_WITNESS,
        "ct_release": CT_RELEASE,
        "generated_at": created_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "zero_pii_verified": True,
        "methods": {
            "mint": METHOD_MINT,
            "link_existing": METHOD_LINK_EXISTING,
            "dedupe": METHOD_DEDUPE,
        },
        "strata_counts": dict(sorted(strata_counts.items())),
        "inputs": inputs_meta,
        "outputs": output_entries,
        "audits": _collect_audit_receipts(out_root),
        "counts": dict(sorted(stats.items())),
    }

    receipts_json = json.dumps(receipts, indent=2, sort_keys=True) + "\n"
    assert_zero_bio_pii({}, forbidden_hmacs=forbidden_hmacs, json_blobs={"RECEIPTS.json": receipts_json})
    atomic_write_json(out_root / "RECEIPTS.json", receipts)

    bundle = WitnessAllPublicMintBundle(
        existing_links=tables["existing_links"],
        mint_people=tables["mint_people"],
        mint_memberships=tables["mint_memberships"],
        dedupe_links=tables["dedupe_links"],
        mint_admissions=tables["mint_admissions"],
        held_candidates=tables["held_candidates"],
        receipts=receipts,
        source_sha_by_table=source_sha_by_table,
        source_name_by_table=source_name_by_table,
        sources=frozenset(source_sha_by_table.values()) | {sha256_bytes(receipts_json.encode("utf-8"))},
    )
    return bundle, receipts


# --- Bundle Verification, Loading & Landing Integration -------------------------------------------


def _collect_audit_receipts(bundle_root: Path) -> list[dict[str, Any]]:
    audit_dir = bundle_root / "audit"
    if not audit_dir.is_dir():
        return []
    entries: list[dict[str, Any]] = []
    for key, fname in sorted(AUDIT_FILENAMES.items()):
        fpath = audit_dir / fname
        if not fpath.is_file():
            continue
        raw = fpath.read_bytes()
        payload = json.loads(raw)
        entries.append({
            "name": key,
            "path": f"audit/{fname}",
            "bytes": len(raw),
            "sha256": sha256_bytes(raw),
            "stratum": payload.get("stratum"),
            "N_h": payload.get("N_h"),
            "n": payload.get("n"),
            "successes": payload.get("successes"),
            "errors": payload.get("errors"),
            "census": payload.get("census", False),
        })
    return entries


def refresh_receipts_with_audits(bundle_dir: Path) -> dict[str, Any]:
    """Update `WITNESS-ALL-PUBLIC-MINT/RECEIPTS.json` with finalized blind-audit digests."""
    root = Path(bundle_dir).expanduser().resolve()
    rpath = root / "RECEIPTS.json"
    receipts = json.loads(rpath.read_bytes())
    receipts["audits"] = _collect_audit_receipts(root)
    atomic_write_json(rpath, receipts)
    return receipts


def load_witness_all_public_mint_bundle(
    pins: Pins | Path,
    *,
    verify_receipts: bool = True,
) -> WitnessAllPublicMintBundle | None:
    """Load and verify the pinned `WITNESS-ALL-PUBLIC-MINT` bundle from `Pins` or a local directory.

    Returns `None` cleanly when the bundle is not yet pinned (e.g. fixture-only builds).
    """
    if isinstance(pins, Pins):
        if WAPM_PIN_KEYS["receipts"] not in pins:
            return None
        receipts_bytes = pins.bytes(WAPM_PIN_KEYS["receipts"])
        receipts = json.loads(receipts_bytes)
        expected_outputs = {e["name"]: e for e in receipts.get("outputs", [])}
        tables: dict[str, pa.Table] = {}
        source_sha_by_table: dict[str, str] = {}
        source_name_by_table: dict[str, str] = {}
        for key in OUTPUT_FILENAMES:
            pin_key = WAPM_PIN_KEYS[key]
            raw = pins.bytes(pin_key)
            digest = sha256_bytes(raw)
            if verify_receipts:
                exp = expected_outputs.get(key)
                if exp is None:
                    raise ValueError(f"WITNESS-ALL-PUBLIC-MINT RECEIPTS.json missing output key {key!r}")
                if exp.get("sha256") != digest or not _receipt_bytes_match(exp, len(raw)):
                    raise ValueError(f"WITNESS-ALL-PUBLIC-MINT pinned {pin_key!r} disagrees with RECEIPTS.json")
            tables[key] = pq.read_table(io.BytesIO(raw))
            source_sha_by_table[key] = digest
            source_name_by_table[key] = pin_key

        if verify_receipts:
            expected_audits = {e["name"]: e for e in receipts.get("audits", [])}
            for akey, apin in WAPM_AUDIT_PIN_KEYS.items():
                if apin not in pins:
                    continue
                araw = pins.bytes(apin)
                exp_a = expected_audits.get(akey)
                if exp_a is None:
                    raise ValueError(f"WITNESS-ALL-PUBLIC-MINT RECEIPTS.json missing audit entry {akey!r}")
                if exp_a.get("sha256") != sha256_bytes(araw) or not _receipt_bytes_match(exp_a, len(araw)):
                    raise ValueError(f"WITNESS-ALL-PUBLIC-MINT pinned audit {apin!r} disagrees with RECEIPTS.json")

        return WitnessAllPublicMintBundle(
            existing_links=tables["existing_links"],
            mint_people=tables["mint_people"],
            mint_memberships=tables["mint_memberships"],
            dedupe_links=tables["dedupe_links"],
            mint_admissions=tables["mint_admissions"],
            held_candidates=tables["held_candidates"],
            receipts=receipts,
            source_sha_by_table=source_sha_by_table,
            source_name_by_table=source_name_by_table,
            sources=frozenset(source_sha_by_table.values()) | {sha256_bytes(receipts_bytes)},
        )

    root = Path(pins).expanduser().resolve()
    rfile = root / "RECEIPTS.json"
    if not rfile.is_file():
        raise FileNotFoundError(f"WITNESS-ALL-PUBLIC-MINT RECEIPTS.json missing: {rfile}")
    receipts_bytes = rfile.read_bytes()
    receipts = json.loads(receipts_bytes)
    if verify_receipts:
        receipt_entries = [*receipts.get("outputs", ()), *receipts.get("audits", ())]
        errs = verify_receipt_digests(root, receipt_entries)
        if errs:
            raise ValueError(f"WITNESS-ALL-PUBLIC-MINT bundle digest verification failed: {errs}")
    tables = {}
    source_sha_by_table = {}
    source_name_by_table = {}
    for key, fname in OUTPUT_FILENAMES.items():
        fpath = root / "out" / fname
        raw = fpath.read_bytes()
        tables[key] = pq.read_table(io.BytesIO(raw))
        source_sha_by_table[key] = sha256_bytes(raw)
        source_name_by_table[key] = WAPM_PIN_KEYS[key]
    return WitnessAllPublicMintBundle(
        existing_links=tables["existing_links"],
        mint_people=tables["mint_people"],
        mint_memberships=tables["mint_memberships"],
        dedupe_links=tables["dedupe_links"],
        mint_admissions=tables["mint_admissions"],
        held_candidates=tables["held_candidates"],
        receipts=receipts,
        source_sha_by_table=source_sha_by_table,
        source_name_by_table=source_name_by_table,
        sources=frozenset(source_sha_by_table.values()) | {sha256_bytes(receipts_bytes)},
    )


def build_witness_all_public_mint_landing(
    bundle: WitnessAllPublicMintBundle,
    *,
    existing_target_index: Mapping[tuple[str, str], Mapping[str, Any]],
    reserved_witness_keys: Iterable[str] = (),
    quarantined_identifiers: Iterable[tuple[str, str]] = (),
    as_of: date | None = None,
    created_at: datetime | None = None,
) -> WitnessAllPublicMintLanding:
    """Convert a verified `WitnessAllPublicMintBundle` into pure landing structures:
    - Pass 1 link-only attachments onto existing active publishable `seed-v36` people (`+0` IDs)
    - Pass 2 & Pass 3 `BulkRows` net-new `hearing_witness` people, L1 internal admissions, and Pass 2 dedupe links.
    """
    result = WitnessAllPublicMintLanding(sources=bundle.sources)
    ts = created_at or _parse_iso_timestamp(bundle.receipts.get("generated_at"))
    reserved_wks: set[str] = set(reserved_witness_keys)
    q_ids: set[tuple[str, str]] = set(quarantined_identifiers)
    for sys_n, val in q_ids:
        if sys_n == SYSTEM_WITNESS:
            reserved_wks.add(val)

    # 1. Pass 1 link-only attachments onto existing active publishable `seed-v36` people
    link_claim_rows: list[dict[str, Any]] = []
    seen_p1_wks: set[str] = set()
    seen_j_pairs: set[tuple[str, str, str, str]] = set()

    if bundle.existing_links.num_rows > 0:
        src_sha = bundle.source_sha_by_table["existing_links"]
        src_name = bundle.source_name_by_table["existing_links"]
        for row in bundle.existing_links.to_pylist():
            wk = str(row["witness_key"])
            t_sys = str(row["target_system"])
            t_id = str(row["target_identifier"])
            if wk in reserved_wks or wk in seen_p1_wks or (SYSTEM_WITNESS, wk) in q_ids:
                result.stats["pass1:skipped_reserved"] += 1
                continue
            if (t_sys, t_id) in q_ids:
                result.stats["pass1:skipped_quarantined_target"] += 1
                continue
            target_info = existing_target_index.get((t_sys, t_id))
            if target_info is None:
                result.stats["pass1:skipped_missing_target"] += 1
                continue
            if (
                target_info["status"] != "active"
                or target_info["audience"] != PUBLIC_AUDIENCE
                or target_info["primary_role"] in FORBIDDEN_TARGET_ROLES
            ):
                result.stats["pass1:skipped_ineligible_target"] += 1
                continue
            if any((s, v) in q_ids for s, v in target_info.get("identifiers", ())):
                result.stats["pass1:skipped_quarantined_target_entity"] += 1
                continue
            if any(s in FORBIDDEN_TARGET_SYSTEMS for s, _ in target_info.get("identifiers", ())):
                result.stats["pass1:skipped_forbidden_target_system"] += 1
                continue

            vf = row.get("valid_from")
            if as_of is not None and isinstance(vf, date) and vf > as_of:
                vf = as_of

            lsys, lid, rsys, rid = _format_pair_order(SYSTEM_WITNESS, wk, t_sys, t_id)
            if (lsys, lid, rsys, rid) in seen_j_pairs:
                continue
            seen_j_pairs.add((lsys, lid, rsys, rid))
            seen_p1_wks.add(wk)
            reserved_wks.add(wk)

            method = str(row["method_version"])
            result.link_identifiers.append({
                "target_system": t_sys,
                "target_identifier": t_id,
                "source_system": SYSTEM_WITNESS,
                "source_identifier": wk,
                "valid_from": vf,
                "valid_through": None,
                "source_sha256": src_sha,
            })
            result.link_judgements.append({
                "kind": "person",
                "left": (lsys, lid),
                "right": (rsys, rid),
                "judgement": "positive",
                "grade": str(row["evidence_grade"]),
                "method": method,
                "actor": str(row["actor"]),
                "created_at": ts,
                "rationale": str(row["rationale"]),
                "locator": str(row["locator"]),
                "source": src_name,
                "source_sha256": src_sha,
                "audience": PUBLIC_AUDIENCE,
                "audience_ruling": WITNESS_PUBLICATION_V3,
            })
            link_claim_rows.append({
                "claim_id": f"cl-{_sha16(f'{SYSTEM_WITNESS}|{wk}|{method}')}",
                "source_system": SYSTEM_WITNESS,
                "source_identifier": wk,
                "raw_value": wk,
                "entity_kind": "person",
                "holder_system": t_sys,
                "holder_identifier": t_id,
                "claim_source": method,
                "upstream_status": "active",
                "valid_from": vf,
                "valid_through": None,
                "locator": str(row["locator"]),
                "source_sha256": src_sha,
            })
            result.stats["pass1:admitted_links"] += 1

    if link_claim_rows:
        result.link_claims = _table_from_rows(link_claim_rows, result.link_claims.schema)

    # 2. Pass 2 & Pass 3 net-new public witness mints (with `skip_nulls=False` as_of clamping!)
    work_people = bundle.mint_people
    work_memberships = bundle.mint_memberships
    work_admissions = bundle.mint_admissions
    if work_memberships.num_rows > 0 and reserved_wks:
        res_arr = pa.array(sorted(reserved_wks), type=pa.string())
        hit_mask = pc.is_in(work_memberships["source_identifier"], value_set=res_arr)
        affected_anchors = set(
            work_memberships.filter(hit_mask)["anchor_identifier"].unique().to_pylist()
        )
        if affected_anchors:
            aff_arr = pa.array(sorted(affected_anchors), type=pa.string())
            keep_p = pc.invert(pc.is_in(work_people["anchor_identifier"], value_set=aff_arr))
            keep_m = pc.invert(pc.is_in(work_memberships["anchor_identifier"], value_set=aff_arr))
            keep_a = pc.invert(pc.is_in(work_admissions["anchor_witness_key"], value_set=aff_arr))
            work_people = work_people.filter(keep_p)
            work_memberships = work_memberships.filter(keep_m)
            work_admissions = work_admissions.filter(keep_a)
            result.stats["mint:dropped_reserved_clusters"] += len(affected_anchors)

    cand_cols = [
        "anchor_system",
        "anchor_identifier",
        "source_identifier_raw",
        "canonical_name",
        "birth_year",
        "primary_role",
        "status",
        "audience",
        "aliases",
        "locator",
    ]
    if work_people.num_rows > 0 and work_memberships.num_rows > 0:
        candidates_tbl = work_people.select(cand_cols)
        primary_mem = work_memberships.filter(work_memberships["is_primary"])
        pm_idx = pc.index_in(work_people["anchor_identifier"], value_set=primary_mem["anchor_identifier"])
        prim_vf = pc.take(primary_mem["valid_from"], pm_idx)
        if as_of is not None:
            prim_vf = pc.min_element_wise(prim_vf, pa.scalar(as_of, type=pa.date32()), skip_nulls=False)
        candidates_tbl = candidates_tbl.append_column("valid_from", prim_vf)
        candidates_tbl = candidates_tbl.append_column("valid_through", pc.take(primary_mem["valid_through"], pm_idx))

        secondary_mem = work_memberships.filter(pc.invert(work_memberships["is_primary"]))
        extra_ids_tbl = secondary_mem.select([
            "anchor_system",
            "anchor_identifier",
            "source_system",
            "source_identifier",
            "valid_from",
            "valid_through",
        ])
        if as_of is not None and extra_ids_tbl.num_rows > 0:
            vf_idx = extra_ids_tbl.schema.get_field_index("valid_from")
            clamped_vf = pc.min_element_wise(
                extra_ids_tbl["valid_from"], pa.scalar(as_of, type=pa.date32()), skip_nulls=False
            )
            extra_ids_tbl = extra_ids_tbl.set_column(vf_idx, extra_ids_tbl.schema.field(vf_idx), clamped_vf)

        wit_pattern = system_pattern(SYSTEM_WITNESS) or r"^[0-9a-f]{16}$"
        reserved_tuples = {(SYSTEM_WITNESS, wk) for wk in reserved_wks}
        people_landing = land_people_bulk(
            candidates_tbl,
            patterns={SYSTEM_WITNESS: wit_pattern},
            reserved=reserved_tuples,
            extra_identifiers=extra_ids_tbl if extra_ids_tbl.num_rows > 0 else None,
            allowed_roles=PERSON_PRIMARY_ROLES,
            default_audience=INTERNAL_AUDIENCE,
            source_sha256=bundle.source_sha_by_table["mint_people"],
            method_version=METHOD_MINT,
        )
        result.people_landing = people_landing
        result.stats["mint:admitted_people"] = people_landing.entities.num_rows
        result.stats["mint:admitted_identifiers"] = people_landing.identifiers.num_rows

        if people_landing.entities.num_rows > 0 and work_admissions.num_rows > 0:
            admitted_anchors = people_landing.entities["anchor_identifier"]
            adm_filt = work_admissions.filter(
                pc.is_in(work_admissions["anchor_witness_key"], value_set=admitted_anchors)
            )
            result.admissions = adm_filt.take(pc.sort_indices(adm_filt["anchor_witness_key"]))
        result.stats["mint:admitted_admissions"] = result.admissions.num_rows

        admitted_ids_arr = people_landing.identifiers["source_identifier"]
        admitted_mem = work_memberships.filter(
            pc.is_in(work_memberships["source_identifier"], value_set=admitted_ids_arr)
        )
        result.mint_claims_bulk = _build_claims_bulk_arrow(
            admitted_mem,
            source_name=bundle.source_name_by_table["mint_memberships"],
            source_sha256=bundle.source_sha_by_table["mint_memberships"],
            claim_source=METHOD_MINT,
        )

        # Pass 2 intra-witness dedupe judgements
        if bundle.dedupe_links.num_rows > 0 and admitted_ids_arr.length() > 0:
            both_admitted = pc.and_(
                pc.is_in(bundle.dedupe_links["left_source_identifier"], value_set=admitted_ids_arr),
                pc.is_in(bundle.dedupe_links["right_source_identifier"], value_set=admitted_ids_arr),
            )
            admitted_dedupe = bundle.dedupe_links.filter(both_admitted)
            dedupe_src_name = sys.intern(bundle.source_name_by_table["dedupe_links"])
            dedupe_src_sha = sys.intern(bundle.source_sha_by_table["dedupe_links"])
            for row in admitted_dedupe.to_pylist():
                lsys, lid, rsys, rid = _format_pair_order(
                    str(row["left_source_system"]),
                    str(row["left_source_identifier"]),
                    str(row["right_source_system"]),
                    str(row["right_source_identifier"]),
                )
                result.mint_judgements.append({
                    "kind": "person",
                    "left": (lsys, lid),
                    "right": (rsys, rid),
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
            result.stats["pass2:admitted_dedupe_links"] = len(result.mint_judgements)

    # 3. Held / closed dirty candidates -> review_queue
    if bundle.held_candidates.num_rows > 0:
        held_src_sha = bundle.source_sha_by_table["held_candidates"]
        for row in bundle.held_candidates.to_pylist():
            qkey = (
                f"{row['category']}|{row['left_source_system']}|{row['left_source_identifier']}|"
                f"{row['right_source_system']}|{row['right_source_identifier']}|{row['method_version']}"
            )
            qid = f"rq-{_sha16(qkey)}"
            result.held_queue.append({
                "queue_id": qid,
                "category": str(row["category"]),
                "reason": str(row["reason"]),
                "entity_kind": str(row["entity_kind"]),
                "left_source_system": str(row["left_source_system"]),
                "left_source_identifier": str(row["left_source_identifier"]),
                "right_source_system": row["right_source_system"],
                "right_source_identifier": row["right_source_identifier"],
                "proposed": str(row["proposed"]),
                "evidence_grade": row["evidence_grade"],
                "method_version": str(row["method_version"]),
                "locator": str(row["locator"]),
                "detail": str(row["detail"]),
                "source_sha256": held_src_sha,
            })
            result.held_decided[qid] = str(row["ruling"])
        result.stats["held:queued"] = len(result.held_queue)

    return result


def audit_registry_entries(*, optional: bool = True) -> tuple[PostEstimateAuditEntry, ...]:
    """Return digest-pinned `PostEstimateAuditEntry` objects for every audited `WITNESS-ALL-PUBLIC-MINT` merge stratum."""
    entries: list[PostEstimateAuditEntry] = []
    for meta in AUDIT_PINNED_META.values():
        entries.append(
            PostEstimateAuditEntry(
                stratum=meta["stratum"],
                evidence_pin=meta["evidence_pin"],
                N_h=meta["N_h"],
                n=meta["n"],
                successes=meta["successes"],
                census=meta["census"],
                optional=optional,
                expected_sha256=meta["expected_sha256"],
                validator=make_json_audit_validator(
                    stratum=meta["stratum"],
                    N_h=meta["N_h"],
                    n=meta["n"],
                    successes=meta["successes"],
                    census=meta["census"],
                ),
            )
        )
    return tuple(entries)


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for building `WITNESS-ALL-PUBLIC-MINT` from parameterized local paths."""
    parser = argparse.ArgumentParser(
        description="Build the zero-PII WITNESS-ALL-PUBLIC-MINT acquisition bundle (Passes 1, 2, & 3)."
    )
    parser.add_argument("--catalog-dir", type=Path, required=True, help="Path to certified seed-v36 catalog.")
    parser.add_argument("--ct-raw-dir", type=Path, required=True, help="Path to CT release 679a3112 raw parquets.")
    parser.add_argument("--signals-path", type=Path, default=None, help="Optional internal_dedupe_signals.parquet (non-PII corroboration only).")
    parser.add_argument("--challenge-path", type=Path, default=None, help="Optional evaluation/challenge.jsonl.")
    parser.add_argument("--output-dir", type=Path, required=True, help="Target WITNESS-ALL-PUBLIC-MINT bundle directory.")
    parser.add_argument("--no-verify-ct-pins", action="store_true", help="Skip CT upstream SHA-256 verification (tests only).")
    args = parser.parse_args(argv)

    _, receipts = build_witness_all_public_mint_bundle(
        catalog_dir=args.catalog_dir,
        ct_raw_dir=args.ct_raw_dir,
        signals_path=args.signals_path,
        challenge_path=args.challenge_path,
        output_dir=args.output_dir,
        verify_ct_pins=not args.no_verify_ct_pins,
    )
    print(json.dumps(receipts, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
