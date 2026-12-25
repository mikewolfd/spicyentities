"""SEC Capital Markets connector: FOIA Form ADV Schedule A/B + DERA 3/4/5, 13F, N-CEN & Form D (Wave 3C).

Implements strict privacy walls, statutory boundaries, and zero ``open_held_keys``
collisions across five SEC data feeds:

1. **SEC FOIA Form ADV Base + Schedule A/B (`sec:foia-adv-schedule-ab`):**
   - Anchors RIAs (`801-*`) and ERAs (`802-*`) on `sec_crd` (`^[1-9][0-9]{0,7}$`) with
     `sec_adv_file` (`^80[12]-[1-9][0-9]{0,6}$`) secondary `id_claim`, corroborating onto
     existing active publishable `sec` / `lei` organizations ONLY when ADV Item 1.D/1.N
     declares a matching CIK or LEI AND normalized name + state agree.
   - Relationship endpoints use strictly signature-allowed SEC/LEI systems
     (`sec_crd`, `sec`, `lei`, `org_mention`), never emitting a base org's `sam` or
     `fdic_cert` primary anchor on `sec_adv_*` / `sec_13f_*` / `sec_ncen_*` edges.
   - Emits `sec_adv_direct_owner_of` (Schedule A) and `sec_adv_indirect_owner_of`
     (Schedule B) for corporate entities (`DE`/`FE`), preserving raw ownership band
     codes (`NA`, `A`, `B`, `C`, `D`, `E`) + decoded ranges without inventing point
     percentages, and collapsing duplicate rows per snapshot date cleanly.
   - **Hard Privacy Wall (`DE/FE/I = 'I'`):** Individual ADV owners NEVER mint into
     publishable people or publishable relationships — routed strictly to
     `review_queue` (`audience='internal_evidence_only'`) on `person_mention` handles
     (`sec-adv-indiv:<sha16>`, `right=None`).
2. **SEC DERA Form 3/4/5 (`sec:forms345`):**
   - Consumes `SUBMISSION.tsv` + `REPORTINGOWNER.tsv` columns ONLY (refusing dollar
     trades, holdings, or residential street columns via `StatutoryWallViolationError`),
     reusing Wave 2B's exact `SEC_SECTION16_OFFICERS_DIRECTORS` 4-tier owner classifier
     with redirect-aware `known_trust_org_ciks`, `known_nonpub_sec_org_ciks`, and
     `quarantined_sec_person_ciks`. `unknown`-tier owners are skipped fail-closed, and
     natural-person 10% owners, trusts, non-publishable orgs, and free-text roles remain
     strictly `internal_evidence_only`.
3. **SEC DERA Form 13F (`sec:dera-13f`):**
   - Consumes `SUBMISSION`, `COVERPAGE`, `OTHERMANAGER`, and `OTHERMANAGER2` ONLY for
     institutional manager / co-manager hierarchy (`sec_13f_manager_of`), refusing
     `INFOTABLE` CUSIP holdings columns.
4. **SEC DERA Form N-CEN (`sec:dera-ncen`):**
   - Emits registered fund -> adviser / sub-adviser / custodian / underwriter linkages
     (`sec_ncen_adviser_of`), merging multi-role / multi-series entries per
     `(subject, object)` span into one deterministic episode with zero duplicate PKs.
5. **SEC DERA Form D (`ISSUERS.tsv` ONLY):**
   - Emits `label_claim` (`label_kind='former'`) from `PREVIOUSNAMES` onto active
     publishable base `sec` issuers for temporal alias memory.
   - **Hard Privacy Wall (`RELATEDPERSONS.tsv`):** Refuses `RELATEDPERSONS` residential
     columns and NEVER mints or projects Form D related persons into publishable people
     or relationships (`guard:sec-formd-relatedpersons-internal`).
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import spicy_docs_persons as sdp

from spicyentities import guards
from spicyentities.connector_engine import StatutoryWallViolationError
from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors._federal_agencies import (
    corp_match_key,
    is_safe_corporate_match_name,
)
from spicyentities.connectors.sec_s16 import (
    classify_sec_s16_owner,
    strip_sec_state_suffix,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import RL4_ASSERTER
from spicyentities.rulings import S8_CONFIRMED_PERSONS
from spicyentities.sec_owner_kind import (
    INTERNAL,
    KIND_CORP,
    KIND_TRUST,
    PUBLISHABLE,
    has_trust_or_family_marker,
)

SEC_ADV_ASSERTER = "sec:foia-adv-schedule-ab"
SEC_DERA_13F_ASSERTER = "sec:dera-13f"
SEC_DERA_NCEN_ASSERTER = "sec:dera-ncen"
SEC_DERA_345_ASSERTER = RL4_ASSERTER

SEC_CAPITAL_METHOD_VERSION = "sec-capital-markets@v1"
SEC_CAPITAL_ACTOR = "connector:sec-capital-markets@1.0.0"

RULING_ADV_INDIVIDUAL_HELD = "sec-adv-individual-owner-held"
RULING_FORMD_RELATED_INTERNAL = "sec-formd-relatedperson-internal"
RULING_CORROBORATION_HELD = "sec-capital-uncorroborated-held"

_CRD_RE = re.compile(r"^[1-9][0-9]{0,7}$")
_ADV_FILE_RE = re.compile(r"^80[12]-[1-9][0-9]{0,6}$")
_CIK_RE = re.compile(r"^[0-9]{10}$")
_LEI_RE = re.compile(r"^[A-Z0-9]{20}$")
_SERIES_RE = re.compile(r"^S[0-9]{9}$")
_ADV_OWNER_SYSTEM = "sec_adv_owner"
_SEC_CAPITAL_BASE_ID_SYSTEMS: tuple[str, ...] = (
    "sec_crd",
    "sec_adv_file",
    "sec",
    "sec_person",
    "sec_series",
    "lei",
)


def _is_valid_iso17442_lei(lei: str) -> bool:
    """Validate 20-character ISO 17442 LEI syntax and MOD-97-10 check digits."""
    if not _LEI_RE.fullmatch(lei) or not lei[-2:].isdigit():
        return False
    rem = 0
    for ch in lei:
        if ch.isdigit():
            rem = (rem * 10 + int(ch)) % 97
        else:
            val = ord(ch) - ord("A") + 10
            rem = (rem * 100 + val) % 97
    return rem == 1
_OTHER_FORMER_RE = re.compile(r"(?i)\b(?:former|retired|resigned|ceased)\b")
_OTHER_POINTER_RE = re.compile(
    r"(?i)see\s+(?:remark|footnote|explanation|attached|exhibit|note)"
)

# P0-1 (seed-v72 blind audit + Gate A hardening): Fail-closed privacy & institutional confirmation
# guards for SEC Form ADV Schedule A/B DE/FE owners (preventing mis-coded humans, estates, joint
# couples, and disclaimers from ever minting as publishable `sec_adv_owner` organizations, while
# preserving legitimate real-estate funds, corporate brands with Mr./Dr. prefixes, and foreign entities).
_REAL_ESTATE_PHRASE_RE = re.compile(r"(?i)\breal\s+estate\b")
_ADV_ESTATE_OR_TRUST_RE = re.compile(
    r"(?i)(?:"
    r"\bsuccession\s+of\b"
    r"|\bestate\s+of\b"
    r"|(?<!\breal\s)\bestate\b"
    r"|\bexecutrix\b"
    r"|\bexecutor\b"
    r"|\badministratrix\b"
    r"|\badministrator\s+of\s+(?:the\s+)?estate\b"
    r"|\bprobate\b"
    r"|\btte\b"
    r"|\bttee\b"
    r"|\brev(?:ocable)?\s+tr(?:ust)?\b"
    r"|\birrev(?:ocable)?\s+tr(?:ust)?\b"
    r"|\bu/?a(?:/?d)?\b"
    r"|\bf/?b/?o\b"
    r"|\btrustee\b"
    r"|\btenants?\s+by\s+the\s+entirety\b"
    r"|\bjoint\s+tenants?\b"
    r"|\btenants?\s+in\s+common\b"
    r"|\bcommunity\s+property\b"
    r"|\bhusband\s+and\s+wife\b"
    r"|\bjtwros\b"
    r")"
)
_ADV_DISCLAIMER_RE = re.compile(
    r"(?i)(?:"
    r"\bconfidentiality\b"
    r"|\bdata\s+protection\b"
    r"|\bcan\s*not\s+be\s+disclosed\b"
    r"|\bundisclosed\b"
    r"|\bno\s+(?:direct|indirect)\s+owners?\b"
    r"|\bminority\s+share\s*holders?\b"
    r"|\bvarious\s+(?:shareholders|owners|employees|individuals|partners)\b"
    r"|\bentity[\"']?\s+is\s+an\s+individual\b"
    r"|\bas\s+(?:managing\s+members?|co-?trustees?)\b"
    r"|\bnot\s+applicable\b"
    r"|\bnone\s+applicable\b"
    r")"
)
# Honorifics anywhere in name, including glued forms (`MS.SAIKEO`, `MR.SMITH`) and military ranks (`LT GEN`).
_ADV_HONORIFIC_RE = re.compile(
    r"(?i)(?:"
    r"(?:^|[\s,(])(?:mr|mrs|ms|miss|dr|prof|hon|rev)\.(?=\s|[a-z])"
    r"|\b(?:mr|mrs|ms|miss|dr|prof)\s+[a-z]"
    r"|\b(?:lt\.?\s+gen\.?|maj\.?\s+gen\.?|brig\.?\s+gen\.?|gen\.|col\.|lt\.?\s+col\.?|maj\.|capt\.|adm\.|sgt\.)\s+[a-z]"
    r")"
)
# Explicit unambiguous corporate/legal suffixes (safe even with leading Mr./Dr. brand names like
# `MR. COOPER GROUP INC.`, `DR. PEPPER SNAPPLE GROUP, INC.`, `DR. REDDY'S LABORATORIES LTD.`).
_ADV_OPT_TRAILING_LOC = r"(?:(?:\s*\([^)]{1,48}\))|(?:,\s*[A-Za-z][A-Za-z .-]{1,32}))*\s*$"
_ADV_STRONG_LEGAL_SUFFIX_RE = re.compile(
    r"(?i)(?:^|[\s,(])(?:"
    r"llc|l\.l\.c\.?|pllc|p\.l\.l\.c\.?|inc\.?|incorporated|corp\.?|corporation|"
    r"llp|l\.l\.p\.?|lllp|l\.l\.l\.p\.?|ltd\.?|limited|plc|p\.l\.c\.?|"
    r"gmbh|kgaa|ohg|sarl|s\.?a\.?r\.?l\.?|s\.?[àa]\s*r\.?l\.?|"
    r"sas|s\.a\.s\.?|s\.l\.u\.?|slu|s\.p\.a\.?|s\.r\.l\.?|s\.c\.a\.?|s\.c\.s\.?|"
    r"scsp|sicav|sicar|icav|dac|raif|sif|ltda\.?|slp|aps|oyj|"
    r"pty|pte|bhd|sdn|ulc|u\.l\.c\.?|pjsc|jsc|sprl|sapi|sp\.?\s*z\s*o\.?o\.?|"
    r"anstalt|commv|spc|associes|f\.s\.b\.?|f\.s\.c\.?|pbc|partnership|company|&\s*co\.?|co\."
    r")(?=\s|$|,|\))" + _ADV_OPT_TRAILING_LOC
)
# Trailing-only dotted/slashed 2-letter legal suffixes (`L.P.`, `S.A.`, `A/S`, `A.S.`, `B.V.`, `N.V.`,
# `C.V.`, `S.L.`, `A.B.`, `P.A.`, `P.C.`, `L.C.`, `N.A.`, `K.K.`). NEVER matches leading initials
# (`A.B. JONES`, `S.A. SMITH`, `L.P. WILLIAMS`) or bare English `AS` / bare `SA`/`SE`/`NV`/`PA`/`NA`.
_ADV_TRAILING_DOTTED_2LETTER_RE = re.compile(
    r"(?i)(?:[\s,])(?:"
    r"l\.p\.?|s\.a\.?|a/s|a\.s\.?|b\.v\.?|n\.v\.?|c\.v\.?|"
    r"s\.l\.?|a\.b\.?|p\.a\.?|p\.c\.?|l\.c\.?|n\.a\.?|k\.k\.?"
    r")(?=\s*$|\s*\([^)]{1,48}\)\s*$|,\s*[A-Za-z][A-Za-z .-]{1,28}\s*$)"
)
# Trailing-only undotted 2-letter legal suffixes requiring non-comma-person form AND either >=3 non-initial
# tokens or an institutional keyword (so `KIM, SE`, `JONES, JOHN NV`, `SA, THOMAS A` are strictly rejected).
_ADV_TRAILING_LP_RE = re.compile(
    r"(?i)(?:[\s,])lp(?=\s*$|\s*\([^)]{1,48}\)\s*$)"
)
_ADV_TRAILING_EURO_2LETTER_RE = re.compile(
    r"(?i)(?:[\s,])(?:ag|kg|ug|oy|kk|se)(?=\s*$|\s*\([^)]{1,48}\)\s*$|,\s*[A-Za-z][A-Za-z .-]{1,28}\s*$)"
)
# Institutional keywords (excluding bare surname words `bank`, `board`, `holding`, and bare 2-letter tokens).
_ADV_INSTITUTIONAL_DESIGNATOR_RE = re.compile(
    r"(?i)(?:"
    r"\b(?:bancorp|bancshares|banque|banca|banco|credit\s+union|savings|reit|etf|sicav|"
    r"fund|funds|pension|endowment|retirement\s+system|superannuation|"
    r"holdings|capital|management|advisors?|advisers?|partners|partnership|group|"
    r"investments?|investors?|ventures?|equity|securities|financial|asset|wealth|"
    r"insurance|assurance|reinsurance|mutual|indemnity|underwriters?|brokerage|"
    r"company|associates|consultants?|consulting|services|solutions|systems|"
    r"technologies|enterprises|industries|properties|realty|development|"
    r"authority|university|college|hospital|institute|association|society|federation|"
    r"foundation|council|commission|agency|ministry|government|municipality|cooperative|"
    r"participaciones|gestion|gesti[oó]n|asesores|financieros|inversi[oó]n|fiduciary|custody)\b"
    r"|\bbank\s+of\b"
    r"|\b(?:commercial|national|first|community|savings|state|citizens|commerce|"
    r"investment|merchant|central|reserve|federal)\s+bank\b"
    r"|\binvestment\s+board\b|\bboard\s+of\b"
    r"|\bco\.(?=\s|$|,|\))"
    r"|&\s*co\.?(?=\s|$|,|\))"
    r")"
)
_ADV_INDIVIDUAL_TITLE_RE = re.compile(
    r"(?i)\b(?:director|ceo|cfo|coo|cco|cio|cto|president|vice\s+president|chairman|"
    r"chairwoman|chairperson|trustee|managing\s+director|managing\s+member|managing\s+partner|"
    r"sole\s+proprietor|owner|principal|officer|secretary|treasurer|founder|co-founder|"
    r"member|elected\s+manager|individual|executrix|executor)\b"
)
_ADV_COMMA_PERSON_RE = re.compile(
    r"^[A-Za-z][A-Za-z' .-]{0,40},\s*[A-Za-z][A-Za-z' .-]{0,40}(?:,\s*[A-Za-z][A-Za-z' .-]{0,30})?$"
)
_ADV_JOINT_COUPLE_RE = re.compile(
    r"^(?:[A-Za-z][A-Za-z'.-]*\s+){1,2}(?:&|AND)\s+(?:[A-Za-z][A-Za-z'.-]*\s+){1,2}[A-Za-z][A-Za-z'-]{1,}$",
    re.IGNORECASE,
)


def _has_adv_trailing_legal_suffix(cleaned: str) -> bool:
    """Return True iff name ends with a genuine corporate/legal suffix (never bare `AS`/`SA`/`SE`/`NV` or leading initials)."""
    if _ADV_STRONG_LEGAL_SUFFIX_RE.search(cleaned):
        return True
    # Dotted/slashed 2-letter trailing suffixes require a preceding non-initial word (>=2 alpha chars).
    m_dot = _ADV_TRAILING_DOTTED_2LETTER_RE.search(cleaned)
    if m_dot:
        prefix = cleaned[: m_dot.start()].strip(" ,")
        pre_toks = [t for t in re.split(r"[\s,]+", prefix) if t]
        if any(len(re.sub(r"[^A-Za-z]", "", t)) >= 2 for t in pre_toks):
            # Reject comma-person prefix like "SMITH, JOHN L.P."? No, L.P. is LP; still reject single-token "J., L.P."
            return True
    # Undotted trailing LP requires >= 2 preceding tokens (or an institutional keyword) and not comma-person.
    if _ADV_TRAILING_LP_RE.search(cleaned) and not _ADV_COMMA_PERSON_RE.fullmatch(cleaned):
        prefix = cleaned[: _ADV_TRAILING_LP_RE.search(cleaned).start()].strip(" ,")  # type: ignore[union-attr]
        pre_toks = [t for t in re.split(r"[\s,]+", prefix) if t]
        if len(pre_toks) >= 2 or _ADV_INSTITUTIONAL_DESIGNATOR_RE.search(prefix):
            return True
    # Undotted trailing AG/KG/UG/OY/KK/SE requires non-comma-person AND (>=3 non-initial tokens OR institutional keyword).
    m_euro = _ADV_TRAILING_EURO_2LETTER_RE.search(cleaned)
    if m_euro and not _ADV_COMMA_PERSON_RE.fullmatch(cleaned):
        prefix = cleaned[: m_euro.start()].strip(" ,")
        non_init_toks = [
            t for t in re.split(r"[\s,]+", cleaned) if len(re.sub(r"[^A-Za-z]", "", t)) >= 2
        ]
        if len(non_init_toks) >= 3 or _ADV_INSTITUTIONAL_DESIGNATOR_RE.search(prefix):
            return True
    return False


def _is_adv_comma_person(cleaned: str) -> bool:
    """Return True iff name has `LAST, FIRST ...` comma-person structure without a trailing legal entity suffix."""
    if "," not in cleaned:
        return False
    if _has_adv_trailing_legal_suffix(cleaned):
        return False
    head = cleaned.split(",", 1)[0].strip()
    # Allow institutional prefix before comma (e.g. "MINISTRY OF FINANCE, JAPAN", "BANK OF MONTREAL, CANADA").
    if _ADV_INSTITUTIONAL_DESIGNATOR_RE.search(head) or sdp.non_person_reason(head) == "organization":
        return False
    return bool(_ADV_COMMA_PERSON_RE.fullmatch(cleaned)) or bool(
        re.match(r"^[A-Za-z][A-Za-z'-]{0,24},\s+[A-Za-z]", cleaned)
    )


def _is_adv_trust_or_estate(owner_org_name: str) -> bool:
    """Return True iff ADV owner name denotes a personal trust, probate estate, succession, or family vehicle.

    Explicitly excludes commercial ``REAL ESTATE`` phrases (e.g. ``BLACKSTONE REAL ESTATE PARTNERS IX, L.P.``).
    """
    scrubbed = _REAL_ESTATE_PHRASE_RE.sub(" ", owner_org_name)
    return has_trust_or_family_marker(scrubbed) or bool(
        _ADV_ESTATE_OR_TRUST_RE.search(owner_org_name)
    )


def _is_confirmed_adv_institution_name(owner_org_name: str) -> bool:
    """Return True iff ADV DE/FE name carries positive corporate/institutional evidence
    and passes hard anti-person, anti-estate, anti-couple, and anti-disclaimer screens."""
    cleaned = owner_org_name.strip()
    if not cleaned:
        return False
    if _ADV_DISCLAIMER_RE.search(cleaned):
        return False
    if _is_adv_trust_or_estate(cleaned):
        return False
    has_trailing_legal = _has_adv_trailing_legal_suffix(cleaned)
    has_strong_corp = bool(_ADV_STRONG_LEGAL_SUFFIX_RE.search(cleaned))
    # Honorifics (`MR.`, `DR.`, `MS.`, `LT GEN`) block unless backed by an explicit strong corporate suffix
    # (e.g. `MR. COOPER GROUP INC.`, `DR. PEPPER SNAPPLE GROUP, INC.`, `DR. REDDY'S LABORATORIES LTD.`).
    if _ADV_HONORIFIC_RE.search(cleaned) and not has_strong_corp:
        return False
    # Comma-person precedence: `LAST, FIRST ...` is rejected unless a trailing legal entity suffix appears at the end.
    if _is_adv_comma_person(cleaned):
        return False
    # Joint personal couples (`JOHN & MARY SMITH`, `ROBERT & SUSAN WILLIAMS`) require an explicit legal suffix.
    if _ADV_JOINT_COUPLE_RE.fullmatch(cleaned) and not has_trailing_legal:
        return False
    if has_trailing_legal:
        return True
    if _ADV_INSTITUTIONAL_DESIGNATOR_RE.search(cleaned):
        return True
    # Only admit spicy_docs_persons when it specifically classifies the name as an "organization"
    # (never "organization_or_multi_entity" couples, placeholders, or document titles).
    return sdp.non_person_reason(cleaned) == "organization"


def _is_adv_disguised_individual_or_disclaimer(
    owner_org_name: str, *, title_or_status: str = ""
) -> bool:
    """Return True iff an ADV DE/FE row is a mis-coded natural person, joint couple, or disclaimer."""
    cleaned = owner_org_name.strip()
    title = title_or_status.strip()
    if not cleaned:
        return True
    if _ADV_DISCLAIMER_RE.search(cleaned) or (title and _ADV_DISCLAIMER_RE.search(title)):
        return True
    has_trailing_legal = _has_adv_trailing_legal_suffix(cleaned)
    has_strong_corp = bool(_ADV_STRONG_LEGAL_SUFFIX_RE.search(cleaned))
    if _ADV_HONORIFIC_RE.search(cleaned) and not has_strong_corp:
        return True
    # Comma-person precedence BEFORE any floating institutional keyword check!
    if _is_adv_comma_person(cleaned):
        return True
    if _ADV_JOINT_COUPLE_RE.fullmatch(cleaned) and not has_trailing_legal:
        return True
    if has_trailing_legal or _ADV_INSTITUTIONAL_DESIGNATOR_RE.search(cleaned):
        return False
    if sdp.non_person_reason(cleaned) == "organization":
        return False
    # 2..4 alphabetic word plain human name (e.g. "DANNY CALVIN HILLIARD", "SCOT L. HUNTER", "A.B. JONES")
    # lacking any corporate/institutional designator -> treat as disguised individual!
    toks = [t for t in re.split(r"[\s,]+", cleaned) if t]
    if 2 <= len(toks) <= 4 and all(re.fullmatch(r"[A-Za-z][A-Za-z'.-]*", t) for t in toks):
        if title and _ADV_INDIVIDUAL_TITLE_RE.search(title):
            return True
        # Catch standard middle-initial ("SCOT L. HUNTER") and leading-initial ("A.B. JONES", "S.A. SMITH") human names.
        if len(toks) == 3 and re.fullmatch(r"[A-Za-z]\.?", toks[1]):
            return True
        if re.fullmatch(r"(?:[A-Za-z]\.){1,3}", toks[0]):
            return True
    return False

_FORBIDDEN_F345_COLS = frozenset(
    {
        "rptowner_street1",
        "rptowner_street2",
        "street1",
        "street2",
        "shares_owned",
        "transaction_shares",
        "transaction_price",
        "trade_value_usd",
        "holdings_usd",
    }
)
_FORBIDDEN_13F_COLS = frozenset(
    {"cusip", "putcall", "sshprnamt", "holdings_value", "infotable_sk"}
)
_FORBIDDEN_FORMD_COLS = frozenset(
    {"street1", "street2", "related_person_street1", "ssn", "home_address"}
)

SEC_CAPITAL_VISUAL_REVIEW_REF = RawVisualReviewRef(
    ticket_id="ss-ff6a",
    review_doc_path="evaluation/visual-reviews/sec-capital-wave3c-canary.md",
    original_path="raw/sec-capital/ACQ-RL4/rl4_standing_role_edges.parquet",
    original_sha256="26c762739e26d937e63a840c034c70a4a12437959c0357c9ec0aa01a52be1341",
    locator_or_page="ACQ-RL4/VISUAL-REVIEW.md#standing-roles",
    viewed_image_path="artifacts/ACQ-RL4/VISUAL-REVIEW.md",
    sample_limits=(
        "Backed by ACQ-RL4 visual review + Wave 3C 2026q2+ SEC DERA canary & SEC FOIA ADV Schedule A/B "
        "visual review gate before 79-quarter historical backfill."
    ),
    disposition="valid",
)


def _connect_duckdb(scratch_dir: Path | None = None) -> duckdb.DuckDBPyConnection:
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


def _register_parquet_safe(
    con: duckdb.DuckDBPyConnection, view_name: str, path: Path
) -> None:
    resolved = Path(path)
    if resolved.is_dir():
        con.register(
            view_name, ds.dataset(resolved, format="parquet", partitioning="hive")
        )
        return
    raw = str(resolved)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(resolved, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _parse_date(raw: Any) -> date | None:
    """Parse ISO (%Y-%m-%d), SEC DERA (%d-%b-%Y, case-insensitive), or %m/%d/%Y dates; return None if unparseable."""
    if raw is None:
        return None
    if isinstance(raw, date) and not isinstance(raw, datetime):
        return raw
    if isinstance(raw, datetime):
        return raw.date()
    text = str(raw).strip()
    if not text:
        return None
    if len(text) >= 10 and text[4:5] == "-" and text[7:8] == "-":
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None
    for fmt in ("%d-%b-%Y", "%m/%d/%Y"):
        try:
            return datetime.strptime(text.upper(), fmt).replace(tzinfo=UTC).date()
        except ValueError:
            continue
    return None


def _mention(prefix: str, key_text: str) -> str:
    return f"{prefix}:{sha256(key_text.encode('utf-8')).hexdigest()[:16]}"


def _compact_json(payload: dict[str, Any]) -> str:
    return json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


def _merge_role_detail(existing: str | None, incoming: str | None) -> str | None:
    parts: list[str] = []
    for val in (existing, incoming):
        if not val:
            continue
        for token in val.split("|"):
            tok = token.strip()
            if tok and tok not in parts:
                parts.append(tok)
    if not parts:
        return None
    return "|".join(sorted(parts))


def _collapse_date_spans(
    records: list[dict[str, Any]],
    *,
    key_fields: tuple[str, ...],
    max_gap_days: int = 400,
) -> list[dict[str, Any]]:
    """Collapse contiguous dated observations per relationship key into multi-period episodes.

    Uses ``valid_through or last_observed_on or valid_from`` so open-ended standing roles
    (``valid_through=None``) keep collapsing across consecutive quarters instead of splitting
    after ``max_gap_days`` from the initial observation.
    """
    grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    for row in records:
        grouped[tuple(row[k] for k in key_fields)].append(row)

    collapsed: list[dict[str, Any]] = []
    for _key, items in sorted(grouped.items()):
        items.sort(
            key=lambda r: (
                r["valid_from"],
                r["valid_through"] or r["last_observed_on"] or r["valid_from"],
                r["evidence_locator"],
            )
        )
        current = dict(items[0])
        for nxt in items[1:]:
            cur_end = (
                current["valid_through"]
                or current["last_observed_on"]
                or current["valid_from"]
            )
            if (nxt["valid_from"] - cur_end).days <= max_gap_days:
                if (
                    current["valid_through"] is not None
                    and nxt["valid_through"] is not None
                ):
                    current["valid_through"] = max(
                        current["valid_through"], nxt["valid_through"]
                    )
                elif nxt["valid_through"] is None:
                    current["valid_through"] = None
                if nxt["last_observed_on"] is not None:
                    prev_last = current["last_observed_on"] or current["valid_from"]
                    current["last_observed_on"] = max(
                        prev_last, nxt["last_observed_on"]
                    )
                current["observation_count"] += nxt["observation_count"]
                current["role_detail"] = _merge_role_detail(
                    current.get("role_detail"), nxt.get("role_detail")
                )
                if current["audience"] != INTERNAL and nxt["audience"] == INTERNAL:
                    current["audience"] = INTERNAL
            else:
                collapsed.append(current)
                current = dict(nxt)
        collapsed.append(current)
    return collapsed


@dataclass
class SecCapitalConnector:
    """Declarative connector for SEC FOIA ADV Schedule A/B and SEC DERA 3/4/5, 13F, N-CEN & Form D."""

    input_pins: dict[str, ConnectorInputPin] = field(default_factory=dict)
    name: str = "sec-capital-markets"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "SEC FOIA ADV Schedule A/B + SEC DERA 3/4/5 (SUBMISSION+REPORTINGOWNER only), "
                "13F manager hierarchy (INFOTABLE excluded), N-CEN fund advisers, and Form D "
                "ISSUERS ONLY. Keeps ADV DE/FE/I='I', Form D RELATEDPERSONS, trusts/family vehicles, "
                "and Section 16 private 10%-owners/unknown-tier owners strictly internal_evidence_only."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: SEC_CAPITAL_VISUAL_REVIEW_REF
    )
    lineage_entry_ref: str = "evaluation/lineage.md#sec-foia-adv-and-dera-bulk"
    relationship_types: tuple[str, ...] = (
        "sec_adv_direct_owner_of",
        "sec_adv_indirect_owner_of",
        "sec_13f_manager_of",
        "sec_ncen_adviser_of",
        "director_of",
        "officer_of",
        "ten_percent_owner_of",
        "insider_other_role_of",
        "former_insider_role_of",
    )
    asserters: tuple[str, ...] = (
        SEC_ADV_ASSERTER,
        SEC_DERA_13F_ASSERTER,
        SEC_DERA_NCEN_ASSERTER,
        SEC_DERA_345_ASSERTER,
    )

    @property
    def mint_tier(self) -> MintTier:
        if _ADV_OWNER_SYSTEM in guards.SYSTEM_DEFINITIONS:
            return "hybrid"
        return "tier1_minted"

    @property
    def identifier_systems(self) -> tuple[str, ...]:
        if _ADV_OWNER_SYSTEM in guards.SYSTEM_DEFINITIONS:
            return (*_SEC_CAPITAL_BASE_ID_SYSTEMS, _ADV_OWNER_SYSTEM)
        return _SEC_CAPITAL_BASE_ID_SYSTEMS

    def _adv_owner_tier2_enabled(self, ctx: ConnectorContext) -> bool:
        if not ctx.allow_tier2_mint or _ADV_OWNER_SYSTEM not in guards.SYSTEM_DEFINITIONS:
            return False
        dir_sig = guards.RELATIONSHIP_TYPES.get("sec_adv_direct_owner_of")
        ind_sig = guards.RELATIONSHIP_TYPES.get("sec_adv_indirect_owner_of")
        return bool(
            dir_sig
            and ind_sig
            and _ADV_OWNER_SYSTEM in dir_sig[0]
            and _ADV_OWNER_SYSTEM in ind_sig[0]
        )

    def _resolve_pins(self, ctx: ConnectorContext) -> dict[str, ConnectorInputPin]:
        merged = dict(ctx.input_pins)
        merged.update(self.input_pins)
        return merged

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        pins = self._resolve_pins(ctx)
        if not pins:
            raise ValueError(
                "SecCapitalConnector requires at least one pinned SEC FOIA ADV or DERA input"
            )

        orgs_path = ctx.base_tables.get("linked/organizations")
        ids_path = ctx.base_tables.get("linked/entity-identifiers")
        if orgs_path is None or ids_path is None:
            raise ValueError(
                "SecCapitalConnector requires base_tables['linked/organizations'] "
                "and base_tables['linked/entity-identifiers']"
            )
        labels_path = ctx.base_tables.get("linked/entity-labels")
        redirects_path = ctx.base_tables.get("linked/entity-redirects")
        people_path = ctx.base_tables.get("linked/people")
        created_at = datetime(
            ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC
        )
        as_of_iso = ctx.as_of.isoformat()

        used_pins: list[ConnectorInputPin] = []
        pin_shas: dict[str, str] = {}
        for key, pin in sorted(pins.items()):
            sha, _ = verify_input_pin(pin)
            pin_shas[key] = sha
            used_pins.append(pin)

        con = _connect_duckdb(ctx.scratch_dir / "duckdb-tmp")
        try:
            _register_parquet_safe(con, "base_orgs", orgs_path)
            _register_parquet_safe(con, "base_ids", ids_path)
            if labels_path is not None and labels_path.exists():
                _register_parquet_safe(con, "base_labels", labels_path)
            else:
                con.execute(
                    "CREATE TEMP VIEW base_labels AS "
                    "SELECT NULL::VARCHAR AS entity_kind, NULL::VARCHAR AS entity_id, "
                    "NULL::VARCHAR AS label_kind, NULL::VARCHAR AS label WHERE FALSE"
                )
            if redirects_path is not None and redirects_path.exists():
                _register_parquet_safe(con, "base_redirects", redirects_path)
            else:
                con.execute(
                    "CREATE TEMP VIEW base_redirects AS "
                    "SELECT NULL::VARCHAR AS superseded_id, NULL::VARCHAR AS entity_kind, "
                    "NULL::VARCHAR AS current_id WHERE FALSE"
                )
            if people_path is not None and people_path.exists():
                _register_parquet_safe(con, "base_people", people_path)
            else:
                con.execute(
                    "CREATE TEMP VIEW base_people AS "
                    "SELECT NULL::VARCHAR AS person_id, NULL::VARCHAR AS status, "
                    "NULL::VARCHAR AS audience WHERE FALSE"
                )

            base_orgs_cols = {
                r[0] for r in con.execute("DESCRIBE base_orgs").fetchall()
            }
            base_ids_cols = {r[0] for r in con.execute("DESCRIBE base_ids").fetchall()}
            org_kind_expr = (
                "coalesce(o.org_kind::VARCHAR, '')"
                if "org_kind" in base_orgs_cols
                else "''"
            )
            id_aud_expr = (
                "coalesce(i.audience::VARCHAR, o.audience::VARCHAR)"
                if "audience" in base_ids_cols
                else "o.audience::VARCHAR"
            )
            vf_expr = (
                f"(i.valid_from IS NULL OR i.valid_from <= CAST('{as_of_iso}' AS DATE))"
                if "valid_from" in base_ids_cols
                else "TRUE"
            )
            vt_expr = (
                f"(i.valid_through IS NULL OR i.valid_through >= CAST('{as_of_iso}' AS DATE))"
                if "valid_through" in base_ids_cols
                else "TRUE"
            )

            # Redirect-aware base org state mirroring sec_s16._load_base_civic_state!
            base_sec_orgs: dict[
                str, tuple[str, str, str, str, str]
            ] = {}  # active publishable cik -> (org_id, anchor_sys, anchor_id, norm_name, state)
            base_lei_orgs: dict[str, tuple[str, str, str, str, str]] = {}
            base_crd_orgs: dict[str, tuple[str, str, str, str, str]] = {}
            existing_sec_org_ciks: set[str] = set()
            existing_lei_all: set[str] = set()
            base_org_ciks: dict[str, set[str]] = defaultdict(set)
            base_org_leis: dict[str, set[str]] = defaultdict(set)
            base_org_id_by_anchor: dict[tuple[str, str], str] = {}
            known_trust_org_ciks: set[str] = set()
            known_nonpub_sec_org_ciks: set[str] = set()
            base_existing_labels: dict[str, set[str]] = defaultdict(set)

            org_rows = con.execute(
                f"""
                WITH prim AS (
                    SELECT org_id, source_system, source_identifier
                    FROM base_ids
                    WHERE entity_kind = 'organization' AND is_primary = TRUE
                    QUALIFY COUNT(*) OVER (PARTITION BY org_id) = 1
                )
                SELECT
                    i.source_system,
                    i.source_identifier,
                    COALESCE(r.current_id, i.org_id) AS org_id,
                    p.source_system AS anchor_sys,
                    p.source_identifier AS anchor_id,
                    o.canonical_name,
                    upper(trim(coalesce(o.state, ''))) AS state,
                    {org_kind_expr} AS org_kind,
                    o.status,
                    o.audience AS org_audience,
                    {id_aud_expr} AS id_audience,
                    ({vf_expr} AND {vt_expr}) AS is_current_id
                FROM base_ids AS i
                LEFT JOIN base_redirects AS r ON r.superseded_id = i.org_id
                JOIN base_orgs AS o ON o.org_id = COALESCE(r.current_id, i.org_id)
                LEFT JOIN prim AS p ON p.org_id = o.org_id
                WHERE i.entity_kind = 'organization'
                  AND i.source_system IN ('sec', 'lei', 'sec_crd')
                """
            ).fetchall()
            scoped_base_org_ids: set[str] = set()
            for (
                sys_name,
                ident,
                org_id,
                anchor_sys,
                anchor_id,
                cname,
                state,
                org_kind,
                status,
                org_aud,
                id_aud,
                is_curr,
            ) in org_rows:
                scoped_base_org_ids.add(org_id)
                if anchor_sys and anchor_id:
                    base_org_id_by_anchor[(anchor_sys, anchor_id)] = org_id
                norm_c = normalize_name(cname or "")
                base_existing_labels[org_id].add(norm_c)
                if sys_name == "sec":
                    existing_sec_org_ciks.add(ident)
                    base_org_ciks[org_id].add(ident)
                    if org_kind == KIND_TRUST:
                        known_trust_org_ciks.add(ident)
                        known_nonpub_sec_org_ciks.add(ident)
                        continue
                    if not (
                        status == "active"
                        and org_aud == PUBLISHABLE
                        and id_aud == PUBLISHABLE
                        and is_curr
                    ):
                        known_nonpub_sec_org_ciks.add(ident)
                        continue
                elif sys_name == "lei":
                    existing_lei_all.add(ident)
                    base_org_leis[org_id].add(ident)
                if (
                    status == "active"
                    and org_aud == PUBLISHABLE
                    and id_aud == PUBLISHABLE
                    and is_curr
                    and anchor_sys
                    and anchor_id
                ):
                    entry = (org_id, anchor_sys, anchor_id, norm_c, state)
                    if sys_name == "sec":
                        base_sec_orgs[ident] = entry
                    elif sys_name == "lei":
                        base_lei_orgs[ident] = entry
                    elif sys_name == "sec_crd":
                        base_crd_orgs[ident] = entry

            # P0-1: Semi-join base_labels strictly to scoped SEC/LEI/CRD org_ids (zero full-table fetchall!).
            if scoped_base_org_ids:
                con.register(
                    "scoped_sec_org_ids",
                    pa.table(
                        {"org_id": pa.array(sorted(scoped_base_org_ids), type=pa.string())}
                    ),
                )
                for org_id, lbl in con.execute(
                    """
                    SELECT entity_id, label
                    FROM base_labels
                    WHERE entity_kind = 'organization'
                      AND entity_id IN (SELECT org_id FROM scoped_sec_org_ids)
                    """
                ).fetchall():
                    if org_id and lbl:
                        base_existing_labels[org_id].add(normalize_name(lbl))

            # Redirect-aware base sec_person state mirroring sec_s16._load_base_civic_state!
            existing_sec_person_ciks: set[str] = set()
            quarantined_sec_person_ciks: set[str] = set()
            if "person_id" in base_ids_cols:
                person_rows = con.execute(
                    f"""
                    SELECT
                        i.source_identifier AS cik,
                        p.status,
                        p.audience AS person_audience,
                        ({vf_expr} AND {vt_expr}) AS is_current_id
                    FROM base_ids AS i
                    LEFT JOIN base_redirects AS r ON r.superseded_id = i.person_id
                    LEFT JOIN base_people AS p ON p.person_id = COALESCE(r.current_id, i.person_id)
                    WHERE i.entity_kind = 'person' AND i.source_system = 'sec_person'
                    """
                ).fetchall()
                for p_cik, p_status, p_aud, p_curr in person_rows:
                    existing_sec_person_ciks.add(p_cik)
                    if (
                        p_status not in ("active", None)
                        or p_aud not in (PUBLISHABLE, None)
                        or not p_curr
                    ):
                        quarantined_sec_person_ciks.add(p_cik)

            entity_obs_rows: list[dict[str, Any]] = []
            id_claim_rows: list[dict[str, Any]] = []
            rel_claim_rows: list[dict[str, Any]] = []
            label_claim_rows: list[dict[str, Any]] = []
            jq_rows: list[dict[str, Any]] = []

            seen_obs_anchors: set[tuple[str, str, str]] = set()
            seen_id_claims: set[tuple[str, str, str, str, str]] = set()
            seen_labels: set[tuple[str, str, str, str, str]] = set()

            # P0-2: Keep relationship endpoints strictly in SEC/LEI signature systems (NEVER sam/fdic_cert/ror!).
            crd_rel_endpoint_map: dict[str, tuple[str, str, str]] = {
                crd: ("sec_crd", crd, PUBLISHABLE) for crd in base_crd_orgs
            }

            def _add_obs(
                *,
                entity_kind: str,
                anchor_system: str,
                anchor_identifier: str,
                canonical_name: str,
                role_or_kind: str,
                state: str | None,
                country: str | None,
                audience: str,
                mint_tier: str,
                source_sha256: str,
                evidence_locator: str,
            ) -> None:
                key = (entity_kind, anchor_system, anchor_identifier)
                if key in seen_obs_anchors:
                    return
                seen_obs_anchors.add(key)
                entity_obs_rows.append(
                    {
                        "obs_key": f"{entity_kind}:{anchor_system}:{anchor_identifier}",
                        "entity_kind": entity_kind,
                        "anchor_system": anchor_system,
                        "anchor_identifier": anchor_identifier,
                        "canonical_name": canonical_name.strip(),
                        "normalized_name": normalize_name(canonical_name),
                        "role_or_kind": role_or_kind,
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": (state or "").strip().upper() or None,
                        "country": (country or "").strip().upper() or None,
                        "birth_year": None,
                        "status": "active",
                        "audience": audience,
                        "mint_tier": mint_tier,
                        "source_sha256": source_sha256,
                        "evidence_locator": evidence_locator,
                    }
                )

            def _add_id_claim(
                *,
                entity_kind: str,
                anchor_system: str,
                anchor_identifier: str,
                source_system: str,
                source_identifier: str,
                is_primary: bool,
                audience: str,
                evidence_grade: str,
                source_sha256: str,
                evidence_locator: str,
            ) -> None:
                key = (
                    entity_kind,
                    anchor_system,
                    anchor_identifier,
                    source_system,
                    source_identifier,
                )
                if key in seen_id_claims:
                    return
                seen_id_claims.add(key)
                id_claim_rows.append(
                    {
                        "entity_kind": entity_kind,
                        "anchor_system": anchor_system,
                        "anchor_identifier": anchor_identifier,
                        "source_system": source_system,
                        "source_identifier": source_identifier,
                        "is_primary": is_primary,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": audience,
                        "evidence_grade": evidence_grade,
                        "method_version": SEC_CAPITAL_METHOD_VERSION,
                        "source_sha256": source_sha256,
                        "evidence_locator": evidence_locator,
                    }
                )

            def _add_label(
                *,
                entity_kind: str,
                anchor_system: str,
                anchor_identifier: str,
                label_kind: str,
                label: str,
                tenure: int,
                valid_from: date | None,
                valid_through: date | None,
                source_sha256: str,
            ) -> None:
                clean = label.strip()
                if not clean:
                    return
                key = (entity_kind, anchor_system, anchor_identifier, label_kind, clean)
                if key in seen_labels:
                    return
                seen_labels.add(key)
                label_claim_rows.append(
                    {
                        "entity_kind": entity_kind,
                        "anchor_system": anchor_system,
                        "anchor_identifier": anchor_identifier,
                        "label_kind": label_kind,
                        "label": clean,
                        "tenure": tenure,
                        "valid_from": valid_from,
                        "valid_through": valid_through,
                        "source_sha256": source_sha256,
                    }
                )

            def _add_queue_hold(
                *,
                entity_kind: str,
                mention_system: str,
                mention_id: str,
                rationale: str,
                category: str,
                reason: str,
                locator: str,
                ruling: str,
                source_sha256: str,
            ) -> None:
                jq_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": entity_kind,
                        "left_source_system": mention_system,
                        "left_source_identifier": mention_id,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "hold",
                        "evidence_grade": None,
                        "method_version": SEC_CAPITAL_METHOD_VERSION,
                        "actor": SEC_CAPITAL_ACTOR,
                        "created_at": created_at,
                        "retracted_at": None,
                        "rationale_or_detail": rationale,
                        "audience": INTERNAL,
                        "category": category,
                        "reason": reason,
                        "locator": locator,
                        "disposition": "held",
                        "ruling": ruling,
                        "source_sha256": source_sha256,
                    }
                )

            # Build exact corporate-name lookup maps across active publishable base SEC / CRD / LEI orgs
            # for unambiguous corporate resolution (strictly excluding trusts & generic names).
            pub_org_by_ckey: dict[str, dict[str, list[tuple[str, str]]]] = {
                "sec": defaultdict(list),
                "sec_crd": defaultdict(list),
                "lei": defaultdict(list),
            }
            for sys_key, mapping in (
                ("sec", base_sec_orgs),
                ("sec_crd", base_crd_orgs),
                ("lei", base_lei_orgs),
            ):
                for ident, (org_id, _asys, _aid, norm_c, _st) in mapping.items():
                    for lbl_norm in {norm_c, *base_existing_labels.get(org_id, set())}:
                        ckey = corp_match_key(lbl_norm)
                        if ckey:
                            pub_org_by_ckey[sys_key][ckey].append((org_id, ident))

            # P0-1 & P0-4: Collect candidate LEIs from ADV firms + N-CEN + Schedule A/B FIRST (~6K LEIs)
            # and SEMI JOIN against in_gleif_lei2 / in_gleif_rr in DuckDB SQL BEFORE .fetchall()!
            cand_leis_set: set[str] = set()
            for pin_key, col_names in (
                ("sec_adv_firms", ("lei",)),
                ("sec_dera_ncen_funds", ("provider_lei",)),
                ("sec_adv_schedule_a", ("owner_lei",)),
                ("sec_adv_schedule_b", ("owner_lei",)),
            ):
                if pin_key not in pins:
                    continue
                vname = f"_lei_scan_{pin_key}"
                _register_parquet_safe(con, vname, pins[pin_key].path)
                vcols = {
                    str(r[0]).lower(): str(r[0])
                    for r in con.execute(f"DESCRIBE {vname}").fetchall()
                }
                for cn in col_names:
                    if cn in vcols:
                        for (lv,) in con.execute(
                            f"SELECT DISTINCT UPPER(TRIM(CAST({vcols[cn]} AS VARCHAR))) "
                            f"FROM {vname} WHERE {vcols[cn]} IS NOT NULL"
                        ).fetchall():
                            s_lv = str(lv or "")
                            if _is_valid_iso17442_lei(s_lv):
                                cand_leis_set.add(s_lv)

            con.register(
                "sec_cand_leis",
                pa.table({"lei": pa.array(sorted(cand_leis_set), type=pa.string())}),
            )

            # Optional live GLEIF LEI-2 & RR pins (semi-joined strictly to sec_cand_leis!).
            # P0-4: Strictly ACTIVE + ISSUED + non-FUND LEIs (exclude LAPSED & entity_category='FUND'!).
            live_gleif_leis: dict[str, tuple[str, str, str]] = {}  # lei -> (legal_name, country, reg_status)
            gleif_lei2_sha = ""
            gleif_lei2_key = next(
                (k for k in ("gleif_lei2", "gleif_lei_entities") if k in pins),
                None,
            )
            if gleif_lei2_key is not None and cand_leis_set:
                gleif_lei2_sha = pin_shas[gleif_lei2_key]
                _register_parquet_safe(con, "in_gleif_lei2", pins[gleif_lei2_key].path)
                g_cols = {
                    str(r[0]).lower(): str(r[0])
                    for r in con.execute("DESCRIBE in_gleif_lei2").fetchall()
                }
                if "lei" in g_cols and "legal_name" in g_cols:
                    ctry_col = (
                        g_cols["hq_country"]
                        if "hq_country" in g_cols
                        else (
                            g_cols["legal_jurisdiction"]
                            if "legal_jurisdiction" in g_cols
                            else "NULL::VARCHAR"
                        )
                    )
                    rstat_col = (
                        g_cols["registration_status"]
                        if "registration_status" in g_cols
                        else "NULL::VARCHAR"
                    )
                    estat_col = (
                        g_cols["entity_status"]
                        if "entity_status" in g_cols
                        else "NULL::VARCHAR"
                    )
                    ecat_col = (
                        g_cols["entity_category"]
                        if "entity_category" in g_cols
                        else "NULL::VARCHAR"
                    )
                    ra_ent_col = (
                        g_cols["registration_authority_entity_id"]
                        if "registration_authority_entity_id" in g_cols
                        else "NULL::VARCHAR"
                    )
                    has_rstat = "registration_status" in g_cols
                    has_estat = "entity_status" in g_cols
                    for g_lei, g_name, g_ctry, g_rstat, g_estat, g_cat, g_ra_ent in con.execute(
                        f"""
                        SELECT
                            UPPER(TRIM(CAST({g_cols['lei']} AS VARCHAR))),
                            TRIM(CAST({g_cols['legal_name']} AS VARCHAR)),
                            UPPER(TRIM(COALESCE(CAST({ctry_col} AS VARCHAR), ''))),
                            UPPER(TRIM(COALESCE(CAST({rstat_col} AS VARCHAR), ''))),
                            UPPER(TRIM(COALESCE(CAST({estat_col} AS VARCHAR), ''))),
                            UPPER(TRIM(COALESCE(CAST({ecat_col} AS VARCHAR), ''))),
                            TRIM(COALESCE(CAST({ra_ent_col} AS VARCHAR), ''))
                        FROM in_gleif_lei2
                        WHERE {g_cols['lei']} IS NOT NULL
                          AND {g_cols['legal_name']} IS NOT NULL
                          AND UPPER(TRIM(CAST({g_cols['lei']} AS VARCHAR))) IN (SELECT lei FROM sec_cand_leis)
                        """
                    ).fetchall():
                        clean_g_name = re.sub(
                            r"\s+",
                            " ",
                            re.sub(r"[\x00-\x1f\x7f]+", " ", str(g_name).replace("\xa0", " ")),
                        ).strip()
                        if not _is_valid_iso17442_lei(str(g_lei)) or not clean_g_name:
                            continue
                        if has_rstat and str(g_rstat) != "ISSUED":
                            continue
                        if has_estat and str(g_estat) != "ACTIVE":
                            continue
                        if str(g_cat) == "FUND":
                            continue
                        if g_ra_ent and re.fullmatch(r"^(?:S[0-9]{9}|805-[0-9]{10})$", str(g_ra_ent)):
                            continue
                        ctry = str(g_ctry)[:2] if len(str(g_ctry)) >= 2 else ""
                        live_gleif_leis[str(g_lei)] = (clean_g_name, ctry, str(g_rstat))

            gleif_rr_leis: set[str] = set()
            gleif_rr_key = next(
                (k for k in ("gleif_rr", "gleif_relationships") if k in pins),
                None,
            )
            if gleif_rr_key is not None and cand_leis_set:
                _register_parquet_safe(con, "in_gleif_rr", pins[gleif_rr_key].path)
                rr_cols = {
                    str(r[0]).lower(): str(r[0])
                    for r in con.execute("DESCRIBE in_gleif_rr").fetchall()
                }
                rr_filters: list[str] = []
                if "relationship_type" in rr_cols:
                    rr_filters.append(
                        f"UPPER(TRIM(CAST({rr_cols['relationship_type']} AS VARCHAR))) "
                        "IN ('IS_DIRECTLY_CONSOLIDATED_BY', 'IS_ULTIMATELY_CONSOLIDATED_BY')"
                    )
                if "relationship_status" in rr_cols:
                    rr_filters.append(
                        f"UPPER(TRIM(CAST({rr_cols['relationship_status']} AS VARCHAR))) = 'ACTIVE'"
                    )
                rr_where_extra = (
                    (" AND " + " AND ".join(rr_filters)) if rr_filters else ""
                )
                for col_key in ("child_lei", "parent_lei", "start_node_lei", "end_node_lei"):
                    if col_key in rr_cols:
                        for (rr_l,) in con.execute(
                            f"SELECT DISTINCT UPPER(TRIM(CAST({rr_cols[col_key]} AS VARCHAR))) "
                            f"FROM in_gleif_rr "
                            f"WHERE {rr_cols[col_key]} IS NOT NULL "
                            f"AND UPPER(TRIM(CAST({rr_cols[col_key]} AS VARCHAR))) IN (SELECT lei FROM sec_cand_leis)"
                            f"{rr_where_extra}"
                        ).fetchall():
                            if _LEI_RE.fullmatch(str(rr_l)):
                                gleif_rr_leis.add(str(rr_l))

            tier2_mode = ctx.allow_tier2_mint and self.mint_tier == "hybrid"
            adv_owner_t2_enabled = self._adv_owner_tier2_enabled(ctx)
            allow_multi_adv_file = (
                guards.system_multiplicity("sec_adv_file") == "multiple"
                if "sec_adv_file" in guards.SYSTEM_DEFINITIONS
                else False
            )

            # Track net-new CIKs & LEIs claimed/minted within this connector run AND per-entity
            # once_per_entity guards (P0-4) + person-CIK exclusions (P1-4)!
            adv_claimed_ciks: dict[str, tuple[str, str, str]] = {}  # cik -> (anchor_sys, anchor_id, crd)
            adv_claimed_leis: dict[str, tuple[str, str, str]] = {}  # lei -> (anchor_sys, anchor_id, crd)
            run_org_ciks: dict[tuple[str, str], set[str]] = defaultdict(set)
            run_org_leis: dict[tuple[str, str], set[str]] = defaultdict(set)
            run_sec_pub_ciks: set[str] = set(base_sec_orgs)
            run_sec_all_ciks: set[str] = set(existing_sec_org_ciks)
            run_lei_pub: set[str] = set(base_lei_orgs)
            person_excluded_ciks: frozenset[str] = frozenset(
                existing_sec_person_ciks | set(S8_CONFIRMED_PERSONS)
            )

            def _resolve_pub_corp_by_name(raw_name: str) -> tuple[str, str] | None:
                """Resolve an unambiguous corporate org name against active publishable sec -> sec_crd -> lei."""
                if _is_adv_trust_or_estate(raw_name) or not is_safe_corporate_match_name(
                    _REAL_ESTATE_PHRASE_RE.sub(" ", raw_name)
                ):
                    return None
                ckey = corp_match_key(raw_name)
                if not ckey:
                    return None
                for sys_key in ("sec", "sec_crd", "lei"):
                    hits = pub_org_by_ckey[sys_key].get(ckey, [])
                    if not hits:
                        continue
                    distinct_orgs = {oid for oid, _ in hits}
                    distinct_ids = {sid for _, sid in hits}
                    if len(distinct_orgs) == 1 and len(distinct_ids) == 1:
                        return sys_key, next(iter(distinct_ids))
                    # Ambiguous within this authoritative tier -> do NOT fall through!
                    return None
                return None

            # ==============================================================
            # 1) SEC FOIA ADV Firms + Schedule A & Schedule B
            # ==============================================================
            if "sec_adv_firms" in pins:
                firms_sha = pin_shas["sec_adv_firms"]
                _register_parquet_safe(con, "in_adv_firms", pins["sec_adv_firms"].path)
                adv_firm_rows = (
                    con.execute("SELECT * FROM in_adv_firms")
                    .to_arrow_table()
                    .to_pylist()
                )
                # Pre-group rows by CRD to cleanly support multi-valued sec_adv_file (801-/802-)
                # and verify 1:1 uniqueness of net-new ADV firm CIKs & LEIs before emitting id_claims!
                firms_by_crd: dict[str, list[dict[str, Any]]] = defaultdict(list)
                cik_to_crds: dict[str, set[str]] = defaultdict(set)
                lei_to_crds: dict[str, set[str]] = defaultdict(set)
                for row in adv_firm_rows:
                    crd = str(row.get("crd_number") or "").strip()
                    if not _CRD_RE.fullmatch(crd):
                        continue
                    legal_name = str(row.get("legal_name") or "").strip()
                    if not legal_name:
                        continue
                    firms_by_crd[crd].append(row)
                    cik_v = str(row.get("cik") or "").strip()
                    if _CIK_RE.fullmatch(cik_v):
                        cik_to_crds[cik_v].add(crd)
                    lei_v = str(row.get("lei") or "").strip().upper()
                    if _is_valid_iso17442_lei(lei_v):
                        lei_to_crds[lei_v].add(crd)

                for crd in sorted(firms_by_crd):
                    crd_rows = firms_by_crd[crd]
                    # Prefer RIA (801-) row as canonical metadata representative if firm has multiple rows.
                    crd_rows.sort(
                        key=lambda r: (
                            0
                            if str(r.get("adv_file_number") or "").strip().startswith("801-")
                            else 1,
                            str(r.get("adv_file_number") or "").strip(),
                            str(r.get("legal_name") or "").strip(),
                        )
                    )
                    rep = crd_rows[0]
                    legal_name = str(rep.get("legal_name") or "").strip()
                    norm_adv = normalize_name(legal_name)
                    adv_ckey = corp_match_key(legal_name)
                    state = str(rep.get("state") or "").strip().upper()
                    country = str(rep.get("country") or "").strip().upper() or "US"

                    adv_files = sorted(
                        {
                            str(r.get("adv_file_number") or "").strip()
                            for r in crd_rows
                            if _ADV_FILE_RE.fullmatch(str(r.get("adv_file_number") or "").strip())
                        },
                        key=lambda af: (0 if af.startswith("801-") else 1, af),
                    )
                    if adv_files and not allow_multi_adv_file:
                        adv_files = adv_files[:1]

                    valid_ciks = sorted(
                        {
                            str(r.get("cik") or "").strip()
                            for r in crd_rows
                            if _CIK_RE.fullmatch(str(r.get("cik") or "").strip())
                        }
                    )
                    valid_leis = sorted(
                        {
                            str(r.get("lei") or "").strip().upper()
                            for r in crd_rows
                            if _is_valid_iso17442_lei(str(r.get("lei") or "").strip().upper())
                        }
                    )
                    cik_val = valid_ciks[0] if len(valid_ciks) == 1 else ""
                    lei_val = valid_leis[0] if len(valid_leis) == 1 else ""

                    loc = (
                        f"spicy-regs:sec_adv_firms@sha256:{firms_sha}#"
                        + _compact_json({"crd_number": crd})
                    )

                    # Corroborate onto existing active publishable SEC CIK or LEI org ONLY when
                    # Item 1.D/1.N matches AND normalized name + state agree!
                    matched_base: tuple[str, str, str, str, str] | None = None
                    matched_rel_endpoint: tuple[str, str, str] | None = None
                    for cand_sys, cand_id, cand in (
                        (
                            "sec",
                            cik_val,
                            base_sec_orgs.get(cik_val)
                            if _CIK_RE.fullmatch(cik_val)
                            else None,
                        ),
                        (
                            "lei",
                            lei_val,
                            base_lei_orgs.get(lei_val)
                            if _LEI_RE.fullmatch(lei_val)
                            else None,
                        ),
                    ):
                        if cand is None:
                            continue
                        b_org_id, b_anchor_sys, b_anchor_id, b_norm, b_state = cand
                        name_agrees = (
                            norm_adv == b_norm
                            or norm_adv in base_existing_labels.get(b_org_id, set())
                        )
                        state_agrees = not state or not b_state or state == b_state
                        if name_agrees and state_agrees:
                            matched_base = cand
                            # P0-2: Relationship endpoint stays in signature-allowed sec/lei/sec_crd (NEVER sam/fdic_cert!)
                            matched_rel_endpoint = (cand_sys, cand_id, PUBLISHABLE)
                            break
                        else:
                            # P2-3: Include candidate system & identifier in mention_id so cik+lei holds stay distinct!
                            _add_queue_hold(
                                entity_kind="organization",
                                mention_system="org_mention",
                                mention_id=_mention(
                                    "sec-adv-corrob",
                                    f"{crd}|{cand_sys}|{cand_id}|{b_anchor_sys}|{b_anchor_id}",
                                ),
                                rationale=f"ADV CRD {crd} ({legal_name}, {state}) disagreed with base anchor {b_anchor_sys}:{b_anchor_id}",
                                category="sec-capital-uncorroborated-held",
                                reason="ADV Item 1.D/1.N identifier failed name+state corroboration",
                                locator=loc,
                                ruling=RULING_CORROBORATION_HELD,
                                source_sha256=firms_sha,
                            )

                    if matched_base is not None and matched_rel_endpoint is not None:
                        _org_id, anchor_sys, anchor_id, _, _ = matched_base
                        crd_rel_endpoint_map[crd] = matched_rel_endpoint
                        _add_id_claim(
                            entity_kind="organization",
                            anchor_system=anchor_sys,
                            anchor_identifier=anchor_id,
                            source_system="sec_crd",
                            source_identifier=crd,
                            is_primary=False,
                            audience=PUBLISHABLE,
                            evidence_grade="E1",
                            source_sha256=firms_sha,
                            evidence_locator=loc,
                        )
                        for adv_file in adv_files:
                            _add_id_claim(
                                entity_kind="organization",
                                anchor_system=anchor_sys,
                                anchor_identifier=anchor_id,
                                source_system="sec_adv_file",
                                source_identifier=adv_file,
                                is_primary=False,
                                audience=PUBLISHABLE,
                                evidence_grade="E1",
                                source_sha256=firms_sha,
                                evidence_locator=loc,
                            )
                        target_anchor_sys, target_anchor_id = anchor_sys, anchor_id
                    else:
                        crd_rel_endpoint_map[crd] = ("sec_crd", crd, PUBLISHABLE)
                        if crd not in base_crd_orgs:
                            _add_obs(
                                entity_kind="organization",
                                anchor_system="sec_crd",
                                anchor_identifier=crd,
                                canonical_name=legal_name,
                                role_or_kind="investment_adviser",
                                state=state or None,
                                country=country,
                                audience=PUBLISHABLE,
                                mint_tier="tier1_minted",
                                source_sha256=firms_sha,
                                evidence_locator=loc,
                            )
                            if adv_ckey:
                                pub_org_by_ckey["sec_crd"][adv_ckey].append(
                                    (f"run:sec_crd:{crd}", crd)
                                )
                        for adv_file in adv_files:
                            _add_id_claim(
                                entity_kind="organization",
                                anchor_system="sec_crd",
                                anchor_identifier=crd,
                                source_system="sec_adv_file",
                                source_identifier=adv_file,
                                is_primary=False,
                                audience=PUBLISHABLE,
                                evidence_grade="E1",
                                source_sha256=firms_sha,
                                evidence_locator=loc,
                            )
                        for r_item in crd_rows:
                            dba = str(r_item.get("dba_name") or "").strip()
                            if dba and normalize_name(dba) != norm_adv:
                                _add_label(
                                    entity_kind="organization",
                                    anchor_system="sec_crd",
                                    anchor_identifier=crd,
                                    label_kind="dba",
                                    label=dba,
                                    tenure=0,
                                    valid_from=None,
                                    valid_through=None,
                                    source_sha256=firms_sha,
                                )
                        target_anchor_sys, target_anchor_id = "sec_crd", crd

                    # J0-3 / P0-4 / P1-4: Emit net-new unique ADV firm SEC CIKs & GLEIF-verified LEIs
                    # as secondary id_claims onto this firm's anchor while enforcing once_per_entity
                    # non-collision, person-CIK exclusion, and fail-closed gleif_lei2 corroboration!
                    target_key = (target_anchor_sys, target_anchor_id)
                    target_base_oid = base_org_id_by_anchor.get(target_key)
                    existing_target_ciks = (
                        base_org_ciks.get(target_base_oid, set())
                        if target_base_oid is not None
                        else set()
                    ) | run_org_ciks[target_key]
                    existing_target_leis = (
                        base_org_leis.get(target_base_oid, set())
                        if target_base_oid is not None
                        else set()
                    ) | run_org_leis[target_key]

                    if (
                        cik_val
                        and len(cik_to_crds.get(cik_val, set())) == 1
                        and cik_val not in existing_sec_org_ciks
                        and cik_val not in person_excluded_ciks
                        and cik_val not in known_nonpub_sec_org_ciks
                        and cik_val not in known_trust_org_ciks
                        and not (existing_target_ciks - {cik_val})
                        and not (
                            target_anchor_sys == "sec" and target_anchor_id == cik_val
                        )
                    ):
                        _add_id_claim(
                            entity_kind="organization",
                            anchor_system=target_anchor_sys,
                            anchor_identifier=target_anchor_id,
                            source_system="sec",
                            source_identifier=cik_val,
                            is_primary=False,
                            audience=PUBLISHABLE,
                            evidence_grade="E2",
                            source_sha256=firms_sha,
                            evidence_locator=loc,
                        )
                        adv_claimed_ciks[cik_val] = (
                            target_anchor_sys,
                            target_anchor_id,
                            crd,
                        )
                        run_org_ciks[target_key].add(cik_val)
                        run_sec_pub_ciks.add(cik_val)
                        run_sec_all_ciks.add(cik_val)

                    # P0-4: Fail CLOSED when gleif_lei2 pin is absent; require exact corp_match_key
                    # against active ISSUED non-FUND GLEIF legal_name + zero once_per_entity conflict!
                    if (
                        lei_val
                        and gleif_lei2_key is not None
                        and len(lei_to_crds.get(lei_val, set())) == 1
                        and lei_val not in existing_lei_all
                        and lei_val not in gleif_rr_leis
                        and not (existing_target_leis - {lei_val})
                        and not (
                            target_anchor_sys == "lei" and target_anchor_id == lei_val
                        )
                    ):
                        g_info = live_gleif_leis.get(lei_val)
                        if (
                            g_info is not None
                            and adv_ckey
                            and corp_match_key(g_info[0]) == adv_ckey
                        ):
                            _add_id_claim(
                                entity_kind="organization",
                                anchor_system=target_anchor_sys,
                                anchor_identifier=target_anchor_id,
                                source_system="lei",
                                source_identifier=lei_val,
                                is_primary=False,
                                audience=PUBLISHABLE,
                                evidence_grade="E2",
                                source_sha256=firms_sha,
                                evidence_locator=loc,
                            )
                            adv_claimed_leis[lei_val] = (
                                target_anchor_sys,
                                target_anchor_id,
                                crd,
                            )
                            run_org_leis[target_key].add(lei_val)
                            run_lei_pub.add(lei_val)

            adv_raw_rels: list[dict[str, Any]] = []
            for pin_key, sched_letter, rel_type in (
                ("sec_adv_schedule_a", "A", "sec_adv_direct_owner_of"),
                ("sec_adv_schedule_b", "B", "sec_adv_indirect_owner_of"),
            ):
                if pin_key not in pins:
                    continue
                sha = pin_shas[pin_key]
                view = f"in_{pin_key}"
                _register_parquet_safe(con, view, pins[pin_key].path)
                for row in (
                    con.execute(f"SELECT * FROM {view}").to_arrow_table().to_pylist()
                ):
                    crd = str(row.get("crd_number") or "").strip()
                    owner_type = str(row.get("owner_type_code") or "").strip().upper()
                    if not _CRD_RE.fullmatch(crd):
                        continue
                    rec_hash = (
                        str(row.get("owner_record_sha256") or "")
                        or sha256(
                            f"{crd}|{sched_letter}|{row.get('source_locator_json', '')}".encode()
                        ).hexdigest()
                    )
                    loc = (
                        f"spicy-regs:sec_adv_schedule_ab@sha256:{sha}#"
                        + _compact_json(
                            {
                                "crd_number": crd,
                                "owner_record_sha256": rec_hash[:16],
                                "schedule": sched_letter,
                            }
                        )
                    )

                    # HARD PRIVACY WALL: DE/FE/I = 'I' NEVER mints as publishable person or rel_claim!
                    if owner_type == "I" or row.get("is_natural_person") is True:
                        _add_queue_hold(
                            entity_kind="person",
                            mention_system="person_mention",
                            mention_id=_mention(
                                "sec-adv-indiv", f"{crd}|{sched_letter}|{rec_hash}"
                            ),
                            rationale=(
                                f"SEC ADV Schedule {sched_letter} natural-person owner (DE/FE/I=I) of CRD {crd} "
                                "withheld under guard:sec-adv-individuals-internal"
                            ),
                            category="sec-adv-individual-owner-held",
                            reason="Natural-person ADV Schedule A/B owners never mint into publishable people",
                            locator=loc,
                            ruling=RULING_ADV_INDIVIDUAL_HELD,
                            source_sha256=sha,
                        )
                        continue

                    if owner_type not in {"DE", "FE"}:
                        continue
                    owner_org_name = str(row.get("owner_org_name") or "").strip()
                    if not owner_org_name:
                        continue
                    title_or_status = str(row.get("title_or_status") or "").strip()
                    target = crd_rel_endpoint_map.get(crd)
                    if target is None:
                        continue
                    obj_sys, obj_id, obj_aud = target

                    owner_crd = str(row.get("owner_crd_number") or "").strip()
                    owner_lei = str(row.get("owner_lei") or "").strip().upper()
                    # Resolve known publishable base corporations BEFORE applying the uncorroborated
                    # disguised-individual hold so bare well-known corporate names (`GOLDMAN SACHS`,
                    # `MORGAN STANLEY`, `BERKSHIRE HATHAWAY`, `WELLS FARGO`) resolve cleanly while
                    # disclaimers and `LAST, FIRST` comma-persons remain strictly quarantined.
                    matched_corp = (
                        _resolve_pub_corp_by_name(owner_org_name)
                        if (
                            not _ADV_DISCLAIMER_RE.search(owner_org_name)
                            and not (title_or_status and _ADV_DISCLAIMER_RE.search(title_or_status))
                            and not _is_adv_comma_person(owner_org_name)
                        )
                        else None
                    )
                    has_verified_inst_id = bool(
                        (owner_crd and owner_crd in crd_rel_endpoint_map)
                        or (owner_lei and owner_lei in run_lei_pub)
                        or (matched_corp is not None)
                    )
                    # Fail-closed P0-1 privacy screen: reject mis-coded DE/FE natural persons &
                    # confidentiality disclaimers before minting ANY org entity or relationship!
                    if (
                        not has_verified_inst_id
                        and not _is_adv_trust_or_estate(owner_org_name)
                        and _is_adv_disguised_individual_or_disclaimer(
                            owner_org_name, title_or_status=title_or_status
                        )
                    ):
                        _add_queue_hold(
                            entity_kind="person",
                            mention_system="person_mention",
                            mention_id=_mention(
                                "sec-adv-indiv", f"{crd}|{sched_letter}|{rec_hash}"
                            ),
                            rationale=(
                                f"SEC ADV Schedule {sched_letter} DE/FE owner of CRD {crd} "
                                "matched natural-person/disclaimer privacy screen; withheld under guard:sec-adv-individuals-internal"
                            ),
                            category="sec-adv-individual-owner-held",
                            reason="Disguised natural-person or disclaimer ADV Schedule A/B DE/FE row withheld internal",
                            locator=loc,
                            ruling=RULING_ADV_INDIVIDUAL_HELD,
                            source_sha256=sha,
                        )
                        continue

                    if owner_crd and owner_crd in crd_rel_endpoint_map:
                        subj_sys, subj_id, subj_aud = crd_rel_endpoint_map[owner_crd]
                        subj_mention = None
                        assertion_basis = "publisher_stated"
                        edge_aud = (
                            PUBLISHABLE
                            if (subj_aud == PUBLISHABLE and obj_aud == PUBLISHABLE)
                            else INTERNAL
                        )
                    elif owner_lei and owner_lei in run_lei_pub:
                        subj_sys, subj_id = "lei", owner_lei
                        subj_mention = None
                        assertion_basis = "publisher_stated"
                        edge_aud = PUBLISHABLE if obj_aud == PUBLISHABLE else INTERNAL
                    elif matched_corp is not None:
                        subj_sys, subj_id = matched_corp
                        subj_mention = None
                        assertion_basis = "publisher_stated"
                        edge_aud = PUBLISHABLE if obj_aud == PUBLISHABLE else INTERNAL
                    elif adv_owner_t2_enabled:
                        # J0-3 / P0-1 / P0-2: Guard against BOTH disguised individuals/estates AND
                        # generic LLC super-nodes!
                        # - Trust/estate/succession/family vehicles -> per-adviser Tier-2 sec_adv_owner
                        #   (`f"{crd}|{owner_type}|{owner_key_src}"`, sec_reporting_trust, internal).
                        # - Confirmed distinctive institutional DE/FE names -> global Tier-2 sec_adv_owner
                        #   keyed with owner_type (`f"{owner_type}|{owner_key_src}"`, publishable).
                        # - Unconfirmed or generic names -> per-adviser org_mention (internal_evidence_only).
                        owner_is_trust = _is_adv_trust_or_estate(owner_org_name)
                        owner_key_src = (
                            corp_match_key(owner_org_name)
                            or normalize_name(owner_org_name)
                        )
                        if owner_is_trust:
                            subj_sys = _ADV_OWNER_SYSTEM
                            subj_id = _mention(
                                "sec-adv-owner", f"{crd}|{owner_type}|{owner_key_src}"
                            )
                            subj_mention = None
                            _add_obs(
                                entity_kind="organization",
                                anchor_system=_ADV_OWNER_SYSTEM,
                                anchor_identifier=subj_id,
                                canonical_name=owner_org_name,
                                role_or_kind=KIND_TRUST,
                                state=None,
                                country="US" if owner_type == "DE" else None,
                                audience=INTERNAL,
                                mint_tier="tier2_ref",
                                source_sha256=sha,
                                evidence_locator=loc,
                            )
                            assertion_basis = "publisher_stated"
                            edge_aud = INTERNAL
                        elif (
                            _is_confirmed_adv_institution_name(owner_org_name)
                            and is_safe_corporate_match_name(
                                _REAL_ESTATE_PHRASE_RE.sub(" ", owner_org_name)
                            )
                        ):
                            subj_sys = _ADV_OWNER_SYSTEM
                            subj_id = _mention(
                                "sec-adv-owner", f"{owner_type}|{owner_key_src}"
                            )
                            subj_mention = None
                            _add_obs(
                                entity_kind="organization",
                                anchor_system=_ADV_OWNER_SYSTEM,
                                anchor_identifier=subj_id,
                                canonical_name=owner_org_name,
                                role_or_kind="sec_adv_owner",
                                state=None,
                                country="US" if owner_type == "DE" else None,
                                audience=PUBLISHABLE,
                                mint_tier="tier2_ref",
                                source_sha256=sha,
                                evidence_locator=loc,
                            )
                            assertion_basis = "publisher_stated"
                            edge_aud = PUBLISHABLE if obj_aud == PUBLISHABLE else INTERNAL
                        else:
                            subj_sys = "org_mention"
                            subj_id = _mention(
                                "sec-adv-owner", f"{crd}|{owner_type}|{owner_key_src}"
                            )
                            subj_mention = owner_org_name
                            assertion_basis = "publisher_stated_name_endpoint"
                            edge_aud = INTERNAL
                    else:
                        subj_sys = "org_mention"
                        subj_id = _mention(
                            "sec-adv-owner", normalize_name(owner_org_name)
                        )
                        subj_mention = owner_org_name
                        assertion_basis = "publisher_stated_name_endpoint"
                        edge_aud = INTERNAL

                    if subj_sys == obj_sys and subj_id == obj_id:
                        continue
                    raw_obs = row.get("observed_at")
                    if raw_obs is None or str(raw_obs).strip() == "":
                        obs_date = ctx.as_of
                    else:
                        obs_date = _parse_date(raw_obs)
                        if obs_date is None:
                            continue
                        # Defense-in-depth (P1-1): snapshot-observed ADV valid_from never exceeds ctx.as_of.
                        obs_date = min(obs_date, ctx.as_of)
                    code_raw = str(row.get("ownership_code_raw") or "").strip()
                    code_range = str(row.get("ownership_range") or "").strip()
                    ctrl = "true" if row.get("control_person") is True else "false"
                    adv_raw_rels.append(
                        {
                            "relationship_type": rel_type,
                            "subject_kind": "organization",
                            "subject_system": subj_sys,
                            "subject_identifier": subj_id,
                            "subject_mention_text": subj_mention,
                            "object_kind": "organization",
                            "object_system": obj_sys,
                            "object_identifier": obj_id,
                            "object_mention_text": None,
                            "valid_from": obs_date,
                            "valid_through": None,
                            "validity_basis": "snapshot",
                            "first_observed_on": obs_date,
                            "last_observed_on": obs_date,
                            "observation_count": 1,
                            "role_detail": f"schedule={sched_letter};owner_type={owner_type};code={code_raw};range={code_range};control={ctrl}",
                            "asserted_by": SEC_ADV_ASSERTER,
                            "method_version": SEC_CAPITAL_METHOD_VERSION,
                            "evidence_locator": loc,
                            "assertion_basis": assertion_basis,
                            "audience": edge_aud,
                            "source_sha256": sha,
                        }
                    )
            if adv_raw_rels:
                # P1-1: Collapse duplicate Schedule A/B rows on the same (relationship_type, subject, object, valid_from)
                rel_claim_rows.extend(
                    _collapse_date_spans(
                        adv_raw_rels,
                        key_fields=(
                            "relationship_type",
                            "subject_system",
                            "subject_identifier",
                            "object_system",
                            "object_identifier",
                            "valid_from",
                        ),
                        max_gap_days=0,
                    )
                )

            # ==============================================================
            # 2) SEC DERA Form 3/4/5 (SUBMISSION + REPORTINGOWNER ONLY)
            # ==============================================================
            if "sec_dera_form345_owners" in pins:
                f345_sha = pin_shas["sec_dera_form345_owners"]
                _register_parquet_safe(
                    con, "in_f345", pins["sec_dera_form345_owners"].path
                )
                f345_cols = {
                    r[0].lower() for r in con.execute("DESCRIBE in_f345").fetchall()
                }
                if bad := sorted(f345_cols & _FORBIDDEN_F345_COLS):
                    raise StatutoryWallViolationError(
                        f"SEC DERA Form 3/4/5 input carries forbidden PII/holdings/trade column(s): {bad}"
                    )

                f345_raw_rels: list[dict[str, Any]] = []
                owner_has_pub_role: set[str] = set()
                owner_names_map: dict[str, set[str]] = defaultdict(set)
                owner_rel_types_map: dict[str, set[str]] = defaultdict(set)

                f345_rows = (
                    con.execute("SELECT * FROM in_f345").to_arrow_table().to_pylist()
                )
                for row in f345_rows:
                    issuer_cik = str(row.get("issuer_cik") or "").strip()
                    owner_cik = str(row.get("owner_cik") or "").strip()
                    raw_name = str(row.get("owner_name") or "").strip()
                    if (
                        not (
                            _CIK_RE.fullmatch(issuer_cik)
                            and _CIK_RE.fullmatch(owner_cik)
                        )
                        or issuer_cik == owner_cik
                    ):
                        continue
                    if issuer_cik not in base_sec_orgs or not raw_name:
                        continue
                    if _parse_date(row.get("filing_date")) is None:
                        continue
                    owner_names_map[owner_cik].add(raw_name)
                    if row.get("is_director") is True:
                        owner_rel_types_map[owner_cik].add("director_of")
                        owner_has_pub_role.add(owner_cik)
                    if row.get("is_officer") is True:
                        owner_rel_types_map[owner_cik].add("officer_of")
                        owner_has_pub_role.add(owner_cik)
                    if row.get("is_ten_percent_owner") is True:
                        owner_rel_types_map[owner_cik].add("ten_percent_owner_of")
                    if row.get("is_other") is True:
                        owner_rel_types_map[owner_cik].add("insider_other_role_of")

                # P0-3: Mirror sec_s16 exact 4-tier classifier with known_trust_org_ciks, non-pub orgs & unknown skip!
                publishable_sec_ciks = set(base_sec_orgs)
                owner_tier: dict[
                    str, tuple[str, str, str, str]
                ] = {}  # cik -> (kind, sys, role_or_kind, aud)
                for owner_cik, raw_names in owner_names_map.items():
                    decision = classify_sec_s16_owner(
                        owner_cik,
                        sorted(raw_names),
                        sorted(owner_rel_types_map[owner_cik]),
                        known_issuer_ciks=publishable_sec_ciks,
                        known_sec_org_ciks=publishable_sec_ciks,
                        known_trust_org_ciks=known_trust_org_ciks,
                    )
                    if decision.tier == "unknown":
                        # P0-3: Fail-closed — unknown-tier owners NEVER mint entity_obs or rel_claim!
                        continue
                    clean_name = decision.canonical_name or max(raw_names)
                    slash_raw = decision.raw_alias
                    if slash_raw is None:
                        _, slash_raw = strip_sec_state_suffix(max(raw_names))

                    if decision.tier == "trust" or owner_cik in known_trust_org_ciks:
                        owner_tier[owner_cik] = (
                            "organization",
                            "sec",
                            KIND_TRUST,
                            INTERNAL,
                        )
                    elif decision.tier == "entity":
                        forced_internal = owner_cik in known_nonpub_sec_org_ciks
                        owner_tier[owner_cik] = (
                            "organization",
                            "sec",
                            KIND_CORP,
                            INTERNAL if forced_internal else PUBLISHABLE,
                        )
                    else:  # decision.tier == "person"
                        is_pub = (
                            owner_cik in owner_has_pub_role
                            and owner_cik not in quarantined_sec_person_ciks
                        )
                        owner_tier[owner_cik] = (
                            "person",
                            "sec_person",
                            "sec_insider",
                            PUBLISHABLE if is_pub else INTERNAL,
                        )

                    ent_kind, sys_name, role_kind, aud = owner_tier[owner_cik]
                    if (
                        sys_name == "sec"
                        and owner_cik not in run_sec_all_ciks
                    ) or (
                        sys_name == "sec_person"
                        and owner_cik not in existing_sec_person_ciks
                    ):
                        loc = (
                            f"sec-dera:insider_transactions_form345@sha256:{f345_sha}#"
                            + _compact_json({"owner_cik": owner_cik})
                        )
                        _add_obs(
                            entity_kind=ent_kind,
                            anchor_system=sys_name,
                            anchor_identifier=owner_cik,
                            canonical_name=clean_name,
                            role_or_kind=role_kind,
                            state=None,
                            country="US",
                            audience=aud,
                            mint_tier="tier1_minted",
                            source_sha256=f345_sha,
                            evidence_locator=loc,
                        )
                        if sys_name == "sec":
                            run_sec_all_ciks.add(owner_cik)
                            if aud == PUBLISHABLE:
                                run_sec_pub_ciks.add(owner_cik)
                    if slash_raw and slash_raw != clean_name:
                        lbl_anchor_sys, lbl_anchor_id = sys_name, owner_cik
                        if sys_name == "sec" and owner_cik in base_sec_orgs:
                            _, lbl_anchor_sys, lbl_anchor_id, _, _ = base_sec_orgs[
                                owner_cik
                            ]
                        elif sys_name == "sec" and owner_cik in existing_sec_org_ciks:
                            lbl_anchor_sys = ""
                        if lbl_anchor_sys:
                            _add_label(
                                entity_kind=ent_kind,
                                anchor_system=lbl_anchor_sys,
                                anchor_identifier=lbl_anchor_id,
                                label_kind="alias",
                                label=slash_raw,
                                tenure=0,
                                valid_from=None,
                                valid_through=None,
                                source_sha256=f345_sha,
                            )

                for row in f345_rows:
                    issuer_cik = str(row.get("issuer_cik") or "").strip()
                    owner_cik = str(row.get("owner_cik") or "").strip()
                    if (
                        owner_cik not in owner_tier
                        or issuer_cik not in base_sec_orgs
                        or issuer_cik == owner_cik
                    ):
                        continue
                    fdate = _parse_date(row.get("filing_date"))
                    if fdate is None:
                        continue
                    ent_kind, subj_sys, role_kind, owner_aud = owner_tier[owner_cik]
                    acc = str(row.get("accession_number") or "")
                    loc = (
                        f"sec-dera:insider_transactions_form345@sha256:{f345_sha}#"
                        + _compact_json(
                            {
                                "accession_number": acc,
                                "issuer_cik": issuer_cik,
                                "owner_cik": owner_cik,
                            }
                        )
                    )
                    roles_to_emit: list[tuple[str, str | None, str]] = []
                    if row.get("is_director") is True:
                        roles_to_emit.append(("director_of", None, owner_aud))
                    if row.get("is_officer") is True:
                        roles_to_emit.append(
                            (
                                "officer_of",
                                str(row.get("officer_title") or "").strip() or None,
                                owner_aud,
                            )
                        )
                    if row.get("is_ten_percent_owner") is True:
                        tp_aud = (
                            PUBLISHABLE
                            if (
                                subj_sys == "sec"
                                and role_kind == KIND_CORP
                                and owner_aud == PUBLISHABLE
                            )
                            else INTERNAL
                        )
                        roles_to_emit.append(("ten_percent_owner_of", None, tp_aud))
                    if row.get("is_other") is True:
                        other_txt = str(row.get("other_text") or "").strip()
                        if other_txt and not _OTHER_POINTER_RE.search(other_txt):
                            rtype = (
                                "former_insider_role_of"
                                if _OTHER_FORMER_RE.search(other_txt)
                                else "insider_other_role_of"
                            )
                            roles_to_emit.append((rtype, other_txt, INTERNAL))

                    for rtype, rdetail, edge_aud in roles_to_emit:
                        f345_raw_rels.append(
                            {
                                "relationship_type": rtype,
                                "subject_kind": ent_kind,
                                "subject_system": subj_sys,
                                "subject_identifier": owner_cik,
                                "subject_mention_text": None,
                                "object_kind": "organization",
                                "object_system": "sec",
                                "object_identifier": issuer_cik,
                                "object_mention_text": None,
                                "valid_from": fdate,
                                "valid_through": fdate
                                if rtype == "former_insider_role_of"
                                else None,
                                "validity_basis": "observed_span",
                                "first_observed_on": fdate,
                                "last_observed_on": fdate,
                                "observation_count": 1,
                                "role_detail": rdetail,
                                "asserted_by": SEC_DERA_345_ASSERTER,
                                "method_version": SEC_CAPITAL_METHOD_VERSION,
                                "evidence_locator": loc,
                                "assertion_basis": "publisher_stated",
                                "audience": edge_aud,
                                "source_sha256": f345_sha,
                            }
                        )

                rel_claim_rows.extend(
                    _collapse_date_spans(
                        f345_raw_rels,
                        key_fields=(
                            "relationship_type",
                            "subject_system",
                            "subject_identifier",
                            "object_identifier",
                            "audience",
                        ),
                    )
                )

            # ==============================================================
            # 3) SEC DERA Form 13F Manager / Co-Manager Hierarchy (NO INFOTABLE!)
            # ==============================================================
            if "sec_dera_13f_managers" in pins:
                f13_sha = pin_shas["sec_dera_13f_managers"]
                _register_parquet_safe(
                    con, "in_f13", pins["sec_dera_13f_managers"].path
                )
                f13_cols = {
                    r[0].lower() for r in con.execute("DESCRIBE in_f13").fetchall()
                }
                if bad := sorted(f13_cols & _FORBIDDEN_13F_COLS):
                    raise StatutoryWallViolationError(
                        f"SEC DERA Form 13F input carries forbidden INFOTABLE holdings column(s): {bad}"
                    )

                f13_raw_rels: list[dict[str, Any]] = []
                for row in (
                    con.execute("SELECT * FROM in_f13").to_arrow_table().to_pylist()
                ):
                    if str(row.get("other_manager_source") or "") == "COVERPAGE_ONLY":
                        continue
                    fm_cik = str(row.get("filing_manager_cik") or "").strip()
                    fm_crd = str(row.get("filing_manager_crd") or "").strip()
                    fm_name = str(row.get("filing_manager_name") or "").strip()
                    om_cik = str(row.get("other_manager_cik") or "").strip()
                    om_crd = str(row.get("other_manager_crd") or "").strip()
                    om_name = str(row.get("other_manager_name") or "").strip()
                    if not fm_name or not om_name:
                        continue
                    fdate = _parse_date(row.get("report_period")) or _parse_date(
                        row.get("filing_date")
                    )
                    if fdate is None:
                        continue

                    def _resolve_13f_endpoint(
                        cik_v: str, crd_v: str, name_v: str, row_loc: str
                    ) -> tuple[str, str, str | None, bool]:
                        if _CIK_RE.fullmatch(cik_v) and cik_v in run_sec_pub_ciks:
                            return "sec", cik_v, None, True
                        if _CRD_RE.fullmatch(crd_v) and crd_v in crd_rel_endpoint_map:
                            s, i, a = crd_rel_endpoint_map[crd_v]
                            return s, i, None, (a == PUBLISHABLE)
                        if (
                            tier2_mode
                            and _CIK_RE.fullmatch(cik_v)
                            and cik_v not in run_sec_all_ciks
                            and cik_v not in person_excluded_ciks
                            and cik_v not in known_nonpub_sec_org_ciks
                            and cik_v not in known_trust_org_ciks
                        ):
                            mgr_is_trust = has_trust_or_family_marker(name_v)
                            mgr_aud = INTERNAL if mgr_is_trust else PUBLISHABLE
                            _add_obs(
                                entity_kind="organization",
                                anchor_system="sec",
                                anchor_identifier=cik_v,
                                canonical_name=name_v,
                                role_or_kind=KIND_TRUST
                                if mgr_is_trust
                                else "investment_manager",
                                state=None,
                                country="US",
                                audience=mgr_aud,
                                mint_tier="tier2_ref",
                                source_sha256=f13_sha,
                                evidence_locator=row_loc,
                            )
                            run_sec_all_ciks.add(cik_v)
                            if mgr_aud == PUBLISHABLE:
                                run_sec_pub_ciks.add(cik_v)
                            return "sec", cik_v, None, (mgr_aud == PUBLISHABLE)
                        if matched_mgr := _resolve_pub_corp_by_name(name_v):
                            return matched_mgr[0], matched_mgr[1], None, True
                        return (
                            "org_mention",
                            _mention("sec-13f-mgr", normalize_name(name_v)),
                            name_v,
                            False,
                        )

                    acc = str(row.get("accession_number") or "")
                    loc = (
                        f"spicy-regs:sec_dera_13f_managers@sha256:{f13_sha}#"
                        + _compact_json(
                            {
                                "accession_number": acc,
                                "source": str(row.get("other_manager_source") or ""),
                                "seq": str(row.get("sequence_number") or ""),
                            }
                        )
                    )
                    s_sys, s_id, s_ment, s_pub = _resolve_13f_endpoint(
                        fm_cik, fm_crd, fm_name, loc
                    )
                    o_sys, o_id, o_ment, o_pub = _resolve_13f_endpoint(
                        om_cik, om_crd, om_name, loc
                    )
                    if s_sys == o_sys and s_id == o_id:
                        continue
                    f13_raw_rels.append(
                        {
                            "relationship_type": "sec_13f_manager_of",
                            "subject_kind": "organization",
                            "subject_system": s_sys,
                            "subject_identifier": s_id,
                            "subject_mention_text": s_ment,
                            "object_kind": "organization",
                            "object_system": o_sys,
                            "object_identifier": o_id,
                            "object_mention_text": o_ment,
                            "valid_from": fdate,
                            "valid_through": fdate,
                            "validity_basis": "filing_period",
                            "first_observed_on": fdate,
                            "last_observed_on": fdate,
                            "observation_count": 1,
                            "role_detail": f"source={row.get('other_manager_source') or 'OTHERMANAGER'}",
                            "asserted_by": SEC_DERA_13F_ASSERTER,
                            "method_version": SEC_CAPITAL_METHOD_VERSION,
                            "evidence_locator": loc,
                            "assertion_basis": "publisher_stated"
                            if (s_pub and o_pub)
                            else "publisher_stated_name_endpoint",
                            "audience": PUBLISHABLE if (s_pub and o_pub) else INTERNAL,
                            "source_sha256": f13_sha,
                        }
                    )
                rel_claim_rows.extend(
                    _collapse_date_spans(
                        f13_raw_rels,
                        key_fields=(
                            "relationship_type",
                            "subject_system",
                            "subject_identifier",
                            "object_system",
                            "object_identifier",
                        ),
                    )
                )

            # ==============================================================
            # 4) SEC DERA Form N-CEN Registered Fund -> Adviser / Custodian / Underwriter
            # ==============================================================
            if "sec_dera_ncen_funds" in pins:
                ncen_sha = pin_shas["sec_dera_ncen_funds"]
                _register_parquet_safe(con, "in_ncen", pins["sec_dera_ncen_funds"].path)
                ncen_raw_rels: list[dict[str, Any]] = []
                for row in (
                    con.execute("SELECT * FROM in_ncen").to_arrow_table().to_pylist()
                ):
                    reg_cik = str(row.get("registrant_cik") or "").strip()
                    if not _CIK_RE.fullmatch(reg_cik):
                        continue
                    if reg_cik not in run_sec_pub_ciks:
                        reg_name = str(row.get("registrant_name") or "").strip()
                        if (
                            tier2_mode
                            and reg_name
                            and reg_cik not in run_sec_all_ciks
                            and reg_cik not in person_excluded_ciks
                            and reg_cik not in known_nonpub_sec_org_ciks
                            and reg_cik not in known_trust_org_ciks
                        ):
                            _add_obs(
                                entity_kind="organization",
                                anchor_system="sec",
                                anchor_identifier=reg_cik,
                                canonical_name=reg_name,
                                role_or_kind="investment_company",
                                state=None,
                                country="US",
                                audience=PUBLISHABLE,
                                mint_tier="tier2_ref",
                                source_sha256=ncen_sha,
                                evidence_locator=(
                                    f"spicy-regs:sec_dera_ncen_funds@sha256:{ncen_sha}#"
                                    + _compact_json({"registrant_cik": reg_cik})
                                ),
                            )
                            run_sec_all_ciks.add(reg_cik)
                            run_sec_pub_ciks.add(reg_cik)
                        else:
                            continue
                    role = str(row.get("service_provider_role") or "").strip().lower()
                    if role not in {
                        "adviser",
                        "sub_adviser",
                        "custodian",
                        "underwriter",
                    }:
                        continue
                    prov_name = str(row.get("provider_name") or "").strip()
                    if not prov_name:
                        continue
                    fdate = _parse_date(row.get("filing_date"))
                    if fdate is None:
                        continue
                    prov_crd = str(row.get("provider_crd") or "").strip()
                    prov_cik = str(row.get("provider_cik") or "").strip()
                    prov_lei = str(row.get("provider_lei") or "").strip().upper()
                    if _CRD_RE.fullmatch(prov_crd) and prov_crd in crd_rel_endpoint_map:
                        o_sys, o_id, o_aud = crd_rel_endpoint_map[prov_crd]
                        o_ment, o_pub = None, (o_aud == PUBLISHABLE)
                    elif _CIK_RE.fullmatch(prov_cik) and prov_cik in run_sec_pub_ciks:
                        o_sys, o_id, o_ment, o_pub = "sec", prov_cik, None, True
                    elif _LEI_RE.fullmatch(prov_lei) and prov_lei in run_lei_pub:
                        o_sys, o_id, o_ment, o_pub = "lei", prov_lei, None, True
                    elif (
                        _is_valid_iso17442_lei(prov_lei)
                        and prov_lei in live_gleif_leis
                        and prov_lei not in existing_lei_all
                    ):
                        # J0-3 / P0-4: Emit deterministic gleif_legal_entity Tier-2 obs matching
                        # gleif_rr.py (canonical_name, audience='publishable', mint_tier='tier2_ref')
                        # so connector_engine deduplicates cleanly with gleif_rr AND zero endpoints dangle!
                        if tier2_mode:
                            g_name, g_ctry, _ = live_gleif_leis[prov_lei]
                            _add_obs(
                                entity_kind="organization",
                                anchor_system="lei",
                                anchor_identifier=prov_lei,
                                canonical_name=g_name,
                                role_or_kind="gleif_legal_entity",
                                state=None,
                                country=g_ctry or None,
                                audience=PUBLISHABLE,
                                mint_tier="tier2_ref",
                                source_sha256=gleif_lei2_sha or ncen_sha,
                                evidence_locator=(
                                    f"spicy-regs:sec_dera_ncen_funds@sha256:{ncen_sha}#"
                                    + _compact_json({"provider_lei": prov_lei})
                                ),
                            )
                            run_lei_pub.add(prov_lei)
                            o_sys, o_id, o_ment, o_pub = "lei", prov_lei, None, True
                        else:
                            o_sys = "org_mention"
                            o_id = _mention("sec-ncen-prov", normalize_name(prov_name))
                            o_ment, o_pub = prov_name, False
                    elif matched_prov := _resolve_pub_corp_by_name(prov_name):
                        o_sys, o_id = matched_prov
                        o_ment, o_pub = None, True
                    else:
                        o_sys = "org_mention"
                        o_id = _mention("sec-ncen-prov", normalize_name(prov_name))
                        o_ment, o_pub = prov_name, False
                    if o_sys == "sec" and o_id == reg_cik:
                        continue
                    series_id = str(row.get("series_id") or "").strip().upper()
                    if not _SERIES_RE.fullmatch(series_id):
                        series_id = ""
                    acc = str(row.get("accession_number") or "")
                    loc = (
                        f"spicy-regs:sec_dera_ncen_funds@sha256:{ncen_sha}#"
                        + _compact_json(
                            {
                                "accession_number": acc,
                                "role": role,
                                "series_id": series_id or None,
                            }
                        )
                    )
                    ncen_raw_rels.append(
                        {
                            "relationship_type": "sec_ncen_adviser_of",
                            "subject_kind": "organization",
                            "subject_system": "sec",
                            "subject_identifier": reg_cik,
                            "subject_mention_text": None,
                            "object_kind": "organization",
                            "object_system": o_sys,
                            "object_identifier": o_id,
                            "object_mention_text": o_ment,
                            "valid_from": fdate,
                            "valid_through": fdate,
                            "validity_basis": "filing_period",
                            "first_observed_on": fdate,
                            "last_observed_on": fdate,
                            "observation_count": 1,
                            "role_detail": f"role={role}"
                            + (f";series={series_id}" if series_id else ""),
                            "asserted_by": SEC_DERA_NCEN_ASSERTER,
                            "method_version": SEC_CAPITAL_METHOD_VERSION,
                            "evidence_locator": loc,
                            "assertion_basis": "publisher_stated"
                            if o_pub
                            else "publisher_stated_name_endpoint",
                            "audience": PUBLISHABLE if o_pub else INTERNAL,
                            "source_sha256": ncen_sha,
                        }
                    )
                # P1-1: Drop role_detail from key_fields so multiple series/roles on same (fund, provider) merge cleanly!
                rel_claim_rows.extend(
                    _collapse_date_spans(
                        ncen_raw_rels,
                        key_fields=(
                            "relationship_type",
                            "subject_identifier",
                            "object_system",
                            "object_identifier",
                        ),
                    )
                )

            # ==============================================================
            # 5) SEC DERA Form D (ISSUERS.tsv PREVIOUSNAMES ONLY; RELATEDPERSONS WALL!)
            # ==============================================================
            if "sec_dera_formd_related_persons" in pins:
                rp_sha = pin_shas["sec_dera_formd_related_persons"]
                _register_parquet_safe(
                    con, "in_formd_rp", pins["sec_dera_formd_related_persons"].path
                )
                rp_cols = {
                    r[0].lower() for r in con.execute("DESCRIBE in_formd_rp").fetchall()
                }
                if bad := sorted(rp_cols & _FORBIDDEN_FORMD_COLS):
                    raise StatutoryWallViolationError(
                        f"SEC Form D RELATEDPERSONS input carries forbidden residential PII column(s): {bad}"
                    )
                for idx, row in enumerate(
                    con.execute("SELECT * FROM in_formd_rp")
                    .to_arrow_table()
                    .to_pylist(),
                    start=1,
                ):
                    acc = str(row.get("accession_number") or "")
                    loc = (
                        f"spicy-regs:sec_dera_formd_issuers@sha256:{rp_sha}#"
                        + _compact_json(
                            {
                                "accession_number": acc,
                                "related_person_row": idx,
                            }
                        )
                    )
                    _add_queue_hold(
                        entity_kind="person",
                        mention_system="person_mention",
                        mention_id=_mention("sec-formd-rp", f"{acc}|{idx}"),
                        rationale="Form D RELATEDPERSONS withheld under guard:sec-formd-relatedpersons-internal",
                        category="sec-formd-relatedperson-internal",
                        reason="Form D RELATEDPERSONS stay strictly internal_evidence_only and never mint people",
                        locator=loc,
                        ruling=RULING_FORMD_RELATED_INTERNAL,
                        source_sha256=rp_sha,
                    )

            if "sec_dera_formd_issuers" in pins:
                fd_sha = pin_shas["sec_dera_formd_issuers"]
                _register_parquet_safe(
                    con, "in_formd", pins["sec_dera_formd_issuers"].path
                )
                fd_cols = {
                    r[0].lower() for r in con.execute("DESCRIBE in_formd").fetchall()
                }
                if bad := sorted(fd_cols & _FORBIDDEN_FORMD_COLS):
                    raise StatutoryWallViolationError(
                        f"SEC DERA Form D issuers input carries forbidden PII column(s): {bad}"
                    )
                for row in (
                    con.execute("SELECT * FROM in_formd").to_arrow_table().to_pylist()
                ):
                    cik_val = str(row.get("issuer_cik") or "").strip()
                    if not _CIK_RE.fullmatch(cik_val):
                        continue
                    fdate = _parse_date(row.get("filing_date"))
                    if fdate is None:
                        continue
                    b_org_id: str | None = None
                    if cik_val in base_sec_orgs:
                        b_org_id, anchor_sys, anchor_id, _b_norm, _b_state = (
                            base_sec_orgs[cik_val]
                        )
                    elif cik_val in adv_claimed_ciks:
                        anchor_sys, anchor_id, _ = adv_claimed_ciks[cik_val]
                        b_org_id = base_org_id_by_anchor.get((anchor_sys, anchor_id))
                    elif (
                        tier2_mode
                        and cik_val not in run_sec_all_ciks
                        and cik_val not in person_excluded_ciks
                        and cik_val not in known_nonpub_sec_org_ciks
                        and cik_val not in known_trust_org_ciks
                    ):
                        # J0-3 / P1-4: Mint institutional Form D issuer CIKs as Tier-2 sec orgs
                        # (excluding individual / sole proprietorship entity types & person CIKs;
                        # strictly keeping Business Trusts / trusts / family vehicles internal;
                        # NEVER touching RELATEDPERSONS!).
                        ent_name = str(row.get("entity_name") or "").strip()
                        if not ent_name:
                            continue
                        ent_type = str(row.get("entity_type") or "").strip()
                        ent_type_low = ent_type.lower()
                        if "individual" in ent_type_low or "sole proprietor" in ent_type_low:
                            continue
                        fd_is_trust = (
                            has_trust_or_family_marker(ent_name)
                            or "trust" in ent_type_low
                        )
                        fd_state = (
                            str(row.get("state_or_country") or row.get("state") or "")
                            .strip()
                            .upper()
                        )
                        if len(fd_state) != 2 or not fd_state.isalpha():
                            fd_state = ""
                        fd_loc = (
                            f"spicy-regs:sec_dera_formd_issuers@sha256:{fd_sha}#"
                            + _compact_json(
                                {
                                    "accession_number": str(
                                        row.get("accession_number") or ""
                                    ),
                                    "issuer_cik": cik_val,
                                }
                            )
                        )
                        _add_obs(
                            entity_kind="organization",
                            anchor_system="sec",
                            anchor_identifier=cik_val,
                            canonical_name=ent_name,
                            role_or_kind=KIND_TRUST
                            if fd_is_trust
                            else "sec_formd_issuer",
                            state=fd_state or None,
                            country="US",
                            audience=INTERNAL if fd_is_trust else PUBLISHABLE,
                            mint_tier="tier2_ref",
                            source_sha256=fd_sha,
                            evidence_locator=fd_loc,
                        )
                        run_sec_all_ciks.add(cik_val)
                        if not fd_is_trust:
                            run_sec_pub_ciks.add(cik_val)
                        if fd_is_trust:
                            continue
                        anchor_sys, anchor_id = "sec", cik_val
                    elif (
                        cik_val in run_sec_pub_ciks
                        and cik_val not in known_nonpub_sec_org_ciks
                        and cik_val not in known_trust_org_ciks
                    ):
                        anchor_sys, anchor_id = "sec", cik_val
                    else:
                        continue
                    prev_raw = row.get("previous_names_json")
                    if not prev_raw:
                        continue
                    try:
                        prev_names = (
                            json.loads(prev_raw)
                            if isinstance(prev_raw, str)
                            else list(prev_raw)
                        )
                    except (ValueError, TypeError):
                        continue
                    existing_lbls = (
                        base_existing_labels.get(b_org_id, set())
                        if b_org_id is not None
                        else set()
                    )
                    for prev_name in prev_names:
                        if not isinstance(prev_name, str) or not prev_name.strip():
                            continue
                        if normalize_name(prev_name) in existing_lbls:
                            continue
                        _add_label(
                            entity_kind="organization",
                            anchor_system=anchor_sys,
                            anchor_identifier=anchor_id,
                            label_kind="former",
                            label=prev_name,
                            tenure=0,
                            valid_from=None,
                            valid_through=fdate,
                            source_sha256=fd_sha,
                        )
        finally:
            con.close()

        entity_obs = (
            pa.Table.from_pylist(entity_obs_rows, schema=ENTITY_OBS_SCHEMA)
            if entity_obs_rows
            else ENTITY_OBS_SCHEMA.empty_table()
        )
        id_claim = (
            pa.Table.from_pylist(id_claim_rows, schema=ID_CLAIM_SCHEMA)
            if id_claim_rows
            else ID_CLAIM_SCHEMA.empty_table()
        )
        rel_claim = (
            pa.Table.from_pylist(rel_claim_rows, schema=REL_CLAIM_SCHEMA)
            if rel_claim_rows
            else REL_CLAIM_SCHEMA.empty_table()
        )
        label_claim = (
            pa.Table.from_pylist(label_claim_rows, schema=LABEL_CLAIM_SCHEMA)
            if label_claim_rows
            else LABEL_CLAIM_SCHEMA.empty_table()
        )
        judgement_or_queue = (
            pa.Table.from_pylist(jq_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
            if jq_rows
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )
        output = ConnectorOutput(
            entity_obs=entity_obs,
            id_claim=id_claim,
            rel_claim=rel_claim,
            label_claim=label_claim,
            judgement_or_queue=judgement_or_queue,
            source_pins=tuple(used_pins),
        )
        validate_arrow_table_schema(
            output.entity_obs, ENTITY_OBS_SCHEMA, label=f"{self.name}.entity_obs"
        )
        validate_arrow_table_schema(
            output.id_claim, ID_CLAIM_SCHEMA, label=f"{self.name}.id_claim"
        )
        validate_arrow_table_schema(
            output.rel_claim, REL_CLAIM_SCHEMA, label=f"{self.name}.rel_claim"
        )
        validate_arrow_table_schema(
            output.label_claim, LABEL_CLAIM_SCHEMA, label=f"{self.name}.label_claim"
        )
        validate_arrow_table_schema(
            output.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label=f"{self.name}.judgement_or_queue",
        )
        return output


__all__ = [
    "RULING_ADV_INDIVIDUAL_HELD",
    "RULING_CORROBORATION_HELD",
    "RULING_FORMD_RELATED_INTERNAL",
    "SEC_ADV_ASSERTER",
    "SEC_CAPITAL_ACTOR",
    "SEC_CAPITAL_METHOD_VERSION",
    "SEC_CAPITAL_VISUAL_REVIEW_REF",
    "SEC_DERA_13F_ASSERTER",
    "SEC_DERA_345_ASSERTER",
    "SEC_DERA_NCEN_ASSERTER",
    "SecCapitalConnector",
]
