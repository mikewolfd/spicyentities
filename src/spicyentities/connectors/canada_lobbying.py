"""Declarative Wave 3B connector for Canada OCL/CAL Federal Lobbying Registry.

Consumes the fresh 2026-12-24 direct Office of the Commissioner of Lobbying of
Canada (OCL / CAL) exports under Open Government Licence - Canada:
- ``registrations_enregistrements_ocl_cal.zip`` (13 relational CSVs)
- ``communications_ocl_cal.zip`` (5 relational CSVs)

Enforces all mandatory PII stripping rules from ``manifest.json`` fail-closed:
1. **Primary registration contact & address PII strip (7 mandatory columns):**
   NEVER reads or emits ``RGSTRNT_ADDRESS_ADRESSE_DCLRNT``,
   ``RGSTRNT_TEL_DCLRNT``, ``RGSTRNT_FAX_DCLRNT``, ``FIRM_TEL_FIRME``,
   ``FIRM_FAX_FIRME``, ``CLIENT_ORG_CORP_TEL``, or ``CLIENT_ORG_CORP_FAX``
   (plus never emits firm/client street address strings into public outputs).
2. **Beneficiary residential PII strip & titled-person detection:**
   in ``Registration_BeneficiariesExport.csv``, UNCONDITIONALLY strips
   ``STREET_RUE_1``, ``STREET_RUE_2``, and ``POST_CODE_POSTAL`` on ALL
   non-corporate rows AND ALL ``BNF_TYPE == '4'`` rows (fail-closed!), detects
   natural-person patterns (``<Person>, <Title>, <Company>``, ``C/O <Person>``,
   ``(<Person>, <Title>)``, honorifics, titled prefixes) BEFORE checking
   corporate keywords, and excludes natural-person beneficiaries from public
   organization minting.
3. **Free-text contact PII scrubbing:**
   scrubs embedded telephone numbers and email addresses from DPOH titles/names
   and POH/lobbyist position notes before emitting ``role_detail``.
4. **Bounded archive & memory safety:**
   validates every outer ZIP via ``_wave3b_zip`` (traversal, backslashes,
   symlinks, decompression bombs), streams all CSVs via indexed readers, clears
   registration lookup state before opening ``communications_ocl_cal.zip``, and
   aggregates relationship claims in bounded on-disk SQLite scratch + streaming
   Arrow RecordBatches so peak RSS stays well below 2 GiB on the full live export.
5. **Canonical schema alignment:**
   emits Canada OCL firms (``state_lobbying_firm`` ``slob-firm:ca:ocl-...``),
   corporate clients & corporate beneficiaries (``state_lobbying_client``
   ``slob-client:ca:ocl-...``), registered public lobbyists (``state_lobbyist``
   ``slob-person:ca:ocl-...``), bilingual French/English aliases in
   ``label_claim``, and ``canada_lobbies_for`` / ``canada_lobbyist_at`` /
   ``canada_lobbied_institution`` edges (including monthly DPOH communication logs)
   under registered asserter ``state-lobbying:filings``.
"""

from __future__ import annotations

import csv
import gc
import hashlib
import re
import sqlite3
import sys
import zipfile
from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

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
from spicyentities.connectors._io import (
    clean_text,
    compact_json,
    parse_iso_date,
    rewrite_row_groups,
    table_from_rows,
)
from spicyentities.connectors._wave3b_zip import (
    open_zip_member_bounded_text,
    validate_local_path,
    validate_zip_archive,
)
from spicyentities.guards import relationship_id
from spicyentities.names import normalize_name
from spicyentities.relationships import NO_VALUE_NAMES, mention_identifier

CANADA_OCL_METHOD_VERSION = "canada-ocl-lobbying-connector@1.1"
# Version 1.0 filed these federal records under the types of U.S. states. The identifier systems keep their
# ``state_`` names, because every issued entity ID is anchored on them.
CANADA_TYPES_BEFORE_1_1: Mapping[str, str] = {
    "state_lobbies_for": "canada_lobbies_for",
    "state_lobbyist_at": "canada_lobbyist_at",
    "state_lobbied_bill": "canada_lobbied_institution",
}
CANADA_OCL_ASSERTER = "state-lobbying:filings"

# Mandatory 7 PII columns stripped from Registration_PrimaryExport.csv per manifest.json.
PRIMARY_STRIPPED_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "RGSTRNT_ADDRESS_ADRESSE_DCLRNT",
        "RGSTRNT_TEL_DCLRNT",
        "RGSTRNT_FAX_DCLRNT",
        "FIRM_TEL_FIRME",
        "FIRM_FAX_FIRME",
        "CLIENT_ORG_CORP_TEL",
        "CLIENT_ORG_CORP_FAX",
    }
)
# Additional organization street-address columns never emitted into public entity/edge outputs.
PRIMARY_EXTRA_ADDRESS_COLUMNS: frozenset[str] = frozenset(
    {
        "FIRM_ADDRESS_ADRESSE_FIRME",
        "CLIENT_ORG_CORP_ADDRESS_ADRESSE_CLIENT_ORG_CORP",
    }
)
# Mandatory 3 columns stripped on non-corporate and BNF_TYPE='4' rows in Registration_BeneficiariesExport.csv.
BENEFICIARY_NON_CORPORATE_STRIPPED_COLUMNS: frozenset[str] = frozenset(
    {
        "STREET_RUE_1",
        "STREET_RUE_2",
        "POST_CODE_POSTAL",
    }
)

# Official OCL BNF_TYPE codes: 1=Parent company, 2=Coalition, 3=Subsidiary, 4=Person or org with direct interest.
CORPORATE_BNF_TYPES: frozenset[str] = frozenset({"1", "2", "3"})

_CP1252_C1_MAP: dict[int, str] = {
    code: bytes([code]).decode("cp1252", errors="ignore")
    for code in range(0x80, 0xA0)
}
_PROV_STATE_2_RE = re.compile(r"^[A-Z]{2}$")
_SAFE_SLUG_RE = re.compile(r"[^a-z0-9_.-]+")
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES) | frozenset({"null", "none", "n/a", "na", "nil"})
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_PHONE_RE = re.compile(
    r"(?:\+?1[-.\s]?)?\(?\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}(?:\s*(?:ext\.?|x)\s*\d{1,6})?\b",
    re.I,
)

# Positive corporate/institutional vocabulary (English + French bilingual markers for Canadian entities).
_CORP_INSTITUTIONAL_RE = re.compile(
    r"(?i)\b(?:inc\.?|incorporated|corp\.?|corporation|ltd\.?|limited|lt[ée]e|llc|llp|lp|plc|"
    r"s\.?r\.?l\.?|s\.?a\.?|s\.?e\.?n\.?c\.?|s\.?e\.?c\.?|ulc|co\.?|company|compagnie|cie|"
    r"association|assn|associ[ée]s|council|conseil|institute|institut|foundation|fondation|"
    r"federation|f[ée]d[ée]ration|coalition|alliance|society|soci[ée]t[ée]|union|syndicat|"
    r"chamber|chambre|board|commission|authority|autorit[ée]|university|universit[ée]|"
    r"college|coll[èe]ge|hospital|h[ôo]pital|group|groupe|holdings|partners|partenaires|"
    r"bank|banque|trust|fiducie|fund|fonds|energy|[ée]nergie|resources|ressources|"
    r"industries|enterprises|entreprises|technologies|systems|syst[èe]mes|services|"
    r"solutions|communications|media|m[ée]dia|airlines|airways|rail|railway|mining|"
    r"pharma|pharmaceuticals|health|sant[ée]|canada|canadian|canadien(?:ne)?|qu[ée]bec|"
    r"ontario|alberta|manitoba|saskatchewan|network|r[ée]seau|committee|comit[ée]|"
    r"agency|agence|ministry|minist[èe]re|department|office|bureau|center|centre|"
    r"organization|organisation|guild|league|ligue|club|church|coop|co-op|coop[ée]rative|"
    r"products|produits|motors|telecom|financial|financi[èe]re|insurance|assurance|"
    r"investments|investissements|capital|ventures|consulting|advisors|strategies|firm)\b"
)

# Natural-person patterns checked BEFORE _CORP_INSTITUTIONAL_RE (fail-closed against
# titled natural persons such as 'ROBERT H. LEE, CHAIRMAN, PROSPERO INTERNATIONAL REALTY INC.').
_PERSON_TITLE_VOCAB = (
    r"(?:chair(?:man|person|woman|\s+person)?|president|vice[\s-]+president|"
    r"executive\s+vice[\s-]+president|senior\s+vice[\s-]+president|v\.?p\.?|"
    r"managing\s+director|executive\s+director|director|"
    r"chief\s+[a-z]+\s+officer|c\.?[efoi]\.?o\.?|"
    r"general\s+partner|partner|owner|founder|co-?founder|"
    r"attorney|counsel|principal|trustee|executor|consultant|lobbyist|"
    r"senator|m\.?p\.?|pr[ée]sident(?:e)?|vice-pr[ée]sident(?:e)?|directeur|directrice|associ[ée])"
)
_PERSON_HONORIFIC_RE = re.compile(
    r"(?i)^(?:mr|mrs|ms|miss|dr|hon|prof|m|mme|mlle)\.?\s+"
)
_TITLED_PERSON_PREFIX_RE = re.compile(rf"(?i)^{_PERSON_TITLE_VOCAB}\s+")
_COMMA_TITLED_PERSON_RE = re.compile(rf"(?i),\s*{_PERSON_TITLE_VOCAB}\b")
_CARE_OF_RE = re.compile(r"(?i)(?:^|[\s.,;()/\-])(?:c/o|care\s+of)\b")
_PAREN_TITLED_PERSON_RE = re.compile(rf"(?i)\([^)]*,\s*{_PERSON_TITLE_VOCAB}\b[^)]*\)")
_LAST_FIRST_PERSON_RE = re.compile(
    r"^[A-Za-zÀ-ÿ'-]{2,25},\s+[A-Za-zÀ-ÿ'-]{2,25}$"
)
_MIN_OCL_DATE = date(1989, 1, 1)
_MAX_OCL_DATE = date(2100, 12, 31)
_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()
_SQLITE_BATCH_SIZE = 20_000
_ARROW_BATCH_SIZE = 25_000
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)


def _ensure_csv_field_size_limit() -> None:
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)


_ensure_csv_field_size_limit()


def _date_to_days(d: date | None) -> int | None:
    return (d.toordinal() - _EPOCH_ORDINAL) if d is not None else None


def clean_ocl_text(value: object) -> str:
    """Repair cp1252 C1 bytes, collapse whitespace, and treat OCL literal ``'null'`` as empty."""
    if value is None:
        return ""
    text = str(value)
    if any(0x80 <= ord(ch) <= 0x9F for ch in text):
        text = "".join(_CP1252_C1_MAP.get(ord(ch), ch) for ch in text)
    cleaned = clean_text(text)
    if not cleaned or cleaned.lower() == "null":
        return ""
    return cleaned


def scrub_ocl_contact_pii(value: object) -> str:
    """Remove embedded telephone numbers and email addresses from public OCL free-text details."""
    text = clean_ocl_text(value)
    if not text:
        return ""
    text = _EMAIL_RE.sub("", text)
    text = _PHONE_RE.sub("", text)
    text = clean_text(text).strip(" -;:,/")
    return text


def _parse_ocl_date(raw: object) -> date | None:
    val = clean_ocl_text(raw)
    if not val:
        return None
    return parse_iso_date(val, min_date=_MIN_OCL_DATE, max_date=_MAX_OCL_DATE)


def strip_canada_primary_row(row: Mapping[str, Any]) -> dict[str, str]:
    """Strip all 7 mandatory personal/contact PII columns (plus address columns) from a primary OCL row."""
    stripped: dict[str, str] = {}
    for k, v in row.items():
        key = clean_text(k).upper()
        if not key or key in PRIMARY_STRIPPED_PII_COLUMNS or key in PRIMARY_EXTRA_ADDRESS_COLUMNS:
            continue
        stripped[key] = clean_ocl_text(v)
    return stripped


def _matches_natural_person_beneficiary_pattern(en_name: str, fr_name: str) -> bool:
    """Detect titled natural persons, honorifics, ``C/O``, ``(Name, Title)``, and ``Last, First``."""
    for name in (en_name, fr_name):
        if not name:
            continue
        if _PERSON_HONORIFIC_RE.match(name):
            return True
        if _TITLED_PERSON_PREFIX_RE.match(name):
            return True
        if _COMMA_TITLED_PERSON_RE.search(name):
            return True
        if _CARE_OF_RE.search(name):
            return True
        if _PAREN_TITLED_PERSON_RE.search(name):
            return True
        if _LAST_FIRST_PERSON_RE.fullmatch(name):
            return True
    return False


def is_non_corporate_beneficiary(row: Mapping[str, Any]) -> bool:
    """Return True if a ``Registration_BeneficiariesExport.csv`` row is non-corporate / individual.

    ``BNF_TYPE`` values: ``'1'`` (Parent company), ``'2'`` (Coalition), ``'3'`` (Subsidiary),
    ``'4'`` (Person or organization with a direct interest).
    Detects natural-person patterns (``<Person>, <Title>, <Company>``, ``C/O <Person>``,
    ``(<Person>, <Title>)``, honorifics, titled personal prefixes) BEFORE checking
    corporate keywords so titled individuals like
    ``'ROBERT H. LEE, CHAIRMAN, PROSPERO INTERNATIONAL REALTY INC.'`` are classified
    non-corporate and NEVER minted as public organization entities.
    """
    bnf_type = clean_ocl_text(row.get("BNF_TYPE"))
    en_name = clean_ocl_text(row.get("EN_BNF_NM_AN"))
    fr_name = clean_ocl_text(row.get("FR_BNF_NM"))
    combined = " ".join(p for p in (en_name, fr_name) if p)
    if not combined:
        return True
    if _matches_natural_person_beneficiary_pattern(en_name, fr_name):
        return True
    if _CORP_INSTITUTIONAL_RE.search(combined):
        return False
    if bnf_type not in CORPORATE_BNF_TYPES:
        return True
    return False


def strip_canada_beneficiary_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """Sanitize a ``Registration_BeneficiariesExport.csv`` row fail-closed.

    Enforces manifest.json PII rule: UNCONDITIONALLY strips ``STREET_RUE_1``,
    ``STREET_RUE_2``, and ``POST_CODE_POSTAL`` whenever ``is_non_corporate_beneficiary(row)``
    is True OR ``BNF_TYPE == '4'`` (fail-closed on the mixed individual/org direct-interest type).
    """
    non_corp = is_non_corporate_beneficiary(row)
    bnf_type = clean_ocl_text(row.get("BNF_TYPE"))
    strip_addr = non_corp or bnf_type == "4"
    out: dict[str, Any] = {}
    for k, v in row.items():
        key = clean_text(k).upper()
        if not key:
            continue
        if strip_addr and key in BENEFICIARY_NON_CORPORATE_STRIPPED_COLUMNS:
            continue
        out[key] = clean_ocl_text(v)
    out["_is_non_corporate"] = non_corp
    return out


def _sha16(seed: str) -> str:
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:16]


def _ocl_firm_id(norm_name: str) -> str:
    return f"slob-firm:ca:ocl-{_sha16(norm_name)}"


def _ocl_client_id(client_num: str, norm_name: str) -> str:
    slug = _SAFE_SLUG_RE.sub("", client_num.lower())[:36] if client_num else ""
    if slug:
        return f"slob-client:ca:ocl-{slug}"
    return f"slob-client:ca:ocl-{_sha16(norm_name)}"


def _ocl_beneficiary_id(norm_name: str) -> str:
    return f"slob-client:ca:ocl-bnf-{_sha16(norm_name)}"


def _ocl_lobbyist_id(lbbyst_id: str, norm_name: str) -> str:
    slug = _SAFE_SLUG_RE.sub("", lbbyst_id.lower())[:36] if lbbyst_id else ""
    if slug:
        return f"slob-person:ca:ocl-{slug}"
    return f"slob-person:ca:ocl-{_sha16(norm_name)}"


def _normalize_country_iso2(raw: str) -> str:
    val = raw.strip().upper()
    if val in ("CAN", "CANADA", "CA", ""):
        return "CA"
    if val in ("USA", "US", "UNITED STATES", "UNITED STATES OF AMERICA"):
        return "US"
    if val in ("GBR", "UK", "UNITED KINGDOM"):
        return "GB"
    if len(val) == 2 and val.isalpha():
        return val
    return "CA"


def _bounded_first_observed(eff_dt: date, as_of: date) -> date:
    """Clamp ``first_observed_on`` to ``as_of`` so future sentinel dates never leak."""
    return min(eff_dt, as_of)


def _bounded_last_observed(eff_dt: date, end_dt: date | None, as_of: date) -> date:
    """Derive ``last_observed_on <= as_of`` without leaking future/sentinel ``end_dt`` or ``eff_dt``."""
    first_obs = _bounded_first_observed(eff_dt, as_of)
    if end_dt is None or end_dt <= eff_dt:
        return first_obs
    return max(first_obs, min(end_dt, as_of))


def _iter_zip_csv_indexed(
    zf: zipfile.ZipFile,
    target_basename: str,
    *,
    infos: list[zipfile.ZipInfo],
    label: str,
) -> Iterator[tuple[dict[str, int], list[str]]]:
    """Stream ``(header_idx_map, row)`` from a validated ZIP CSV member without per-row dicts."""
    target_lower = target_basename.lower()
    target_info: zipfile.ZipInfo | None = None
    for info in infos:
        if not info.is_dir() and Path(info.filename).name.lower() == target_lower:
            target_info = info
            break
    if target_info is None:
        return
    with open_zip_member_bounded_text(
        zf,
        target_info,
        label=label,
        encoding="utf-8-sig",
        fallback_encodings=("cp1252", "latin-1"),
    ) as txt:
        _ensure_csv_field_size_limit()
        reader = csv.reader(txt)
        header = next(reader, None)
        if not header:
            return
        idx_map = {clean_text(col).upper(): i for i, col in enumerate(header) if col}
        for row in reader:
            if row:
                yield idx_map, row


def _is_clean_org_name(name: str) -> bool:
    if not name:
        return False
    norm = normalize_name(name)
    if not norm or norm in _NO_VALUE_SET:
        return False
    return True


def _is_clean_person_name(first: str, last: str) -> str:
    f = scrub_ocl_contact_pii(first)
    l_name = scrub_ocl_contact_pii(last)
    if not f or not l_name:
        return ""
    if f.lower() in _NO_VALUE_SET or l_name.lower() in _NO_VALUE_SET:
        return ""
    full = clean_text(f"{f} {l_name}")
    if _CORP_INSTITUTIONAL_RE.search(full):
        return ""
    return full


def _sqlite_ocl_rows_to_arrow_table(cur: sqlite3.Cursor) -> pa.Table:
    """Stream aggregated SQLite rows into ``REL_CLAIM_SCHEMA`` RecordBatches at minimal peak RSS."""
    batches: list[pa.RecordBatch] = []
    while True:
        chunk = cur.fetchmany(_ARROW_BATCH_SIZE)
        if not chunk:
            break
        n = len(chunk)
        cols = list(zip(*chunk, strict=True))
        batches.append(
            pa.RecordBatch.from_arrays(
                [
                    pa.array(cols[0], type=pa.string()),
                    pa.array(cols[1], type=pa.string()),
                    pa.array(cols[2], type=pa.string()),
                    pa.array(cols[3], type=pa.string()),
                    pa.nulls(n, type=pa.string()),
                    pa.array(cols[4], type=pa.string()),
                    pa.array(cols[5], type=pa.string()),
                    pa.array(cols[6], type=pa.string()),
                    pa.array(cols[7], type=pa.string()),
                    pa.array(cols[8], type=pa.date32()),
                    pa.array(cols[9], type=pa.date32()),
                    pa.array(["stated"] * n, type=pa.string()),
                    pa.array(cols[10], type=pa.date32()),
                    pa.array(cols[11], type=pa.date32()),
                    pa.array(cols[12], type=pa.int64()),
                    pa.array(cols[13], type=pa.string()),
                    pa.array([CANADA_OCL_ASSERTER] * n, type=pa.string()),
                    pa.array([CANADA_OCL_METHOD_VERSION] * n, type=pa.string()),
                    pa.array(cols[14], type=pa.string()),
                    pa.array(cols[15], type=pa.string()),
                    pa.array(["publishable"] * n, type=pa.string()),
                    pa.array(cols[16], type=pa.string()),
                ],
                schema=REL_CLAIM_SCHEMA,
            )
        )
    if not batches:
        return REL_CLAIM_SCHEMA.empty_table()
    return pa.Table.from_batches(batches, schema=REL_CLAIM_SCHEMA)


def _idx_cell(row: list[str], pos: int | None) -> str:
    return clean_ocl_text(row[pos]) if (pos is not None and pos < len(row)) else ""


def retype_base_canada_lobbying(relationships_path: Path) -> dict[str, int]:
    """Give Canadian rows that a release carried over from its base snapshot their own types, in place.

    An incremental build copies its base's rows, so those of version 1.0 keep a state type until this runs. A row
    that a rerun of the connector has already landed under the new type replaces the old one. Returns the count
    for each new type, and of the rows replaced.
    """
    landed = set(pq.read_table(
        relationships_path,
        columns=["relationship_id"],
        filters=pc.field("relationship_type").isin(list(CANADA_TYPES_BEFORE_1_1.values())),
    )["relationship_id"].to_pylist())
    stats: Counter[str] = Counter()

    def change(table: pa.Table) -> pa.Table:
        old = pc.and_(
            pc.equal(table["method_version"], "canada-ocl-lobbying-connector@1.0"),
            pc.is_in(table["relationship_type"], pa.array(list(CANADA_TYPES_BEFORE_1_1))),
        )
        at = pc.indices_nonzero(old).to_pylist()
        if not at:
            return table
        changed = {
            name: table[name].to_pylist()
            for name in ("relationship_id", "relationship_key", "relationship_type", "method_version")
        }
        dates, asserters = table["valid_from"].to_pylist(), table["asserted_by"].to_pylist()
        replaced = set()
        for row in at:
            before = changed["relationship_type"][row]
            after = CANADA_TYPES_BEFORE_1_1[before]
            # A key's identifiers hold no bare "|", so this can only be the type.
            key = changed["relationship_key"][row].replace(f"|{before}|", f"|{after}|")
            new_id = relationship_id(key, asserters[row], dates[row].isoformat())
            if new_id in landed:
                replaced.add(row)
                stats["replaced"] += 1
                continue
            stats[after] += 1
            for name, value in (
                ("relationship_id", new_id), ("relationship_key", key),
                ("relationship_type", after), ("method_version", CANADA_OCL_METHOD_VERSION),
            ):
                changed[name][row] = value
        for name, values in changed.items():
            index = table.schema.get_field_index(name)
            table = table.set_column(index, table.schema.field(index), pa.array(values, table.schema.field(index).type))
        return table.take([row for row in range(table.num_rows) if row not in replaced]) if replaced else table

    rewrite_row_groups(relationships_path, change)
    return dict(stats)


@dataclass(frozen=True, slots=True)
class CanadaLobbyingConnector:
    """Declarative Wave 3B connector for Canada OCL/CAL lobbying registrations & communications."""

    name: str = "canada_lobbying"
    version: str = "74.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Reads 2026-12-24 Canada OCL/CAL lobbying registrations & monthly DPOH communication "
                "exports (OGL-Canada); strips all 7 registrant/firm/client telephone, fax, and registrant "
                "street-address columns, unconditionally strips STREET_RUE_1, STREET_RUE_2, and "
                "POST_CODE_POSTAL on non-corporate and BNF_TYPE=4 rows in Registration_BeneficiariesExport.csv, "
                "and scrubs embedded phone/email PII from free-text DPOH/POH role details."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-57ph",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3b/07-canada-ocl-lobbying.md",
            original_path="artifacts/spicyentities-seed-v73-inputs/chrome_beta_20261224/registrations_enregistrements_ocl_cal.zip",
            original_sha256="feb9d37c781a9c49f49a32703213f3b9f7b3499d34b92f62d9343e1389adfe77",
            locator_or_page="Registration_PrimaryExport.csv#L1..L2;Registration_BeneficiariesExport.csv#BNF_TYPE=1..4;Communication_PrimaryExport.csv;Communication_DpohExport.csv",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3b/images/07_canada_ocl_lobbying.png",
            sample_limits=(
                "Verified all 18 CSV members across both 2026-12-24 OCL ZIP archives (181,195 primary "
                "registrations, 248,689 beneficiaries, 399,528 communication logs, 612,674 DPOH rows); "
                "confirmed real individual residential addresses & titled natural persons under BNF_TYPE=4, "
                "embedded phone/email strings in 6 DPOH rows, literal 'null' sentinels, and cp1252 0x92 smart quotes."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#canada-ocl-lobbying"
    identifier_systems: tuple[str, ...] = (
        "state_lobbying_firm",
        "state_lobbying_client",
        "state_lobbyist",
    )
    relationship_types: tuple[str, ...] = (
        "canada_lobbies_for",
        "canada_lobbyist_at",
        "canada_lobbied_institution",
    )
    asserters: tuple[str, ...] = (CANADA_OCL_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract PII-stripped Canada OCL lobbying entities, labels, and relationships."""
        reg_pin: ConnectorInputPin | None = (
            ctx.input_pins.get("canada_ocl_registrations")
            or ctx.input_pins.get("canada_lobbying_registrations")
        )
        comm_pin: ConnectorInputPin | None = (
            ctx.input_pins.get("canada_ocl_communications")
            or ctx.input_pins.get("canada_lobbying_communications")
        )
        if reg_pin is None and comm_pin is None:
            raise ValueError(
                "CanadaLobbyingConnector requires 'canada_ocl_registrations' and/or "
                "'canada_ocl_communications' in ctx.input_pins"
            )

        used_pins: list[ConnectorInputPin] = []
        if reg_pin is not None:
            validate_local_path(reg_pin.path, label="canada_ocl_registrations")
            verify_input_pin(reg_pin)
            used_pins.append(reg_pin)
        if comm_pin is not None:
            validate_local_path(comm_pin.path, label="canada_ocl_communications")
            verify_input_pin(comm_pin)
            used_pins.append(comm_pin)

        # Compact tuple storage for entity_obs (avoids 219K 17-key Python dicts in RAM!).
        # Tuple fields: (entity_kind, anchor_system, anchor_identifier, canonical_name,
        #                normalized_name, role_or_kind, state, country, source_sha256, evidence_locator)
        entity_obs_by_key: dict[
            str, tuple[str, str, str, str, str, str, str | None, str, str, str]
        ] = {}
        label_by_key: dict[tuple[str, str, str, str], tuple[str, str]] = {}

        def _add_obs(
            *,
            obs_key: str,
            entity_kind: str,
            anchor_system: str,
            anchor_identifier: str,
            canonical_name: str,
            role_or_kind: str,
            state: str | None,
            country: str,
            pin_sha: str,
            ev_locator: str,
        ) -> None:
            if obs_key in entity_obs_by_key:
                return
            norm = normalize_name(canonical_name) or canonical_name.lower()
            entity_obs_by_key[obs_key] = (
                entity_kind,
                anchor_system,
                anchor_identifier,
                canonical_name,
                norm,
                role_or_kind,
                state,
                country,
                pin_sha,
                ev_locator,
            )

        def _add_alias(
            *,
            entity_kind: str,
            anchor_system: str,
            anchor_identifier: str,
            alias_label: str,
            canonical_name: str,
            pin_sha: str,
        ) -> None:
            if not alias_label or normalize_name(alias_label) == normalize_name(canonical_name):
                return
            lkey = (anchor_system, anchor_identifier, "alias", alias_label)
            if lkey not in label_by_key:
                label_by_key[lkey] = (entity_kind, pin_sha)

        # Stage & aggregate all relationships in an on-disk SQLite scratch DB (~16 MiB cache,
        # zero DuckDB buffer-pool overlap with PyArrow -> peak RSS stays well below 2 GiB!).
        ctx.scratch_dir.mkdir(parents=True, exist_ok=True)
        stage_db = ctx.scratch_dir / "canada_ocl_rel_stage.sqlite"
        if stage_db.is_symlink():
            raise ValueError(f"canada_lobbying: refusing symlink scratch database: {stage_db}")
        stage_db.unlink(missing_ok=True)
        sql_con = sqlite3.connect(str(stage_db))
        try:
            sql_con.execute("PRAGMA journal_mode = OFF")
            sql_con.execute("PRAGMA synchronous = OFF")
            sql_con.execute("PRAGMA temp_store = FILE")
            sql_con.execute("PRAGMA cache_size = -16000")
            sql_con.execute(
                """
                CREATE TABLE rel_stage (
                    seq INTEGER PRIMARY KEY,
                    relationship_type TEXT NOT NULL,
                    subject_kind TEXT NOT NULL,
                    subject_system TEXT NOT NULL,
                    subject_identifier TEXT NOT NULL,
                    object_kind TEXT NOT NULL,
                    object_system TEXT NOT NULL,
                    object_identifier TEXT NOT NULL,
                    object_mention_text TEXT,
                    valid_from INTEGER NOT NULL,
                    valid_through INTEGER,
                    first_observed_on INTEGER,
                    last_observed_on INTEGER,
                    obs_count INTEGER NOT NULL,
                    role_detail TEXT,
                    evidence_locator TEXT NOT NULL,
                    assertion_basis TEXT NOT NULL,
                    source_sha256 TEXT NOT NULL
                )
                """
            )
            sql_con.execute(
                """
                CREATE TABLE reg_inst_stage (
                    seq INTEGER PRIMARY KEY,
                    subject_system TEXT NOT NULL,
                    subject_identifier TEXT NOT NULL,
                    object_identifier TEXT NOT NULL,
                    object_mention_text TEXT NOT NULL,
                    valid_from INTEGER NOT NULL,
                    valid_through INTEGER,
                    last_observed_on INTEGER NOT NULL,
                    evidence_locator TEXT NOT NULL,
                    source_sha256 TEXT NOT NULL
                )
                """
            )
            pending_rel: list[tuple[Any, ...]] = []
            pending_inst: list[tuple[Any, ...]] = []
            seq_num = 0
            inst_seq_num = 0

            def _flush_rel() -> None:
                if not pending_rel:
                    return
                sql_con.executemany(
                    "INSERT INTO rel_stage VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    pending_rel,
                )
                pending_rel.clear()

            def _flush_inst() -> None:
                if not pending_inst:
                    return
                sql_con.executemany(
                    "INSERT INTO reg_inst_stage VALUES (?,?,?,?,?,?,?,?,?,?)",
                    pending_inst,
                )
                pending_inst.clear()

            def _stage_rel(
                *,
                relationship_type: str,
                subject_kind: str,
                subject_system: str,
                subject_identifier: str,
                object_kind: str,
                object_system: str,
                object_identifier: str,
                object_mention_text: str | None,
                valid_from: date,
                valid_through: date | None,
                first_observed_on: date,
                last_observed_on: date,
                role_detail: str | None,
                evidence_locator: str,
                assertion_basis: str,
                source_sha256: str,
            ) -> None:
                nonlocal seq_num
                seq_num += 1
                pending_rel.append(
                    (
                        seq_num,
                        relationship_type,
                        subject_kind,
                        subject_system,
                        subject_identifier,
                        object_kind,
                        object_system,
                        object_identifier,
                        object_mention_text,
                        _date_to_days(valid_from),
                        _date_to_days(valid_through),
                        _date_to_days(first_observed_on),
                        _date_to_days(last_observed_on),
                        1,
                        role_detail,
                        evidence_locator,
                        assertion_basis,
                        source_sha256,
                    )
                )
                if len(pending_rel) >= _SQLITE_BATCH_SIZE:
                    _flush_rel()

            # Track compact registration metadata (cleared before opening communications ZIP!).
            # reg_meta stores compact 4-tuples: (client_anchor_id, firm_anchor_id, eff_dt, end_dt).
            reg_meta: dict[str, tuple[str | None, str | None, date, date | None]] = {}
            profile_to_client: dict[str, tuple[str, date, date | None]] = {}
            rgstrnt_to_firm: dict[str, tuple[str, date, date | None]] = {}
            poh_by_lobbyist: dict[str, str] = {}

            if reg_pin is not None:
                if not zipfile.is_zipfile(reg_pin.path):
                    raise ValueError(
                        f"canada_ocl_registrations must be a ZIP archive: {reg_pin.path.name}"
                    )
                pin_sha = reg_pin.sha256
                reg_label = f"canada_ocl_registrations:{reg_pin.path.name}"
                with zipfile.ZipFile(reg_pin.path, "r") as zf:
                    reg_infos = validate_zip_archive(zf, label=reg_label)

                    # 1. Public Office Holder history (scrubbed for contact PII)
                    for idx_map, row in _iter_zip_csv_indexed(
                        zf, "Registration_PublicOfficeExport.csv", infos=reg_infos, label=reg_label
                    ):
                        lid = _idx_cell(row, idx_map.get("LOBBYIST_ID_LOBBYISTE"))
                        if not lid or lid in poh_by_lobbyist:
                            continue
                        title = scrub_ocl_contact_pii(_idx_cell(row, idx_map.get("TITLE_TITRE")))
                        inst = scrub_ocl_contact_pii(_idx_cell(row, idx_map.get("INSTITUTION")))
                        dpoh = _idx_cell(row, idx_map.get("DPOH_IND_TCPD"))
                        summary = " / ".join(p for p in (title, inst) if p)
                        if summary:
                            tag = "former_dpoh" if dpoh.upper() == "Y" else "former_poh"
                            poh_by_lobbyist[lid] = f"{tag}:{summary}"[:160]

                    # 2. Primary registrations (indexed reader, NEVER touching the 7 PII columns!)
                    for idx_map, row in _iter_zip_csv_indexed(
                        zf, "Registration_PrimaryExport.csv", infos=reg_infos, label=reg_label
                    ):
                        reg_id = _idx_cell(row, idx_map.get("REG_ID_ENR"))
                        reg_type = _idx_cell(row, idx_map.get("REG_TYPE_ENR"))
                        reg_num = _idx_cell(row, idx_map.get("REG_NUM_ENR"))
                        client_num = _idx_cell(row, idx_map.get("CLIENT_ORG_CORP_NUM"))
                        profile_id = _idx_cell(
                            row,
                            idx_map.get("CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP"),
                        )
                        rgstrnt_num = _idx_cell(row, idx_map.get("RGSTRNT_NUM_DECLARANT"))

                        en_client = _idx_cell(row, idx_map.get("EN_CLIENT_ORG_CORP_NM_AN"))
                        fr_client = _idx_cell(row, idx_map.get("FR_CLIENT_ORG_CORP_NM"))
                        client_name = en_client or fr_client
                        en_firm = _idx_cell(row, idx_map.get("EN_FIRM_NM_FIRME_AN"))
                        fr_firm = _idx_cell(row, idx_map.get("FR_FIRM_NM_FIRME"))
                        firm_name = en_firm or fr_firm

                        eff_dt = (
                            _parse_ocl_date(_idx_cell(row, idx_map.get("EFFECTIVE_DATE_VIGUEUR")))
                            or _parse_ocl_date(
                                _idx_cell(row, idx_map.get("POSTED_DATE_PUBLICATION"))
                            )
                            or ctx.as_of
                        )
                        end_dt = _parse_ocl_date(_idx_cell(row, idx_map.get("END_DATE_FIN")))
                        if end_dt is not None and end_dt < eff_dt:
                            end_dt = None
                        first_obs = _bounded_first_observed(eff_dt, ctx.as_of)
                        last_obs = _bounded_last_observed(eff_dt, end_dt, ctx.as_of)

                        loc_meta: dict[str, Any] = {
                            "jurisdiction": "CA-FED",
                            "source": "canada_ocl_registrations",
                            "reg_id": reg_id,
                            "reg_type": reg_type,
                        }
                        if reg_num:
                            loc_meta["reg_num"] = reg_num
                        ev_locator = (
                            f"spicy-regs:state_lobbying@sha256:{pin_sha}#{compact_json(loc_meta)}"
                        )

                        client_anchor_id: str | None = None
                        if _is_clean_org_name(client_name):
                            client_anchor_id = _ocl_client_id(
                                client_num, normalize_name(client_name)
                            )
                            _add_obs(
                                obs_key=f"ca-ocl-client:{client_anchor_id}",
                                entity_kind="organization",
                                anchor_system="state_lobbying_client",
                                anchor_identifier=client_anchor_id,
                                canonical_name=client_name,
                                role_or_kind="lobbying_client",
                                state=None,
                                country="CA",
                                pin_sha=pin_sha,
                                ev_locator=ev_locator,
                            )
                            if en_client and fr_client:
                                _add_alias(
                                    entity_kind="organization",
                                    anchor_system="state_lobbying_client",
                                    anchor_identifier=client_anchor_id,
                                    alias_label=fr_client,
                                    canonical_name=client_name,
                                    pin_sha=pin_sha,
                                )
                            if profile_id and profile_id not in profile_to_client:
                                profile_to_client[profile_id] = (client_anchor_id, eff_dt, end_dt)

                        firm_anchor_id: str | None = None
                        if reg_type == "1" and _is_clean_org_name(firm_name):
                            firm_anchor_id = _ocl_firm_id(normalize_name(firm_name))
                            _add_obs(
                                obs_key=f"ca-ocl-firm:{firm_anchor_id}",
                                entity_kind="organization",
                                anchor_system="state_lobbying_firm",
                                anchor_identifier=firm_anchor_id,
                                canonical_name=firm_name,
                                role_or_kind="lobbying_firm",
                                state=None,
                                country="CA",
                                pin_sha=pin_sha,
                                ev_locator=ev_locator,
                            )
                            if en_firm and fr_firm:
                                _add_alias(
                                    entity_kind="organization",
                                    anchor_system="state_lobbying_firm",
                                    anchor_identifier=firm_anchor_id,
                                    alias_label=fr_firm,
                                    canonical_name=firm_name,
                                    pin_sha=pin_sha,
                                )
                            if rgstrnt_num and rgstrnt_num not in rgstrnt_to_firm:
                                rgstrnt_to_firm[rgstrnt_num] = (firm_anchor_id, eff_dt, end_dt)

                        if firm_anchor_id and client_anchor_id:
                            _stage_rel(
                                relationship_type="canada_lobbies_for",
                                subject_kind="organization",
                                subject_system="state_lobbying_firm",
                                subject_identifier=firm_anchor_id,
                                object_kind="organization",
                                object_system="state_lobbying_client",
                                object_identifier=client_anchor_id,
                                object_mention_text=None,
                                valid_from=eff_dt,
                                valid_through=end_dt,
                                first_observed_on=first_obs,
                                last_observed_on=last_obs,
                                role_detail=(
                                    f"jurisdiction=CA-FED;reg_num={reg_num}"
                                    if reg_num
                                    else "jurisdiction=CA-FED"
                                ),
                                evidence_locator=ev_locator,
                                assertion_basis="publisher_stated",
                                source_sha256=pin_sha,
                            )

                        reg_person = _is_clean_person_name(
                            _idx_cell(row, idx_map.get("RGSTRNT_1ST_NM_PRENOM_DCLRNT")),
                            _idx_cell(row, idx_map.get("RGSTRNT_LAST_NM_DCLRNT")),
                        )
                        if reg_type == "1" and reg_person:
                            lob_id = _ocl_lobbyist_id(
                                rgstrnt_num, normalize_name(reg_person)
                            )
                            _add_obs(
                                obs_key=f"ca-ocl-lobbyist:{lob_id}",
                                entity_kind="person",
                                anchor_system="state_lobbyist",
                                anchor_identifier=lob_id,
                                canonical_name=reg_person,
                                role_or_kind="lobbyist",
                                state=None,
                                country="CA",
                                pin_sha=pin_sha,
                                ev_locator=ev_locator,
                            )
                            target_sys, target_id = (
                                ("state_lobbying_firm", firm_anchor_id)
                                if firm_anchor_id
                                else (
                                    ("state_lobbying_client", client_anchor_id)
                                    if client_anchor_id
                                    else ("", "")
                                )
                            )
                            if target_sys and target_id:
                                _stage_rel(
                                    relationship_type="canada_lobbyist_at",
                                    subject_kind="person",
                                    subject_system="state_lobbyist",
                                    subject_identifier=lob_id,
                                    object_kind="organization",
                                    object_system=target_sys,
                                    object_identifier=target_id,
                                    object_mention_text=None,
                                    valid_from=eff_dt,
                                    valid_through=end_dt,
                                    first_observed_on=first_obs,
                                    last_observed_on=last_obs,
                                    role_detail="jurisdiction=CA-FED;role=consultant_registrant",
                                    evidence_locator=ev_locator,
                                    assertion_basis="publisher_stated",
                                    source_sha256=pin_sha,
                                )

                        if reg_id:
                            reg_meta[reg_id] = (
                                client_anchor_id,
                                firm_anchor_id,
                                eff_dt,
                                end_dt,
                            )

                    # 3. Consultant & In-House Lobbyists (indexed reader)
                    for member_csv, first_col, last_col, role_label in (
                        (
                            "Registration_ConsultantLobbyistsExport.csv",
                            "LBBYST_1ST_NM_PRENOM_LBBYST",
                            "LBBYST_LAST_NM_LBBYST",
                            "consultant_lobbyist",
                        ),
                        (
                            "Registration_InHouseLobbyistsExport.csv",
                            "LBBYST_FIRST_NM_PRENOM_LBBYST",
                            "LBBYST_LAST_NM_LBBYST",
                            "in_house_lobbyist",
                        ),
                    ):
                        for idx_map, row in _iter_zip_csv_indexed(
                            zf, member_csv, infos=reg_infos, label=reg_label
                        ):
                            person_name = _is_clean_person_name(
                                _idx_cell(row, idx_map.get(first_col)),
                                _idx_cell(row, idx_map.get(last_col)),
                            )
                            if not person_name:
                                continue
                            raw_lid = _idx_cell(row, idx_map.get("LBBYST_ID_LBBYST"))
                            lob_id = _ocl_lobbyist_id(raw_lid, normalize_name(person_name))
                            prof_id = _idx_cell(
                                row,
                                idx_map.get("CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP"),
                            )
                            rg_num = _idx_cell(row, idx_map.get("RGSTRNT_NUM_DECLARANT"))
                            loc_meta = {
                                "jurisdiction": "CA-FED",
                                "source": member_csv,
                                "lobbyist_id": raw_lid,
                            }
                            ev_locator = (
                                f"spicy-regs:state_lobbying@sha256:{pin_sha}#{compact_json(loc_meta)}"
                            )
                            _add_obs(
                                obs_key=f"ca-ocl-lobbyist:{lob_id}",
                                entity_kind="person",
                                anchor_system="state_lobbyist",
                                anchor_identifier=lob_id,
                                canonical_name=person_name,
                                role_or_kind="lobbyist",
                                state=None,
                                country="CA",
                                pin_sha=pin_sha,
                                ev_locator=ev_locator,
                            )

                            target_sys, target_id, t_from, t_to = "", "", ctx.as_of, None
                            if rg_num and rg_num in rgstrnt_to_firm:
                                target_sys = "state_lobbying_firm"
                                target_id, t_from, t_to = rgstrnt_to_firm[rg_num]
                            elif prof_id and prof_id in profile_to_client:
                                target_sys = "state_lobbying_client"
                                target_id, t_from, t_to = profile_to_client[prof_id]

                            if target_sys and target_id:
                                pos_title = scrub_ocl_contact_pii(
                                    _idx_cell(row, idx_map.get("LBBYST_POSITION_POSTE_LBBYST"))
                                )
                                poh_note = poh_by_lobbyist.get(raw_lid, "")
                                detail_parts = [
                                    f"jurisdiction=CA-FED;role={role_label}",
                                    f"position={pos_title}" if pos_title else "",
                                    poh_note,
                                ]
                                _stage_rel(
                                    relationship_type="canada_lobbyist_at",
                                    subject_kind="person",
                                    subject_system="state_lobbyist",
                                    subject_identifier=lob_id,
                                    object_kind="organization",
                                    object_system=target_sys,
                                    object_identifier=target_id,
                                    object_mention_text=None,
                                    valid_from=t_from,
                                    valid_through=t_to,
                                    first_observed_on=_bounded_first_observed(t_from, ctx.as_of),
                                    last_observed_on=_bounded_last_observed(t_from, t_to, ctx.as_of),
                                    role_detail=";".join(p for p in detail_parts if p)[:500],
                                    evidence_locator=ev_locator,
                                    assertion_basis="publisher_stated",
                                    source_sha256=pin_sha,
                                )

                    # 4. Beneficiaries (indexed reader + fail-closed natural-person/BNF_TYPE=4 PII strip!)
                    for idx_map, row in _iter_zip_csv_indexed(
                        zf, "Registration_BeneficiariesExport.csv", infos=reg_infos, label=reg_label
                    ):
                        bnf_type = _idx_cell(row, idx_map.get("BNF_TYPE"))
                        en_bnf = _idx_cell(row, idx_map.get("EN_BNF_NM_AN"))
                        fr_bnf = _idx_cell(row, idx_map.get("FR_BNF_NM"))
                        if is_non_corporate_beneficiary(
                            {
                                "BNF_TYPE": bnf_type,
                                "EN_BNF_NM_AN": en_bnf,
                                "FR_BNF_NM": fr_bnf,
                            }
                        ):
                            # Non-corporate / titled natural person: never minted as public organization!
                            # (Note: STREET_RUE_1/2 and POST_CODE_POSTAL are never read or emitted.)
                            continue
                        bnf_name = en_bnf or fr_bnf
                        if not _is_clean_org_name(bnf_name):
                            continue
                        bnf_id = _ocl_beneficiary_id(normalize_name(bnf_name))
                        prov = _idx_cell(row, idx_map.get("PROV_STATE_PROV_ETAT")).upper()
                        state_val = prov if _PROV_STATE_2_RE.fullmatch(prov) else None
                        country_val = _normalize_country_iso2(
                            _idx_cell(row, idx_map.get("COUNTRY_PAYS"))
                        )
                        reg_id = _idx_cell(row, idx_map.get("REG_ID_ENR"))
                        loc_meta = {
                            "jurisdiction": "CA-FED",
                            "source": "Registration_BeneficiariesExport.csv",
                            "reg_id": reg_id,
                            "bnf_type": bnf_type,
                        }
                        ev_locator = (
                            f"spicy-regs:state_lobbying@sha256:{pin_sha}#{compact_json(loc_meta)}"
                        )
                        _add_obs(
                            obs_key=f"ca-ocl-bnf:{bnf_id}",
                            entity_kind="organization",
                            anchor_system="state_lobbying_client",
                            anchor_identifier=bnf_id,
                            canonical_name=bnf_name,
                            role_or_kind="lobbying_beneficiary",
                            state=state_val,
                            country=country_val,
                            pin_sha=pin_sha,
                            ev_locator=ev_locator,
                        )
                        if en_bnf and fr_bnf:
                            _add_alias(
                                entity_kind="organization",
                                anchor_system="state_lobbying_client",
                                anchor_identifier=bnf_id,
                                alias_label=fr_bnf,
                                canonical_name=bnf_name,
                                pin_sha=pin_sha,
                            )
                        rmeta = reg_meta.get(reg_id)
                        if rmeta is not None and rmeta[1] is not None:
                            _, firm_anchor_id, eff_dt, end_dt = rmeta
                            _stage_rel(
                                relationship_type="canada_lobbies_for",
                                subject_kind="organization",
                                subject_system="state_lobbying_firm",
                                subject_identifier=firm_anchor_id,
                                object_kind="organization",
                                object_system="state_lobbying_client",
                                object_identifier=bnf_id,
                                object_mention_text=None,
                                valid_from=eff_dt,
                                valid_through=end_dt,
                                first_observed_on=_bounded_first_observed(eff_dt, ctx.as_of),
                                last_observed_on=_bounded_last_observed(eff_dt, end_dt, ctx.as_of),
                                role_detail=f"jurisdiction=CA-FED;beneficiary_type={bnf_type}",
                                evidence_locator=ev_locator,
                                assertion_basis="publisher_stated",
                                source_sha256=pin_sha,
                            )

                    # 5. Targeted Government Institutions (indexed reader + memoized handles)
                    inst_mention_cache: dict[str, tuple[str, str] | None] = {}

                    def _cached_inst_mention(raw_inst: str) -> tuple[str, str] | None:
                        if raw_inst in inst_mention_cache:
                            return inst_mention_cache[raw_inst]
                        cleaned = clean_ocl_text(raw_inst)
                        norm_i = normalize_name(cleaned) if cleaned else ""
                        res = (
                            (mention_identifier("ca-ocl-inst", norm_i), cleaned)
                            if (cleaned and norm_i)
                            else None
                        )
                        inst_mention_cache[raw_inst] = res
                        return res

                    gov_loc_prefix = f"spicy-regs:state_lobbying@sha256:{pin_sha}#reg_inst:"
                    for idx_map, row in _iter_zip_csv_indexed(
                        zf, "Registration_GovernmentInstExport.csv", infos=reg_infos, label=reg_label
                    ):
                        reg_i = idx_map.get("REG_ID_ENR")
                        inst_i = idx_map.get("INSTITUTION")
                        if (
                            reg_i is None
                            or inst_i is None
                            or reg_i >= len(row)
                            or inst_i >= len(row)
                        ):
                            continue
                        reg_id = clean_ocl_text(row[reg_i])
                        if not reg_id or reg_id not in reg_meta:
                            continue
                        c_anchor, f_anchor, eff_dt, end_dt = reg_meta[reg_id]
                        subj_sys, subj_id = (
                            ("state_lobbying_client", c_anchor)
                            if c_anchor
                            else (("state_lobbying_firm", f_anchor) if f_anchor else ("", ""))
                        )
                        if not subj_sys or not subj_id:
                            continue
                        cached_inst = _cached_inst_mention(row[inst_i])
                        if cached_inst is None:
                            continue
                        inst_mention, inst = cached_inst
                        ev_locator = f"{gov_loc_prefix}{reg_id}"
                        inst_seq_num += 1
                        pending_inst.append(
                            (
                                inst_seq_num,
                                subj_sys,
                                subj_id,
                                inst_mention,
                                inst,
                                _date_to_days(eff_dt),
                                _date_to_days(end_dt),
                                _date_to_days(_bounded_last_observed(eff_dt, end_dt, ctx.as_of)),
                                ev_locator,
                                pin_sha,
                            )
                        )
                        if len(pending_inst) >= _SQLITE_BATCH_SIZE:
                            _flush_inst()
                    inst_mention_cache.clear()

            # Flush & consolidate registration-target-institution version amendments across
            # OCL registration versions (collapsing 1.9M redundant version-amendment rows into
            # continuous (subject, institution) spans with exact MIN(valid_from), MAX(valid_through),
            # and observation_count!), then free ALL registration lookup maps before communications!
            _flush_rel()
            _flush_inst()
            if inst_seq_num > 0:
                sql_con.execute(
                    """
                    CREATE TABLE reg_inst_agg_keys AS
                    SELECT
                        MIN(seq) AS first_seq,
                        MIN(valid_from) AS min_valid_from,
                        CASE
                            WHEN COUNT(*) > COUNT(valid_through) THEN NULL
                            ELSE MAX(valid_through)
                        END AS max_valid_through,
                        MAX(last_observed_on) AS max_last_obs,
                        COUNT(*) AS obs_count
                    FROM reg_inst_stage
                    GROUP BY subject_system, subject_identifier, object_identifier
                    """
                )
                as_of_days = _date_to_days(ctx.as_of)
                sql_con.execute(
                    """
                    INSERT INTO rel_stage (
                        seq,
                        relationship_type,
                        subject_kind,
                        subject_system,
                        subject_identifier,
                        object_kind,
                        object_system,
                        object_identifier,
                        object_mention_text,
                        valid_from,
                        valid_through,
                        first_observed_on,
                        last_observed_on,
                        obs_count,
                        role_detail,
                        evidence_locator,
                        assertion_basis,
                        source_sha256
                    )
                    SELECT
                        ? + ROW_NUMBER() OVER (ORDER BY k.first_seq),
                        'canada_lobbied_institution',
                        'organization',
                        s.subject_system,
                        s.subject_identifier,
                        'organization',
                        'org_mention',
                        s.object_identifier,
                        s.object_mention_text,
                        k.min_valid_from,
                        k.max_valid_through,
                        CASE
                            WHEN k.min_valid_from IS NOT NULL AND k.min_valid_from > ? THEN ?
                            ELSE k.min_valid_from
                        END,
                        k.max_last_obs,
                        k.obs_count,
                        'jurisdiction=CA-FED;channel=registration_target_institution',
                        s.evidence_locator,
                        'publisher_stated_name_endpoint',
                        s.source_sha256
                    FROM reg_inst_agg_keys AS k
                    JOIN reg_inst_stage AS s ON s.seq = k.first_seq
                    """,
                    (seq_num, as_of_days, as_of_days),
                )
                added_inst = sql_con.execute("SELECT COUNT(*) FROM reg_inst_agg_keys").fetchone()[0]
                seq_num += int(added_inst)
                sql_con.execute("DROP TABLE reg_inst_agg_keys")
                sql_con.execute("DROP TABLE reg_inst_stage")
                sql_con.commit()

            reg_meta.clear()
            profile_to_client.clear()
            rgstrnt_to_firm.clear()
            poh_by_lobbyist.clear()
            gc.collect()

            # 6. Monthly DPOH Communication Logs (communications_ocl_cal.zip)
            if comm_pin is not None:
                if not zipfile.is_zipfile(comm_pin.path):
                    raise ValueError(
                        f"canada_ocl_communications must be a ZIP archive: {comm_pin.path.name}"
                    )
                c_sha = comm_pin.sha256
                comm_label = f"canada_ocl_communications:{comm_pin.path.name}"
                comm_inst_cache: dict[str, tuple[str, str] | None] = {}
                with zipfile.ZipFile(comm_pin.path, "r") as zf:
                    comm_infos = validate_zip_archive(zf, label=comm_label)
                    dpoh_by_comlog: dict[str, list[tuple[str, str, str]]] = {}
                    for idx_map, row in _iter_zip_csv_indexed(
                        zf, "Communication_DpohExport.csv", infos=comm_infos, label=comm_label
                    ):
                        cid_i = idx_map.get("COMLOG_ID")
                        inst_i = idx_map.get("INSTITUTION")
                        if (
                            cid_i is None
                            or inst_i is None
                            or cid_i >= len(row)
                            or inst_i >= len(row)
                        ):
                            continue
                        comlog_id = clean_ocl_text(row[cid_i])
                        raw_inst = row[inst_i]
                        if not comlog_id or not raw_inst:
                            continue
                        if raw_inst in comm_inst_cache:
                            inst_hit = comm_inst_cache[raw_inst]
                        else:
                            inst_clean = clean_ocl_text(raw_inst)
                            norm_i = normalize_name(inst_clean) if inst_clean else ""
                            inst_hit = (
                                (mention_identifier("ca-ocl-inst", norm_i), inst_clean)
                                if (inst_clean and norm_i)
                                else None
                            )
                            comm_inst_cache[raw_inst] = inst_hit
                        if inst_hit is None:
                            continue
                        inst_mention, inst_clean = inst_hit
                        title_i = idx_map.get("DPOH_TITLE_TITRE_TCPD")
                        fn_i = idx_map.get("DPOH_FIRST_NM_PRENOM_TCPD")
                        ln_i = idx_map.get("DPOH_LAST_NM_TCPD")
                        title = (
                            scrub_ocl_contact_pii(row[title_i])
                            if (title_i is not None and title_i < len(row))
                            else ""
                        )
                        dpoh_name = _is_clean_person_name(
                            row[fn_i] if (fn_i is not None and fn_i < len(row)) else "",
                            row[ln_i] if (ln_i is not None and ln_i < len(row)) else "",
                        )
                        dpoh_desc = scrub_ocl_contact_pii(
                            " - ".join(p for p in (dpoh_name, title) if p)
                        )
                        dpoh_by_comlog.setdefault(comlog_id, []).append(
                            (inst_mention, inst_clean, dpoh_desc)
                        )

                    for idx_map, row in _iter_zip_csv_indexed(
                        zf, "Communication_PrimaryExport.csv", infos=comm_infos, label=comm_label
                    ):
                        cid_i = idx_map.get("COMLOG_ID")
                        if cid_i is None or cid_i >= len(row):
                            continue
                        comlog_id = clean_ocl_text(row[cid_i])
                        dpoh_entries = dpoh_by_comlog.get(comlog_id)
                        if not comlog_id or not dpoh_entries:
                            continue

                        client_num = _idx_cell(row, idx_map.get("CLIENT_ORG_CORP_NUM"))
                        en_client = _idx_cell(row, idx_map.get("EN_CLIENT_ORG_CORP_NM_AN"))
                        fr_client = _idx_cell(row, idx_map.get("FR_CLIENT_ORG_CORP_NM"))
                        client_name = en_client or fr_client
                        if not _is_clean_org_name(client_name):
                            continue
                        comm_dt = (
                            _parse_ocl_date(_idx_cell(row, idx_map.get("COMM_DATE")))
                            or _parse_ocl_date(
                                _idx_cell(row, idx_map.get("POSTED_DATE_PUBLICATION"))
                            )
                            or ctx.as_of
                        )
                        comm_obs_dt = _bounded_first_observed(comm_dt, ctx.as_of)
                        client_anchor_id = _ocl_client_id(
                            client_num, normalize_name(client_name)
                        )
                        obs_key = f"ca-ocl-client:{client_anchor_id}"
                        ev_locator = f"spicy-regs:state_lobbying@sha256:{c_sha}#comlog:{comlog_id}"
                        if obs_key not in entity_obs_by_key:
                            _add_obs(
                                obs_key=obs_key,
                                entity_kind="organization",
                                anchor_system="state_lobbying_client",
                                anchor_identifier=client_anchor_id,
                                canonical_name=client_name,
                                role_or_kind="lobbying_client",
                                state=None,
                                country="CA",
                                pin_sha=c_sha,
                                ev_locator=ev_locator,
                            )
                        for inst_mention, inst_clean, dpoh_desc in dpoh_entries:
                            role_detail = (
                                f"jurisdiction=CA-FED;channel=dpoh_communication;dpoh={dpoh_desc}"
                                if dpoh_desc
                                else "jurisdiction=CA-FED;channel=dpoh_communication"
                            )[:500]
                            _stage_rel(
                                relationship_type="canada_lobbied_institution",
                                subject_kind="organization",
                                subject_system="state_lobbying_client",
                                subject_identifier=client_anchor_id,
                                object_kind="organization",
                                object_system="org_mention",
                                object_identifier=inst_mention,
                                object_mention_text=inst_clean,
                                valid_from=comm_dt,
                                valid_through=comm_dt,
                                first_observed_on=comm_obs_dt,
                                last_observed_on=comm_obs_dt,
                                role_detail=role_detail,
                                evidence_locator=ev_locator,
                                assertion_basis="publisher_stated_name_endpoint",
                                source_sha256=c_sha,
                            )

                    dpoh_by_comlog.clear()
                    comm_inst_cache.clear()
                    gc.collect()

            _flush_rel()
            sql_con.commit()

            # Build entity_obs & label_claim directly into Arrow and free Python dicts BEFORE streaming rel_claim!
            if entity_obs_by_key:
                sorted_obs_keys = sorted(entity_obs_by_key)
                n_obs = len(sorted_obs_keys)
                obs_cols: dict[str, list[Any]] = {
                    "obs_key": sorted_obs_keys,
                    "entity_kind": [],
                    "anchor_system": [],
                    "anchor_identifier": [],
                    "canonical_name": [],
                    "normalized_name": [],
                    "role_or_kind": [],
                    "parent_anchor_system": [None] * n_obs,
                    "parent_anchor_identifier": [None] * n_obs,
                    "state": [],
                    "country": [],
                    "birth_year": [None] * n_obs,
                    "status": ["active"] * n_obs,
                    "audience": ["publishable"] * n_obs,
                    "mint_tier": ["tier2_ref"] * n_obs,
                    "source_sha256": [],
                    "evidence_locator": [],
                }
                for k in sorted_obs_keys:
                    ek, asys, aid, cname, nname, rok, st, ctry, psha, loc = entity_obs_by_key[k]
                    obs_cols["entity_kind"].append(ek)
                    obs_cols["anchor_system"].append(asys)
                    obs_cols["anchor_identifier"].append(aid)
                    obs_cols["canonical_name"].append(cname)
                    obs_cols["normalized_name"].append(nname)
                    obs_cols["role_or_kind"].append(rok)
                    obs_cols["state"].append(st)
                    obs_cols["country"].append(ctry)
                    obs_cols["source_sha256"].append(psha)
                    obs_cols["evidence_locator"].append(loc)
                entity_obs_by_key.clear()
                entity_obs_table = pa.Table.from_pydict(obs_cols, schema=ENTITY_OBS_SCHEMA)
                obs_cols.clear()
            else:
                entity_obs_table = ENTITY_OBS_SCHEMA.empty_table()

            if label_by_key:
                label_rows = [
                    {
                        "entity_kind": ek,
                        "anchor_system": asys,
                        "anchor_identifier": aid,
                        "label_kind": lkind,
                        "label": lbl,
                        "tenure": 0,
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": psha,
                    }
                    for (asys, aid, lkind, lbl), (ek, psha) in sorted(label_by_key.items())
                ]
                label_by_key.clear()
                label_table = table_from_rows(label_rows, LABEL_CLAIM_SCHEMA)
                label_rows.clear()
            else:
                label_table = LABEL_CLAIM_SCHEMA.empty_table()

            gc.collect()

            if seq_num == 0:
                rel_table = REL_CLAIM_SCHEMA.empty_table()
            else:
                sql_con.execute(
                    """
                    CREATE TABLE rel_agg_keys AS
                    SELECT
                        MIN(seq) AS first_seq,
                        SUM(obs_count) AS observation_count,
                        CASE
                            WHEN COUNT(*) > COUNT(valid_through) THEN NULL
                            ELSE MAX(valid_through)
                        END AS valid_through,
                        MIN(first_observed_on) AS first_observed_on,
                        MAX(last_observed_on) AS last_observed_on
                    FROM rel_stage
                    GROUP BY
                        relationship_type,
                        subject_system,
                        subject_identifier,
                        object_system,
                        object_identifier,
                        valid_from
                    """
                )
                cur = sql_con.execute(
                    """
                    SELECT
                        s.relationship_type,
                        s.subject_kind,
                        s.subject_system,
                        s.subject_identifier,
                        s.object_kind,
                        s.object_system,
                        s.object_identifier,
                        s.object_mention_text,
                        s.valid_from,
                        k.valid_through,
                        k.first_observed_on,
                        k.last_observed_on,
                        k.observation_count,
                        s.role_detail,
                        s.evidence_locator,
                        s.assertion_basis,
                        s.source_sha256
                    FROM rel_agg_keys AS k
                    JOIN rel_stage AS s ON s.seq = k.first_seq
                    ORDER BY
                        s.relationship_type,
                        s.subject_system,
                        s.subject_identifier,
                        s.object_system,
                        s.object_identifier,
                        s.valid_from
                    """
                )
                rel_table = _sqlite_ocl_rows_to_arrow_table(cur)
                cur.close()
        finally:
            sql_con.close()
            stage_db.unlink(missing_ok=True)
            gc.collect()

        out = ConnectorOutput(
            entity_obs=entity_obs_table,
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=rel_table,
            label_claim=label_table,
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=tuple(used_pins),
        )
        validate_arrow_table_schema(
            out.entity_obs, ENTITY_OBS_SCHEMA, label="canada_lobbying.entity_obs"
        )
        validate_arrow_table_schema(
            out.id_claim, ID_CLAIM_SCHEMA, label="canada_lobbying.id_claim"
        )
        validate_arrow_table_schema(
            out.rel_claim, REL_CLAIM_SCHEMA, label="canada_lobbying.rel_claim"
        )
        validate_arrow_table_schema(
            out.label_claim, LABEL_CLAIM_SCHEMA, label="canada_lobbying.label_claim"
        )
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="canada_lobbying.judgement_or_queue",
        )
        return out


__all__ = [
    "BENEFICIARY_NON_CORPORATE_STRIPPED_COLUMNS",
    "CANADA_OCL_ASSERTER",
    "CANADA_OCL_METHOD_VERSION",
    "CORPORATE_BNF_TYPES",
    "PRIMARY_STRIPPED_PII_COLUMNS",
    "CanadaLobbyingConnector",
    "clean_ocl_text",
    "is_non_corporate_beneficiary",
    "scrub_ocl_contact_pii",
    "strip_canada_beneficiary_row",
    "strip_canada_primary_row",
]
