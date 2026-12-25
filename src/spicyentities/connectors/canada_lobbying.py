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
2. **Non-corporate beneficiary residential PII strip:**
   in ``Registration_BeneficiariesExport.csv``, strips ``STREET_RUE_1``,
   ``STREET_RUE_2``, and ``POST_CODE_POSTAL`` on all non-corporate rows
   (e.g., individual natural persons under ``BNF_TYPE = '4'`` — *"Person or
   organization with a direct interest"* — or any non-corporate name), and
   excludes natural-person beneficiaries from public organization minting.
3. **Encoding & literal-``'null'`` normalization:**
   repairs leaked ``cp1252`` C1 smart-quote bytes (``0x92``) and NBSP (``\\xa0``),
   and normalizes OCL's literal 4-character ``'null'`` sentinel to empty/``None``.
4. **Canonical schema alignment:**
   emits Canada OCL firms (``state_lobbying_firm`` ``slob-firm:ca:ocl-...``),
   corporate clients & corporate beneficiaries (``state_lobbying_client``
   ``slob-client:ca:ocl-...``), registered public lobbyists (``state_lobbyist``
   ``slob-person:ca:ocl-...``), bilingual French/English aliases in
   ``label_claim``, and ``state_lobbies_for`` / ``state_lobbyist_at`` /
   ``state_lobbied_bill`` edges (including monthly DPOH communication logs)
   under registered asserter ``state-lobbying:filings``.
"""

from __future__ import annotations

import csv
import hashlib
import io
import re
import zipfile
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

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
    table_from_rows,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import NO_VALUE_NAMES, mention_identifier

CANADA_OCL_METHOD_VERSION = "canada-ocl-lobbying-connector@1.0"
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
# Mandatory 3 columns stripped on non-corporate rows in Registration_BeneficiariesExport.csv.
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
_REMOTE_URI_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+:/+|(?:md|motherduck):)")
_PROV_STATE_2_RE = re.compile(r"^[A-Z]{2}$")
_SAFE_SLUG_RE = re.compile(r"[^a-z0-9_.-]+")
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES) | frozenset({"null", "none", "n/a", "na", "nil"})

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
_PERSON_HONORIFIC_RE = re.compile(r"(?i)^(?:mr|mrs|ms|miss|dr|hon|prof|m|mme|mlle)\.?\s+")
_TWO_TO_THREE_WORD_PERSON_RE = re.compile(
    r"^[A-Za-zÀ-ÿ][A-Za-zÀ-ÿ'.-]{1,25}(?:\s+[A-Za-zÀ-ÿ][A-Za-zÀ-ÿ'.-]{0,25}){1,2}$"
)
_MIN_OCL_DATE = date(1989, 1, 1)


def _validate_local_path(path: Path | str, *, label: str) -> Path:
    raw = str(path)
    if _REMOTE_URI_RE.match(raw):
        raise ValueError(f"{label}: refusing remote URI path: {raw!r}")
    p = Path(raw)
    if p.is_symlink():
        raise ValueError(f"{label}: refusing symlink path: {p}")
    return p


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


def _parse_ocl_date(raw: object) -> date | None:
    val = clean_ocl_text(raw)
    if not val:
        return None
    return parse_iso_date(val, min_date=_MIN_OCL_DATE)


def strip_canada_primary_row(row: Mapping[str, Any]) -> dict[str, str]:
    """Strip all 7 mandatory personal/contact PII columns (plus address columns) from a primary OCL row."""
    stripped: dict[str, str] = {}
    for k, v in row.items():
        key = clean_text(k).upper()
        if not key or key in PRIMARY_STRIPPED_PII_COLUMNS or key in PRIMARY_EXTRA_ADDRESS_COLUMNS:
            continue
        stripped[key] = clean_ocl_text(v)
    return stripped


def is_non_corporate_beneficiary(row: Mapping[str, Any]) -> bool:
    """Return True if a ``Registration_BeneficiariesExport.csv`` row is non-corporate / individual.

    ``BNF_TYPE`` values: ``'1'`` (Parent company), ``'2'`` (Coalition), ``'3'`` (Subsidiary),
    ``'4'`` (Person or organization with a direct interest).
    Rows with ``BNF_TYPE == '4'`` (or outside ``{'1','2','3'}``) lacking positive corporate or
    institutional markers, or matching natural-person patterns, are classified non-corporate
    so ``STREET_RUE_1``, ``STREET_RUE_2``, and ``POST_CODE_POSTAL`` are strictly stripped.
    """
    bnf_type = clean_ocl_text(row.get("BNF_TYPE"))
    en_name = clean_ocl_text(row.get("EN_BNF_NM_AN"))
    fr_name = clean_ocl_text(row.get("FR_BNF_NM"))
    combined = " ".join(p for p in (en_name, fr_name) if p)
    if not combined:
        return True
    if _PERSON_HONORIFIC_RE.match(en_name or fr_name):
        return True
    if _CORP_INSTITUTIONAL_RE.search(combined):
        return False
    if bnf_type not in CORPORATE_BNF_TYPES:
        return True
    # Even inside BNF_TYPE 1..3, flag obvious bare 2-word natural-person names containing comma "Last, First".
    primary = en_name or fr_name
    if re.fullmatch(r"[A-Za-zÀ-ÿ'-]{2,25},\s+[A-Za-zÀ-ÿ'-]{2,25}", primary):
        return True
    return False


def strip_canada_beneficiary_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """Sanitize a ``Registration_BeneficiariesExport.csv`` row.

    Enforces manifest.json PII rule: strips ``STREET_RUE_1``, ``STREET_RUE_2``, and
    ``POST_CODE_POSTAL`` whenever ``is_non_corporate_beneficiary(row)`` is True.
    """
    non_corp = is_non_corporate_beneficiary(row)
    out: dict[str, Any] = {}
    for k, v in row.items():
        key = clean_text(k).upper()
        if not key:
            continue
        if non_corp and key in BENEFICIARY_NON_CORPORATE_STRIPPED_COLUMNS:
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


def _iter_zip_csv_indexed(
    zf: zipfile.ZipFile, target_basename: str
) -> Iterator[tuple[dict[str, int], list[str]]]:
    """Stream ``(header_idx_map, row)`` from a ZIP CSV member without allocating per-row dicts."""
    target_lower = target_basename.lower()
    member_name: str | None = None
    for info in zf.infolist():
        mp = Path(info.filename)
        if mp.is_absolute() or ".." in mp.parts:
            raise ValueError(f"Refusing unsafe ZIP member path: {info.filename!r}")
        if not info.is_dir() and mp.name.lower() == target_lower:
            member_name = info.filename
            break
    if member_name is None:
        return
    with zf.open(member_name, "r") as raw_bin:
        with io.TextIOWrapper(
            raw_bin, encoding="utf-8-sig", errors="replace", newline=""
        ) as txt:
            reader = csv.reader(txt)
            header = next(reader, None)
            if not header:
                return
            idx_map = {clean_text(col).upper(): i for i, col in enumerate(header) if col}
            for row in reader:
                if row:
                    yield idx_map, row


def _iter_zip_csv_member(zf: zipfile.ZipFile, target_basename: str) -> Iterator[dict[str, str]]:
    for idx_map, row in _iter_zip_csv_indexed(zf, target_basename):
        yield {k: (row[i] if i < len(row) else "") for k, i in idx_map.items()}


def _is_clean_org_name(name: str) -> bool:
    if not name:
        return False
    norm = normalize_name(name)
    if not norm or norm in _NO_VALUE_SET:
        return False
    return True


def _is_clean_person_name(first: str, last: str) -> str:
    f = clean_ocl_text(first)
    l_name = clean_ocl_text(last)
    if not f or not l_name:
        return ""
    if f.lower() in _NO_VALUE_SET or l_name.lower() in _NO_VALUE_SET:
        return ""
    full = clean_text(f"{f} {l_name}")
    if _CORP_INSTITUTIONAL_RE.search(full):
        return ""
    return full


@dataclass(frozen=True, slots=True)
class CanadaLobbyingConnector:
    """Declarative Wave 3B connector for Canada OCL/CAL lobbying registrations & communications."""

    name: str = "canada_lobbying"
    version: str = "73.1.0"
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
                "street-address columns plus STREET_RUE_1, STREET_RUE_2, and POST_CODE_POSTAL on "
                "non-corporate rows in Registration_BeneficiariesExport.csv."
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
                "confirmed real individual residential addresses under BNF_TYPE=4, literal 'null' sentinels, "
                "and cp1252 0x92 smart quotes."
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
        "state_lobbies_for",
        "state_lobbyist_at",
        "state_lobbied_bill",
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
            _validate_local_path(reg_pin.path, label="canada_ocl_registrations")
            verify_input_pin(reg_pin)
            used_pins.append(reg_pin)
        if comm_pin is not None:
            _validate_local_path(comm_pin.path, label="canada_ocl_communications")
            verify_input_pin(comm_pin)
            used_pins.append(comm_pin)

        entity_obs_by_key: dict[str, dict[str, Any]] = {}
        label_by_key: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        rel_agg: dict[tuple[str, str, str, str, str, date], dict[str, Any]] = {}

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
            entity_obs_by_key[obs_key] = {
                "obs_key": obs_key,
                "entity_kind": entity_kind,
                "anchor_system": anchor_system,
                "anchor_identifier": anchor_identifier,
                "canonical_name": canonical_name,
                "normalized_name": norm,
                "role_or_kind": role_or_kind,
                "parent_anchor_system": None,
                "parent_anchor_identifier": None,
                "state": state,
                "country": country,
                "birth_year": None,
                "status": "active",
                "audience": "publishable",
                "mint_tier": "tier2_ref",
                "source_sha256": pin_sha,
                "evidence_locator": ev_locator,
            }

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
                label_by_key[lkey] = {
                    "entity_kind": entity_kind,
                    "anchor_system": anchor_system,
                    "anchor_identifier": anchor_identifier,
                    "label_kind": "alias",
                    "label": alias_label,
                    "tenure": 0,
                    "valid_from": None,
                    "valid_through": None,
                    "source_sha256": pin_sha,
                }

        def _add_rel(row: dict[str, Any]) -> None:
            rkey = (
                row["relationship_type"],
                row["subject_system"],
                row["subject_identifier"],
                row["object_system"],
                row["object_identifier"],
                row["valid_from"],
            )
            existing = rel_agg.get(rkey)
            if existing is None:
                rel_agg[rkey] = row
            else:
                existing["observation_count"] += 1
                if row["last_observed_on"] and (
                    existing["last_observed_on"] is None
                    or row["last_observed_on"] > existing["last_observed_on"]
                ):
                    existing["last_observed_on"] = row["last_observed_on"]

        # Track client/firm/date metadata across OCL relational tables inside registrations ZIP.
        reg_meta: dict[str, dict[str, Any]] = {}
        profile_to_client: dict[str, tuple[str, date, date | None]] = {}
        rgstrnt_to_firm: dict[str, tuple[str, date, date | None]] = {}
        poh_by_lobbyist: dict[str, str] = {}

        if reg_pin is not None:
            if not zipfile.is_zipfile(reg_pin.path):
                raise ValueError(
                    f"canada_ocl_registrations must be a ZIP archive: {reg_pin.path.name}"
                )
            pin_sha = reg_pin.sha256
            with zipfile.ZipFile(reg_pin.path, "r") as zf:
                # 1. Public Office Holder history (for revolving-door role_detail on lobbyists)
                for raw_row in _iter_zip_csv_member(zf, "Registration_PublicOfficeExport.csv"):
                    lid = clean_ocl_text(raw_row.get("LOBBYIST_ID_LOBBYISTE"))
                    if not lid or lid in poh_by_lobbyist:
                        continue
                    title = clean_ocl_text(raw_row.get("TITLE_TITRE"))
                    inst = clean_ocl_text(raw_row.get("INSTITUTION"))
                    dpoh = clean_ocl_text(raw_row.get("DPOH_IND_TCPD"))
                    summary = " / ".join(p for p in (title, inst) if p)
                    if summary:
                        tag = "former_dpoh" if dpoh.upper() == "Y" else "former_poh"
                        poh_by_lobbyist[lid] = f"{tag}:{summary}"[:160]

                # 2. Primary registrations (strictly stripping all 7 contact/address PII columns!)
                for raw_row in _iter_zip_csv_member(zf, "Registration_PrimaryExport.csv"):
                    rec = strip_canada_primary_row(raw_row)
                    reg_id = rec.get("REG_ID_ENR", "")
                    reg_type = rec.get("REG_TYPE_ENR", "")
                    reg_num = rec.get("REG_NUM_ENR", "")
                    client_num = rec.get("CLIENT_ORG_CORP_NUM", "")
                    profile_id = rec.get("CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP", "")
                    rgstrnt_num = rec.get("RGSTRNT_NUM_DECLARANT", "")

                    en_client = rec.get("EN_CLIENT_ORG_CORP_NM_AN", "")
                    fr_client = rec.get("FR_CLIENT_ORG_CORP_NM", "")
                    client_name = en_client or fr_client
                    en_firm = rec.get("EN_FIRM_NM_FIRME_AN", "")
                    fr_firm = rec.get("FR_FIRM_NM_FIRME", "")
                    firm_name = en_firm or fr_firm

                    eff_dt = (
                        _parse_ocl_date(rec.get("EFFECTIVE_DATE_VIGUEUR"))
                        or _parse_ocl_date(rec.get("POSTED_DATE_PUBLICATION"))
                        or ctx.as_of
                    )
                    end_dt = _parse_ocl_date(rec.get("END_DATE_FIN"))
                    if end_dt is not None and end_dt < eff_dt:
                        end_dt = None
                    last_obs = max(eff_dt, end_dt) if end_dt is not None else eff_dt

                    loc_meta = {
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
                        _add_rel(
                            {
                                "relationship_type": "state_lobbies_for",
                                "subject_kind": "organization",
                                "subject_system": "state_lobbying_firm",
                                "subject_identifier": firm_anchor_id,
                                "subject_mention_text": None,
                                "object_kind": "organization",
                                "object_system": "state_lobbying_client",
                                "object_identifier": client_anchor_id,
                                "object_mention_text": None,
                                "valid_from": eff_dt,
                                "valid_through": end_dt,
                                "validity_basis": "stated",
                                "first_observed_on": eff_dt,
                                "last_observed_on": last_obs,
                                "observation_count": 1,
                                "role_detail": f"jurisdiction=CA-FED;reg_num={reg_num}" if reg_num else "jurisdiction=CA-FED",
                                "asserted_by": CANADA_OCL_ASSERTER,
                                "method_version": CANADA_OCL_METHOD_VERSION,
                                "evidence_locator": ev_locator,
                                "assertion_basis": "publisher_stated",
                                "audience": "publishable",
                                "source_sha256": pin_sha,
                            }
                        )

                    # Consultant registrant person -> firm or client
                    reg_person = _is_clean_person_name(
                        rec.get("RGSTRNT_1ST_NM_PRENOM_DCLRNT", ""),
                        rec.get("RGSTRNT_LAST_NM_DCLRNT", ""),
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
                            else (("state_lobbying_client", client_anchor_id) if client_anchor_id else ("", ""))
                        )
                        if target_sys and target_id:
                            _add_rel(
                                {
                                    "relationship_type": "state_lobbyist_at",
                                    "subject_kind": "person",
                                    "subject_system": "state_lobbyist",
                                    "subject_identifier": lob_id,
                                    "subject_mention_text": None,
                                    "object_kind": "organization",
                                    "object_system": target_sys,
                                    "object_identifier": target_id,
                                    "object_mention_text": None,
                                    "valid_from": eff_dt,
                                    "valid_through": end_dt,
                                    "validity_basis": "stated",
                                    "first_observed_on": eff_dt,
                                    "last_observed_on": last_obs,
                                    "observation_count": 1,
                                    "role_detail": "jurisdiction=CA-FED;role=consultant_registrant",
                                    "asserted_by": CANADA_OCL_ASSERTER,
                                    "method_version": CANADA_OCL_METHOD_VERSION,
                                    "evidence_locator": ev_locator,
                                    "assertion_basis": "publisher_stated",
                                    "audience": "publishable",
                                    "source_sha256": pin_sha,
                                }
                            )

                    if reg_id:
                        reg_meta[reg_id] = {
                            "client_anchor_id": client_anchor_id,
                            "firm_anchor_id": firm_anchor_id,
                            "eff_dt": eff_dt,
                            "end_dt": end_dt,
                        }

                # 3. Consultant & In-House Lobbyists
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
                    for raw_row in _iter_zip_csv_member(zf, member_csv):
                        person_name = _is_clean_person_name(
                            raw_row.get(first_col, ""),
                            raw_row.get(last_col, ""),
                        )
                        if not person_name:
                            continue
                        raw_lid = clean_ocl_text(raw_row.get("LBBYST_ID_LBBYST"))
                        lob_id = _ocl_lobbyist_id(raw_lid, normalize_name(person_name))
                        prof_id = clean_ocl_text(
                            raw_row.get("CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP")
                        )
                        rg_num = clean_ocl_text(raw_row.get("RGSTRNT_NUM_DECLARANT"))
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
                            pos_title = clean_ocl_text(
                                raw_row.get("LBBYST_POSITION_POSTE_LBBYST")
                            )
                            poh_note = poh_by_lobbyist.get(raw_lid, "")
                            detail_parts = [
                                f"jurisdiction=CA-FED;role={role_label}",
                                f"position={pos_title}" if pos_title else "",
                                poh_note,
                            ]
                            _add_rel(
                                {
                                    "relationship_type": "state_lobbyist_at",
                                    "subject_kind": "person",
                                    "subject_system": "state_lobbyist",
                                    "subject_identifier": lob_id,
                                    "subject_mention_text": None,
                                    "object_kind": "organization",
                                    "object_system": target_sys,
                                    "object_identifier": target_id,
                                    "object_mention_text": None,
                                    "valid_from": t_from,
                                    "valid_through": t_to,
                                    "validity_basis": "stated",
                                    "first_observed_on": t_from,
                                    "last_observed_on": max(t_from, t_to) if t_to else t_from,
                                    "observation_count": 1,
                                    "role_detail": ";".join(p for p in detail_parts if p)[:500],
                                    "asserted_by": CANADA_OCL_ASSERTER,
                                    "method_version": CANADA_OCL_METHOD_VERSION,
                                    "evidence_locator": ev_locator,
                                    "assertion_basis": "publisher_stated",
                                    "audience": "publishable",
                                    "source_sha256": pin_sha,
                                }
                            )

                # 4. Beneficiaries (mandatory non-corporate STREET_RUE_1/2 & POST_CODE_POSTAL strip!)
                for raw_row in _iter_zip_csv_member(zf, "Registration_BeneficiariesExport.csv"):
                    ben = strip_canada_beneficiary_row(raw_row)
                    if ben["_is_non_corporate"]:
                        # Non-corporate beneficiary: STREET_RUE_1, STREET_RUE_2, POST_CODE_POSTAL stripped;
                        # never minted as a public corporate organization!
                        continue
                    en_bnf = ben.get("EN_BNF_NM_AN", "")
                    fr_bnf = ben.get("FR_BNF_NM", "")
                    bnf_name = en_bnf or fr_bnf
                    if not _is_clean_org_name(bnf_name):
                        continue
                    bnf_id = _ocl_beneficiary_id(normalize_name(bnf_name))
                    prov = ben.get("PROV_STATE_PROV_ETAT", "").upper()
                    state_val = prov if _PROV_STATE_2_RE.fullmatch(prov) else None
                    country_val = _normalize_country_iso2(ben.get("COUNTRY_PAYS", ""))
                    reg_id = ben.get("REG_ID_ENR", "")
                    bnf_type = ben.get("BNF_TYPE", "")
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
                    if rmeta and rmeta.get("firm_anchor_id"):
                        eff_dt = rmeta["eff_dt"]
                        end_dt = rmeta["end_dt"]
                        _add_rel(
                            {
                                "relationship_type": "state_lobbies_for",
                                "subject_kind": "organization",
                                "subject_system": "state_lobbying_firm",
                                "subject_identifier": rmeta["firm_anchor_id"],
                                "subject_mention_text": None,
                                "object_kind": "organization",
                                "object_system": "state_lobbying_client",
                                "object_identifier": bnf_id,
                                "object_mention_text": None,
                                "valid_from": eff_dt,
                                "valid_through": end_dt,
                                "validity_basis": "stated",
                                "first_observed_on": eff_dt,
                                "last_observed_on": max(eff_dt, end_dt) if end_dt else eff_dt,
                                "observation_count": 1,
                                "role_detail": f"jurisdiction=CA-FED;beneficiary_type={bnf_type}",
                                "asserted_by": CANADA_OCL_ASSERTER,
                                "method_version": CANADA_OCL_METHOD_VERSION,
                                "evidence_locator": ev_locator,
                                "assertion_basis": "publisher_stated",
                                "audience": "publishable",
                                "source_sha256": pin_sha,
                            }
                        )

                # 5. Targeted Government Institutions (indexed reader + memoized institution handles for 1.9M+ rows)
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

                for idx_map, row in _iter_zip_csv_indexed(zf, "Registration_GovernmentInstExport.csv"):
                    reg_i = idx_map.get("REG_ID_ENR")
                    inst_i = idx_map.get("INSTITUTION")
                    if reg_i is None or inst_i is None or reg_i >= len(row) or inst_i >= len(row):
                        continue
                    reg_id = row[reg_i].strip()
                    if not reg_id or reg_id not in reg_meta:
                        continue
                    rmeta = reg_meta[reg_id]
                    subj_sys, subj_id = (
                        ("state_lobbying_client", rmeta["client_anchor_id"])
                        if rmeta.get("client_anchor_id")
                        else (
                            ("state_lobbying_firm", rmeta["firm_anchor_id"])
                            if rmeta.get("firm_anchor_id")
                            else ("", "")
                        )
                    )
                    if not subj_sys or not subj_id:
                        continue
                    cached_inst = _cached_inst_mention(row[inst_i])
                    if cached_inst is None:
                        continue
                    inst_mention, inst = cached_inst
                    eff_dt = rmeta["eff_dt"]
                    end_dt = rmeta["end_dt"]
                    rkey = (
                        "state_lobbied_bill",
                        subj_sys,
                        subj_id,
                        "org_mention",
                        inst_mention,
                        eff_dt,
                    )
                    existing = rel_agg.get(rkey)
                    if existing is not None:
                        existing["observation_count"] += 1
                        last_obs_cand = max(eff_dt, end_dt) if end_dt else eff_dt
                        if existing["last_observed_on"] is None or last_obs_cand > existing["last_observed_on"]:
                            existing["last_observed_on"] = last_obs_cand
                        continue
                    loc_meta = {
                        "jurisdiction": "CA-FED",
                        "source": "Registration_GovernmentInstExport.csv",
                        "reg_id": reg_id,
                    }
                    ev_locator = (
                        f"spicy-regs:state_lobbying@sha256:{pin_sha}#{compact_json(loc_meta)}"
                    )
                    rel_agg[rkey] = {
                        "relationship_type": "state_lobbied_bill",
                        "subject_kind": "organization",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": "org_mention",
                        "object_identifier": inst_mention,
                        "object_mention_text": inst,
                        "valid_from": eff_dt,
                        "valid_through": end_dt,
                        "validity_basis": "stated",
                        "first_observed_on": eff_dt,
                        "last_observed_on": max(eff_dt, end_dt) if end_dt else eff_dt,
                        "observation_count": 1,
                        "role_detail": "jurisdiction=CA-FED;channel=registration_target_institution",
                        "asserted_by": CANADA_OCL_ASSERTER,
                        "method_version": CANADA_OCL_METHOD_VERSION,
                        "evidence_locator": ev_locator,
                        "assertion_basis": "publisher_stated_name_endpoint",
                        "audience": "publishable",
                        "source_sha256": pin_sha,
                    }

        # 6. Monthly DPOH Communication Logs (communications_ocl_cal.zip)
        if comm_pin is not None:
            if not zipfile.is_zipfile(comm_pin.path):
                raise ValueError(
                    f"canada_ocl_communications must be a ZIP archive: {comm_pin.path.name}"
                )
            c_sha = comm_pin.sha256
            comm_inst_cache: dict[str, tuple[str, str] | None] = {}
            with zipfile.ZipFile(comm_pin.path, "r") as zf:
                dpoh_by_comlog: dict[str, list[tuple[str, str, str]]] = {}
                for idx_map, row in _iter_zip_csv_indexed(zf, "Communication_DpohExport.csv"):
                    cid_i = idx_map.get("COMLOG_ID")
                    inst_i = idx_map.get("INSTITUTION")
                    if cid_i is None or inst_i is None or cid_i >= len(row) or inst_i >= len(row):
                        continue
                    comlog_id = row[cid_i].strip()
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
                    title = clean_ocl_text(row[title_i]) if (title_i is not None and title_i < len(row)) else ""
                    dpoh_name = _is_clean_person_name(
                        row[fn_i] if (fn_i is not None and fn_i < len(row)) else "",
                        row[ln_i] if (ln_i is not None and ln_i < len(row)) else "",
                    )
                    dpoh_desc = " - ".join(p for p in (dpoh_name, title) if p)
                    dpoh_by_comlog.setdefault(comlog_id, []).append(
                        (inst_mention, inst_clean, dpoh_desc)
                    )

                for idx_map, row in _iter_zip_csv_indexed(zf, "Communication_PrimaryExport.csv"):
                    cid_i = idx_map.get("COMLOG_ID")
                    if cid_i is None or cid_i >= len(row):
                        continue
                    comlog_id = row[cid_i].strip()
                    if not comlog_id or comlog_id not in dpoh_by_comlog:
                        continue

                    def _cell(col: str) -> str:
                        pos = idx_map.get(col)
                        return clean_ocl_text(row[pos]) if (pos is not None and pos < len(row)) else ""

                    client_num = _cell("CLIENT_ORG_CORP_NUM")
                    en_client = _cell("EN_CLIENT_ORG_CORP_NM_AN")
                    fr_client = _cell("FR_CLIENT_ORG_CORP_NM")
                    client_name = en_client or fr_client
                    if not _is_clean_org_name(client_name):
                        continue
                    comm_dt = (
                        _parse_ocl_date(_cell("COMM_DATE"))
                        or _parse_ocl_date(_cell("POSTED_DATE_PUBLICATION"))
                        or ctx.as_of
                    )
                    client_anchor_id = _ocl_client_id(
                        client_num, normalize_name(client_name)
                    )
                    obs_key = f"ca-ocl-client:{client_anchor_id}"
                    ev_locator: str | None = None
                    if obs_key not in entity_obs_by_key:
                        ev_locator = (
                            f"spicy-regs:state_lobbying@sha256:{c_sha}"
                            f"#{compact_json({'jurisdiction': 'CA-FED', 'source': 'canada_ocl_communications', 'comlog_id': comlog_id})}"
                        )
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
                    for inst_mention, inst_clean, dpoh_desc in dpoh_by_comlog[comlog_id]:
                        rkey = (
                            "state_lobbied_bill",
                            "state_lobbying_client",
                            client_anchor_id,
                            "org_mention",
                            inst_mention,
                            comm_dt,
                        )
                        existing = rel_agg.get(rkey)
                        if existing is not None:
                            existing["observation_count"] += 1
                            continue
                        if ev_locator is None:
                            ev_locator = (
                                f"spicy-regs:state_lobbying@sha256:{c_sha}"
                                f"#{compact_json({'jurisdiction': 'CA-FED', 'source': 'canada_ocl_communications', 'comlog_id': comlog_id})}"
                            )
                        role_detail = (
                            f"jurisdiction=CA-FED;channel=dpoh_communication;dpoh={dpoh_desc}"
                            if dpoh_desc
                            else "jurisdiction=CA-FED;channel=dpoh_communication"
                        )[:500]
                        rel_agg[rkey] = {
                            "relationship_type": "state_lobbied_bill",
                            "subject_kind": "organization",
                            "subject_system": "state_lobbying_client",
                            "subject_identifier": client_anchor_id,
                            "subject_mention_text": None,
                            "object_kind": "organization",
                            "object_system": "org_mention",
                            "object_identifier": inst_mention,
                            "object_mention_text": inst_clean,
                            "valid_from": comm_dt,
                            "valid_through": comm_dt,
                            "validity_basis": "stated",
                            "first_observed_on": comm_dt,
                            "last_observed_on": comm_dt,
                            "observation_count": 1,
                            "role_detail": role_detail,
                            "asserted_by": CANADA_OCL_ASSERTER,
                            "method_version": CANADA_OCL_METHOD_VERSION,
                            "evidence_locator": ev_locator,
                            "assertion_basis": "publisher_stated_name_endpoint",
                            "audience": "publishable",
                            "source_sha256": c_sha,
                        }

        entity_obs_rows = [entity_obs_by_key[k] for k in sorted(entity_obs_by_key)]
        label_rows = [label_by_key[k] for k in sorted(label_by_key)]
        rel_rows = sorted(
            rel_agg.values(),
            key=lambda r: (
                r["relationship_type"],
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["valid_from"],
            ),
        )

        out = ConnectorOutput(
            entity_obs=table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=table_from_rows(label_rows, LABEL_CLAIM_SCHEMA),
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
    "strip_canada_beneficiary_row",
    "strip_canada_primary_row",
]
