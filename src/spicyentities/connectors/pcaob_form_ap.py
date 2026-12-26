"""Declarative Wave 3A connector for PCAOB Form AP AuditorSearch Filings.

Ingests official PCAOB ``FirmFilings.zip`` / ``FirmFilings.csv`` (158K+ public-company
audit engagements across 749+ PCAOB-registered audit firms and 34K+ SEC issuer CIKs).

Hard invariants enforced fail-closed:
1. **Multi-line quoted CSV handling**: handles embedded newlines inside headers
   (e.g. ``Issuer Ticker \\n(Not Available)``) and quoted fields via ``csv.reader``
   with ``newline=""``.
2. **Clean public-filing-only person wall**:
   - Explicitly strips ALL Form AP signer contact PII columns
     (``Signed Last Name``, ``Signed First Name``, ``Signed Phone Number``,
     ``Signed Email Address``).
   - NEVER mints engagement partners as ``people`` entities and NEVER leaks
     personal partner names into public outputs; emits strictly institutional
     ``sec -> pcaob_firm_id`` ``audited_by`` edges per ``guards.RELATIONSHIP_TYPES``.
3. **Latest-filing deduplication**: filters to ``Latest Form AP Filing == '1'``
   (when present) and collapses multi-year engagements per ``(issuer_cik, firm_id)``
   into clean dated ``filing_period`` episodes.
4. **Audience discipline**: marks ``audited_by`` ``publishable`` iff the SEC issuer
   CIK resolves to an active publishable base ``sec`` entity (keeping unindexed
   historical CIKs ``internal_evidence_only`` so ``guard:relationship-audience``
   always holds).
"""

from __future__ import annotations

import csv
import io
import re
import sys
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
    open_bounded_duckdb,
    parse_date,
    parse_iso_date,
    register_parquet_view,
    table_from_rows,
)
from spicyentities.connectors._wave3a_zip import (
    DEFAULT_MAX_STREAM_MEMBER_BYTES,
    DEFAULT_MAX_TOTAL_BYTES,
    open_bounded_zip_member,
    open_safe_zip,
)
from spicyentities.names import normalize_name

PCAOB_FORM_AP_METHOD_VERSION = "pcaob-form-ap-connector@1.0"
PCAOB_FORM_AP_ACTOR = "connector:pcaob-form-ap"
PCAOB_FORM_AP_ASSERTER = "pcaob:form-ap"

PCAOB_STRIPPED_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "Engagement Partner Last Name",
        "Engagement Partner First Name",
        "Engagement Partner Middle Name",
        "Engagement Partner Suffix",
        "Secondary Engagement Partner Last Name",
        "Secondary Engagement Partner First Name",
        "Secondary Engagement Partner Middle Name",
        "Secondary Engagement Partner Suffix",
        "Signed Last Name",
        "Signed First Name",
        "Signed Phone Number",
        "Signed Email Address",
    }
)

_PCAOB_FIRM_RE = re.compile(r"^[1-9][0-9]{0,6}$")
_SEC_CIK_RE = re.compile(r"^[0-9]{10}$")
_REMOTE_SCHEME_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+:/{1,2}|(?:md|motherduck):)")
_MIN_VALID_DATE = date(1900, 1, 1)
_MAX_VALID_DATE = date(2100, 12, 31)
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)


def _ensure_csv_field_size_limit() -> None:
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)


_ensure_csv_field_size_limit()

_US_STATE_NAME_TO_ABBR: Mapping[str, str] = {
    "ALABAMA": "AL", "ALASKA": "AK", "ARIZONA": "AZ", "ARKANSAS": "AR",
    "CALIFORNIA": "CA", "COLORADO": "CO", "CONNECTICUT": "CT", "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC", "FLORIDA": "FL", "GEORGIA": "GA", "HAWAII": "HI",
    "IDAHO": "ID", "ILLINOIS": "IL", "INDIANA": "IN", "IOWA": "IA",
    "KANSAS": "KS", "KENTUCKY": "KY", "LOUISIANA": "LA", "MAINE": "ME",
    "MARYLAND": "MD", "MASSACHUSETTS": "MA", "MICHIGAN": "MI", "MINNESOTA": "MN",
    "MISSISSIPPI": "MS", "MISSOURI": "MO", "MONTANA": "MT", "NEBRASKA": "NE",
    "NEVADA": "NV", "NEW HAMPSHIRE": "NH", "NEW JERSEY": "NJ", "NEW MEXICO": "NM",
    "NEW YORK": "NY", "NORTH CAROLINA": "NC", "NORTH DAKOTA": "ND", "OHIO": "OH",
    "OKLAHOMA": "OK", "OREGON": "OR", "PENNSYLVANIA": "PA", "PUERTO RICO": "PR",
    "RHODE ISLAND": "RI", "SOUTH CAROLINA": "SC", "SOUTH DAKOTA": "SD", "TENNESSEE": "TN",
    "TEXAS": "TX", "UTAH": "UT", "VERMONT": "VT", "VIRGINIA": "VA",
    "WASHINGTON": "WA", "WEST VIRGINIA": "WV", "WISCONSIN": "WI", "WYOMING": "WY",
}

_COUNTRY_TO_ISO2: Mapping[str, str] = {
    "UNITED STATES": "US", "UNITED STATES OF AMERICA": "US", "USA": "US",
    "UNITED KINGDOM": "GB", "GREAT BRITAIN": "GB", "UK": "GB", "GBR": "GB",
    "CANADA": "CA", "CAN": "CA",
    "AUSTRALIA": "AU", "AUS": "AU",
    "AUSTRIA": "AT", "AUT": "AT",
    "BELGIUM": "BE", "BEL": "BE",
    "BERMUDA": "BM", "BMU": "BM",
    "BRAZIL": "BR", "BRA": "BR",
    "BRITISH VIRGIN ISLANDS": "VG", "VGB": "VG",
    "CAYMAN ISLANDS": "KY", "CYM": "KY",
    "CHILE": "CL", "CHL": "CL",
    "CHINA": "CN", "PEOPLES REPUBLIC OF CHINA": "CN", "CHN": "CN",
    "COLOMBIA": "CO", "COL": "CO",
    "CYPRUS": "CY", "CYP": "CY",
    "CZECH REPUBLIC": "CZ", "CZECHIA": "CZ", "CZE": "CZ",
    "DENMARK": "DK", "DNK": "DK",
    "FINLAND": "FI", "FIN": "FI",
    "FRANCE": "FR", "FRA": "FR",
    "GERMANY": "DE", "DEU": "DE",
    "GIBRALTAR": "GI", "GIB": "GI",
    "GREECE": "GR", "GRC": "GR",
    "GUERNSEY": "GG", "GGY": "GG",
    "HONG KONG": "HK", "HKG": "HK",
    "HUNGARY": "HU", "HUN": "HU",
    "ICELAND": "IS", "ISL": "IS",
    "INDIA": "IN", "IND": "IN",
    "INDONESIA": "ID", "IDN": "ID",
    "IRELAND": "IE", "IRL": "IE",
    "ISLE OF MAN": "IM", "IMN": "IM",
    "ISRAEL": "IL", "ISR": "IL",
    "ITALY": "IT", "ITA": "IT",
    "JAPAN": "JP", "JPN": "JP",
    "JERSEY": "JE", "JEY": "JE",
    "SOUTH KOREA": "KR", "REPUBLIC OF KOREA": "KR", "KOREA, SOUTH": "KR", "KOR": "KR",
    "LUXEMBOURG": "LU", "LUX": "LU",
    "MALAYSIA": "MY", "MYS": "MY",
    "MALTA": "MT", "MLT": "MT",
    "MEXICO": "MX", "MEX": "MX",
    "NETHERLANDS": "NL", "THE NETHERLANDS": "NL", "NLD": "NL",
    "NEW ZEALAND": "NZ", "NZL": "NZ",
    "NORWAY": "NO", "NOR": "NO",
    "PANAMA": "PA", "PAN": "PA",
    "PERU": "PE", "PER": "PE",
    "PHILIPPINES": "PH", "PHL": "PH",
    "POLAND": "PL", "POL": "PL",
    "PORTUGAL": "PT", "PRT": "PT",
    "PUERTO RICO": "PR", "PRI": "PR",
    "ROMANIA": "RO", "ROU": "RO",
    "SAUDI ARABIA": "SA", "SAU": "SA",
    "SINGAPORE": "SG", "SGP": "SG",
    "SOUTH AFRICA": "ZA", "ZAF": "ZA",
    "SPAIN": "ES", "ESP": "ES",
    "SWEDEN": "SE", "SWE": "SE",
    "SWITZERLAND": "CH", "CHE": "CH",
    "TAIWAN": "TW", "TWN": "TW",
    "THAILAND": "TH", "THA": "TH",
    "TURKEY": "TR", "TURKIYE": "TR", "TUR": "TR",
    "UNITED ARAB EMIRATES": "AE", "ARE": "AE",
    "VIETNAM": "VN", "VNM": "VN",
    "ARGENTINA": "AR", "ARG": "AR",
    "BAHAMAS": "BS", "BHS": "BS",
}

_ALLOWED_PIN_KEYS: frozenset[str] = frozenset({"pcaob_form_ap"})


def _assert_safe_local_pin(pin_key: str, pin: ConnectorInputPin) -> Path:
    raw = str(pin.path)
    if _REMOTE_SCHEME_RE.match(raw):
        raise ValueError(f"PcaobFormApConnector refuses remote URI path on {pin_key!r}: {raw!r}")
    if pin_key not in _ALLOWED_PIN_KEYS:
        raise ValueError(
            f"PcaobFormApConnector received unexpected pin key {pin_key!r}; allowed={sorted(_ALLOWED_PIN_KEYS)}"
        )
    path = Path(raw)
    if path.is_symlink():
        raise ValueError(f"PcaobFormApConnector refuses symlink input on {pin_key!r}: {path}")
    if not path.is_file():
        raise FileNotFoundError(f"PcaobFormApConnector missing pinned input file {pin_key!r}: {path}")
    return path


def _iter_pcaob_rows(path: Path) -> Iterator[tuple[int, dict[str, str]]]:
    if path.suffix.lower() == ".zip":
        with open_safe_zip(
            path,
            max_member_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES,
            max_total_bytes=DEFAULT_MAX_TOTAL_BYTES,
        ) as zf:
            members = sorted(
                m for m in zf.namelist() if m.lower().endswith(".csv") and not m.startswith("__MACOSX/")
            )
            if not members:
                raise ValueError(f"PCAOB Form AP ZIP contains no CSV member: {path.name}")
            with open_bounded_zip_member(
                zf, members[0], max_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES
            ) as fh:
                yield from _yield_pcaob_reader(
                    io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace", newline="")
                )
    else:
        with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
            yield from _yield_pcaob_reader(fh)


def _yield_pcaob_reader(fh: io.TextIOBase) -> Iterator[tuple[int, dict[str, str]]]:
    _ensure_csv_field_size_limit()
    reader = csv.reader(fh)
    try:
        raw_header = next(reader)
    except StopIteration:
        return
    # Collapse embedded newlines inside PCAOB column headers (e.g. "Issuer Ticker \n(Not Available)").
    headers = [clean_text(h).upper() for h in raw_header]
    for row_num, raw_row in enumerate(reader, start=2):
        if not raw_row or not any(c.strip() for c in raw_row):
            continue
        yield row_num, {
            headers[i]: (raw_row[i].strip() if i < len(raw_row) else "")
            for i in range(len(headers))
        }


def _normalize_pcaob_firm_id(raw: str | None) -> str | None:
    s = re.sub(r"[^0-9]", "", (raw or "").strip()).lstrip("0")
    return s if s and _PCAOB_FIRM_RE.fullmatch(s) else None


def _normalize_cik(raw: str | None) -> str | None:
    digits = re.sub(r"[^0-9]", "", (raw or "").strip())
    if not digits or len(digits) > 10 or int(digits) == 0:
        return None
    padded = digits.zfill(10)
    return padded if _SEC_CIK_RE.fullmatch(padded) else None


def _normalize_country_state(country_raw: str | None, state_raw: str | None) -> tuple[str | None, str | None]:
    ctry = clean_text(country_raw).upper()
    st = clean_text(state_raw).upper()
    country: str | None = None
    if ctry in _COUNTRY_TO_ISO2:
        country = _COUNTRY_TO_ISO2[ctry]
    elif len(ctry) == 2 and ctry.isalpha():
        country = ctry

    state: str | None = None
    if st in _US_STATE_NAME_TO_ABBR:
        state = _US_STATE_NAME_TO_ABBR[st]
    elif len(st) == 2 and st.isalpha() and country == "US":
        state = st
    return country, state


def _probe_base_sec_and_pcaob(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
) -> tuple[set[str], set[str], bool]:
    """Return ``(publishable_sec_ciks, existing_pcaob_firm_ids, has_base_tables)``."""
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not orgs_path
        or not ids_path
        or not Path(orgs_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return set(), set(), False

    con = open_bounded_duckdb()
    try:
        register_parquet_view(con, "b_orgs", Path(orgs_path), reject_symlinks=True)
        register_parquet_view(con, "b_ids", Path(ids_path), reject_symlinks=True)
        if redir_path and Path(redir_path).is_file():
            register_parquet_view(con, "b_redir", Path(redir_path), reject_symlinks=True)
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            resolved_org = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            resolved_org = "i.org_id"

        cols = {str(r[0]).lower() for r in con.execute("DESCRIBE b_ids").fetchall()}
        as_of_iso = as_of.isoformat()
        aud_sql = "AND i.audience = 'publishable'" if "audience" in cols else ""
        vf_sql = (
            f"AND (i.valid_from IS NULL OR i.valid_from <= CAST('{as_of_iso}' AS DATE))"
            if "valid_from" in cols
            else ""
        )
        vt_sql = (
            f"AND (i.valid_through IS NULL OR i.valid_through >= CAST('{as_of_iso}' AS DATE))"
            if "valid_through" in cols
            else ""
        )

        pub_secs: set[str] = set()
        existing_pcaobs: set[str] = set()
        for ssys, sid in con.execute(
            f"""
            SELECT DISTINCT i.source_system, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.entity_kind = 'organization'
              AND o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
              AND i.source_system IN ('sec', 'pcaob_firm_id')
              {aud_sql}
              {vf_sql}
              {vt_sql}
            """
        ).fetchall():
            if str(ssys) == "sec":
                pub_secs.add(str(sid))
            elif str(ssys) == "pcaob_firm_id":
                existing_pcaobs.add(str(sid))
        return pub_secs, existing_pcaobs, True
    finally:
        con.close()


@dataclass(frozen=True, slots=True)
class PcaobFormApConnector:
    """Declarative Wave 3A connector for PCAOB Form AP audit-firm -> SEC issuer linkages."""

    name: str = "pcaob_form_ap"
    version: str = "v73.1.0"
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
                "Reads public PCAOB Form AP audit-engagement filings; handles multi-line quoted CSV fields; "
                "strips all signer contact PII and engagement partner personal names (zero natural-person minting); "
                "emits strictly institutional sec -> pcaob_firm_id audited_by edges."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-y509",
            review_doc_path="evaluation/visual-reviews/wave3a-pcaob-form-ap.md",
            original_path="raw/pcaob/FirmFilings.zip",
            original_sha256="535bd156e18627fc9acede2777c65f9282339610b725f1c81219ad0aa3048325",
            locator_or_page="FirmFilings.csv#L1-L3",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3a/pcaob_form_ap_review.md",
            sample_limits=(
                "Bounded raw visual review of PCAOB FirmFilings.zip (158,283 engagements, 62 cols, 749 audit firms, "
                "34,845 issuer CIKs); verified multi-line quoted header col 20 ('Issuer Ticker \\n(Not Available)'), "
                "10-digit zero-padded Issuer CIK, Latest Form AP Filing flag, and stripped signer phone/email/name cols."
            ),
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#pcaob-form-ap"
    identifier_systems: tuple[str, ...] = ("pcaob_firm_id", "sec")
    relationship_types: tuple[str, ...] = ("audited_by",)
    asserters: tuple[str, ...] = (PCAOB_FORM_AP_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if "pcaob_form_ap" not in ctx.input_pins:
            raise ValueError("PcaobFormApConnector requires pinned input 'pcaob_form_ap'")

        for pin_key, pin in ctx.input_pins.items():
            _assert_safe_local_pin(pin_key, pin)

        pin = ctx.input_pins["pcaob_form_ap"]
        pin_sha, _ = verify_input_pin(pin)

        pub_secs, existing_pcaobs, has_base = _probe_base_sec_and_pcaob(
            ctx.base_tables, as_of=ctx.as_of
        )

        firms: dict[str, dict[str, Any]] = {}
        other_names: dict[str, set[str]] = {}
        rel_agg: dict[tuple[str, str], dict[str, Any]] = {}

        for row_num, rec in _iter_pcaob_rows(Path(pin.path)):
            # Skip superseded amendments when Latest Form AP Filing flag is present and explicitly '0'.
            latest_flag = rec.get("LATEST FORM AP FILING", "1").strip()
            if latest_flag and latest_flag not in {"1", "true", "TRUE", "Y", "y"}:
                continue

            firm_id = _normalize_pcaob_firm_id(rec.get("FIRM ID"))
            firm_name = clean_text(rec.get("FIRM NAME"))
            if not firm_id or not firm_name:
                continue

            country, state = _normalize_country_state(
                rec.get("FIRM COUNTRY") or rec.get("FIRM ISSUING COUNTRY"),
                rec.get("FIRM ISSUING STATE"),
            )
            firm_other = clean_text(rec.get("FIRM OTHER NAME"))
            if firm_other and firm_other.upper() != firm_name.upper():
                other_names.setdefault(firm_id, set()).add(firm_other)

            if firm_id not in firms:
                firms[firm_id] = {
                    "firm_id": firm_id,
                    "firm_name": firm_name,
                    "country": country,
                    "state": state,
                    "row_num": row_num,
                }

            # Skip rows with no SEC issuer CIK.
            if rec.get("ISSUER CIK NONE", "").strip().lower() == "true":
                continue
            issuer_cik = _normalize_cik(rec.get("ISSUER CIK"))
            if not issuer_cik:
                continue

            audit_dt = (
                parse_date(
                    rec.get("AUDIT REPORT DATE"),
                    formats=("%m/%d/%Y", "%Y-%m-%d"),
                    min_date=_MIN_VALID_DATE,
                    max_date=_MAX_VALID_DATE,
                )
                or parse_iso_date(
                    rec.get("AUDIT REPORT DATE"),
                    min_date=_MIN_VALID_DATE,
                    max_date=_MAX_VALID_DATE,
                )
                or parse_date(
                    rec.get("FISCAL PERIOD END DATE"),
                    formats=("%m/%d/%Y", "%Y-%m-%d"),
                    min_date=_MIN_VALID_DATE,
                    max_date=_MAX_VALID_DATE,
                )
                or parse_iso_date(
                    rec.get("FISCAL PERIOD END DATE"),
                    min_date=_MIN_VALID_DATE,
                    max_date=_MAX_VALID_DATE,
                )
                or parse_date(
                    rec.get("FILING DATE"),
                    formats=("%m/%d/%Y", "%Y-%m-%d"),
                    min_date=_MIN_VALID_DATE,
                    max_date=_MAX_VALID_DATE,
                )
                or parse_iso_date(
                    rec.get("FILING DATE"),
                    min_date=_MIN_VALID_DATE,
                    max_date=_MAX_VALID_DATE,
                )
                or ctx.as_of
            )
            report_type = clean_text(rec.get("AUDIT REPORT TYPE"))
            filing_id = clean_text(rec.get("FORM FILING ID")) or str(row_num)
            loc = (
                f"pcaob:pcaob_form_ap@sha256:{pin_sha}"
                f"#{compact_json({'filing_id': filing_id, 'firm_id': firm_id, 'issuer_cik': issuer_cik})}"
            )
            rkey = (issuer_cik, firm_id)
            cur = rel_agg.get(rkey)
            if cur is None:
                rel_agg[rkey] = {
                    "min_date": audit_dt,
                    "max_date": audit_dt,
                    "count": 1,
                    "report_type": report_type,
                    "country": country,
                    "locator": loc,
                }
            else:
                cur["min_date"] = min(cur["min_date"], audit_dt)
                cur["max_date"] = max(cur["max_date"], audit_dt)
                cur["count"] += 1

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        label_claim_rows: list[dict[str, Any]] = []

        for firm_id in sorted(firms):
            f = firms[firm_id]
            loc = f"pcaob:pcaob_form_ap@sha256:{pin_sha}#{compact_json({'firm_id': firm_id, 'row': f['row_num']})}"
            if firm_id not in existing_pcaobs:
                entity_obs_rows.append(
                    {
                        "obs_key": f"pcaob-firm:{firm_id}",
                        "entity_kind": "organization",
                        "anchor_system": "pcaob_firm_id",
                        "anchor_identifier": firm_id,
                        "canonical_name": f["firm_name"],
                        "normalized_name": normalize_name(f["firm_name"]) or f["firm_name"].lower(),
                        "role_or_kind": "pcaob_audit_firm",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": f["state"],
                        "country": f["country"],
                        "birth_year": None,
                        "status": "active",
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": pin_sha,
                        "evidence_locator": loc,
                    }
                )
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "pcaob_firm_id",
                        "anchor_identifier": firm_id,
                        "source_system": "pcaob_firm_id",
                        "source_identifier": firm_id,
                        "is_primary": True,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E1",
                        "method_version": PCAOB_FORM_AP_METHOD_VERSION,
                        "source_sha256": pin_sha,
                        "evidence_locator": loc,
                    }
                )
            for alias in sorted(other_names.get(firm_id, ())):
                label_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "pcaob_firm_id",
                        "anchor_identifier": firm_id,
                        "label_kind": "alias",
                        "label": alias,
                        "tenure": 0,
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": pin_sha,
                    }
                )

        rel_claim_rows: list[dict[str, Any]] = []
        for (issuer_cik, firm_id), agg in sorted(rel_agg.items()):
            # Strictly institutional role_detail — NEVER includes engagement partner or signer personal names!
            detail_parts: list[str] = []
            if agg["report_type"]:
                detail_parts.append(f"report_type={agg['report_type']}")
            if agg["country"]:
                detail_parts.append(f"firm_country={agg['country']}")
            edge_aud = (
                "publishable"
                if (not has_base or issuer_cik in pub_secs)
                else "internal_evidence_only"
            )
            rel_claim_rows.append(
                {
                    "relationship_type": "audited_by",
                    "subject_kind": "organization",
                    "subject_system": "sec",
                    "subject_identifier": issuer_cik,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "pcaob_firm_id",
                    "object_identifier": firm_id,
                    "object_mention_text": None,
                    "valid_from": agg["min_date"],
                    "valid_through": agg["max_date"],
                    "validity_basis": "filing_period",
                    "first_observed_on": agg["min_date"],
                    "last_observed_on": agg["max_date"],
                    "observation_count": agg["count"],
                    "role_detail": ";".join(detail_parts) or None,
                    "asserted_by": PCAOB_FORM_AP_ASSERTER,
                    "method_version": PCAOB_FORM_AP_METHOD_VERSION,
                    "evidence_locator": agg["locator"],
                    "assertion_basis": "publisher_stated",
                    "audience": edge_aud,
                    "source_sha256": pin_sha,
                }
            )

        entity_obs = table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA)
        id_claim = table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA)
        rel_claim = table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA)
        label_claim = table_from_rows(label_claim_rows, LABEL_CLAIM_SCHEMA)
        judgement_or_queue = JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()

        for label, tbl, schema in (
            ("entity_obs", entity_obs, ENTITY_OBS_SCHEMA),
            ("id_claim", id_claim, ID_CLAIM_SCHEMA),
            ("rel_claim", rel_claim, REL_CLAIM_SCHEMA),
            ("label_claim", label_claim, LABEL_CLAIM_SCHEMA),
            ("judgement_or_queue", judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA),
        ):
            validate_arrow_table_schema(tbl, schema, label=f"{self.name}.{label}")

        return ConnectorOutput(
            entity_obs=entity_obs,
            id_claim=id_claim,
            rel_claim=rel_claim,
            label_claim=label_claim,
            judgement_or_queue=judgement_or_queue,
            source_pins=(pin,),
        )


__all__ = [
    "PCAOB_FORM_AP_ACTOR",
    "PCAOB_FORM_AP_ASSERTER",
    "PCAOB_FORM_AP_METHOD_VERSION",
    "PCAOB_STRIPPED_PII_COLUMNS",
    "PcaobFormApConnector",
]
