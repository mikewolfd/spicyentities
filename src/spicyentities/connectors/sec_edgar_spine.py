"""Declarative Tier-0 spine connector for SEC EDGAR submissions (`sec_edgar_entities.parquet`).

Mints authoritative SEC corporate issuers (10-K, 13F, Form D filers) missing from the
base snapshot as Tier-2 ``ref_org`` anchors (``anchor_system='sec'``,
``role_or_kind='sec_registrant'``, ``mint_tier='tier2_ref'``), attaches historical
``former_names_json`` aliases as ``label_claim`` rows (both on newly minted CIKs and on
already-active publishable base SEC issuers), and attaches 1:1 unique non-merge ``ein``
context claims (``is_primary=False``, ``evidence_grade='E2'``).

Hard privacy & fail-closed invariants:
1. **Zero natural-person minting:** Never mints or touches any CIK already present in
   ``sec_person``, ``rulings.S8_CONFIRMED_PERSONS``, ``PORTUGUESE_SA_TRAP_CIKS``,
   individual ``entity_type`` rows, or trailing ``/ST/`` natural-person SEC names.
2. **Trust/family-vehicle privacy split (`guard:sec-section16-private-10pct-internal`):**
   Any issuer matching ``has_trust_or_family_marker()`` (trusts, GRATs, estates,
   family LPs/LLCs/offices/foundations) ALWAYS lands as ``role_or_kind='sec_reporting_trust'``
   with ``audience='internal_evidence_only'``, NEVER ``publishable``.
3. **US-only state mapping:** Maps ``state_of_incorporation`` into ``state`` ONLY when it
   is a valid 2-letter US postal state/territory code (foreign EDGAR codes such as ``E9``
   or ``X0`` remain ``state=None``).
4. **Non-merge EIN context only:** Drops placeholder/sentinel EINs and any EIN shared by
   more than one CIK or already assigned in ``base_tables``; emits remaining 1:1 EINs
   strictly as ``is_primary=False`` context claims.
"""

from __future__ import annotations

import csv
import json
import math
import re
import tempfile
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import spicy_docs_persons as sdp

from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.names import normalize_name
from spicyentities.rulings import S8_CONFIRMED_PERSONS
from spicyentities.sec_owner_kind import (
    INTERNAL,
    KIND_CORP,
    KIND_TRUST,
    PORTUGUESE_SA_TRAP_CIKS,
    PUBLISHABLE,
    US_STATE_POSTAL_CODES,
    has_corporate_marker,
    has_trust_or_family_marker,
)

SEC_EDGAR_SPINE_METHOD_VERSION = "sec-edgar-spine@1.0"

_CIK_DIGITS_RE = re.compile(r"^[0-9]{1,10}$")
_NON_DIGIT_RE = re.compile(r"\D+")
_EIN_RE = re.compile(r"^[0-9]{9}$")
_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")
_SLASH_STATE_RE = re.compile(r"\s*/([A-Za-z]{2})/?$", re.IGNORECASE)
# Unambiguous legal-entity / institutional designators supplementing sec_owner_kind.has_corporate_marker
# (which targets Form 4 queue names where INC/CORP/LLC/LP/LTD were pre-filtered upstream).
_EDGAR_LEGAL_ENTITY_RE = re.compile(
    r"(?:"
    r"\b(?:INC\.?|INCORPORATED|CORP\.?|CORPORATION|LLC|L\.L\.C\.?|PLLC|P\.L\.L\.C\.?|"
    r"LP|L\.P\.?|LLP|L\.L\.P\.?|LLLP|LTD\.?|LIMITED|PLC|P\.L\.C\.?|"
    r"BANCORP|BANCSHARES|REIT|ETF|FUND|FUNDS|PENSION|ENDOWMENT|"
    r"UNIVERSITY|COLLEGE|HOSPITAL|AUTHORITY|ASSOCIATION|SOCIETY|INSTITUTE)\b"
    r"|\b(?:ASSET|INVESTMENT|CAPITAL|WEALTH|PORTFOLIO)\s+MANAGEMENT\b"
    r"|\bRETIREMENT\s+SYSTEM\b"
    r")",
    re.IGNORECASE,
)

_INDIVIDUAL_ENTITY_TYPES: frozenset[str] = frozenset({
    "individual",
    "person",
    "natural_person",
    "natural person",
})
_CORPORATE_ENTITY_TYPES: frozenset[str] = frozenset({
    "operating",
    "investment",
    "fund",
    "business",
    "corporate",
    "corporation",
})
_PLACEHOLDER_EINS: frozenset[str] = frozenset({
    "000000000",
    "000000001",
    "111111111",
    "123456789",
    "222222222",
    "333333333",
    "444444444",
    "555555555",
    "666666666",
    "777777777",
    "888888888",
    "999999902",
    "999999999",
})


def _clean_text(value: object) -> str:
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _as_bool(value: object) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return bool(value)
    return _clean_text(value).lower() in {"1", "true", "t", "yes", "y"}


def normalize_sec_cik(raw: object) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        text = str(raw)
    elif isinstance(raw, float):
        if not math.isfinite(raw) or not raw.is_integer():
            return None
        text = str(int(raw))
    else:
        text = _clean_text(raw)
        if text.endswith(".0") and text[:-2].isdigit():
            text = text[:-2]
    if not _CIK_DIGITS_RE.fullmatch(text) or int(text) <= 0:
        return None
    return text.zfill(10)


def normalize_ein(raw: object) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    digits = _NON_DIGIT_RE.sub("", _clean_text(raw))
    if not _EIN_RE.fullmatch(digits):
        return None
    if digits in _PLACEHOLDER_EINS or digits.startswith("00"):
        return None
    if len(set(digits)) == 1:
        return None
    return digits


def _parse_date(raw: object) -> date | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, date):
        return raw
    text = _clean_text(raw)
    if not text:
        return None
    if len(text) == 8 and text.isdigit():
        try:
            return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
        except ValueError:
            return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _parse_former_names(raw: object) -> list[tuple[str, date | None, date | None]]:
    """Parse ``former_names_json`` into cleaned ``(name, valid_from, valid_through)`` tuples."""
    if raw is None:
        return []
    parsed: Any
    if isinstance(raw, str):
        text = raw.strip()
        if not text or text in {"[]", "null", "None"}:
            return []
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            return []
    elif isinstance(raw, (list, tuple)):
        parsed = raw
    else:
        return []
    if not isinstance(parsed, (list, tuple)):
        return []

    out: list[tuple[str, date | None, date | None]] = []
    for item in parsed:
        if isinstance(item, str):
            name = _clean_text(item)
            if name:
                out.append((name, None, None))
        elif isinstance(item, Mapping):
            name = _clean_text(item.get("name") or item.get("former_name"))
            if not name:
                continue
            vf = _parse_date(item.get("from") or item.get("valid_from"))
            vt = _parse_date(item.get("to") or item.get("valid_through"))
            if vf is not None and vt is not None and vf > vt:
                vt = None
            out.append((name, vf, vt))
    return out


def _open_duckdb(*, temp_dir: Path | None = None, db_path: Path | None = None) -> duckdb.DuckDBPyConnection:
    if db_path is not None:
        db_path.unlink(missing_ok=True)
        Path(f"{db_path}.wal").unlink(missing_ok=True)
        con = duckdb.connect(str(db_path))
    else:
        con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 2")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    if temp_dir is not None:
        temp_dir.mkdir(parents=True, exist_ok=True)
        escaped = str(temp_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{escaped}'")
    return con


def _register_parquet(
    con: duckdb.DuckDBPyConnection, view_name: str, path: Path
) -> None:
    raw = str(path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _load_base_sec_state(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
    scratch_dir: Path | None = None,
) -> tuple[set[str], set[str], set[str], set[str]]:
    """Return ``(active_pub_sec, all_sec, all_sec_person, all_eins)`` from ``base_tables``."""
    ids_path = base_tables.get("linked/entity-identifiers")
    if ids_path is None or not Path(ids_path).is_file():
        return set(), set(), set(S8_CONFIRMED_PERSONS), set()
    orgs_path = base_tables.get("linked/organizations")
    if scratch_dir is not None:
        Path(scratch_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=scratch_dir, prefix="sec_edgar_base_"
    ) as tmp_dir_str:
        tmp_dir = Path(tmp_dir_str)
        con = _open_duckdb(temp_dir=tmp_dir / "spill")
        try:
            _register_parquet(con, "base_ids", Path(ids_path))
            all_sec: set[str] = set()
            all_sec_person: set[str] = set(S8_CONFIRMED_PERSONS)
            all_eins: set[str] = set()
            for sys_name, raw_id in con.execute(
                """
                SELECT DISTINCT source_system, TRIM(source_identifier)
                FROM base_ids
                WHERE source_system IN ('sec', 'sec_person', 'ein')
                  AND source_identifier IS NOT NULL
                """
            ).fetchall():
                if sys_name == "sec":
                    cik = normalize_sec_cik(raw_id)
                    if cik is not None:
                        all_sec.add(cik)
                elif sys_name == "sec_person":
                    cik = normalize_sec_cik(raw_id)
                    if cik is not None:
                        all_sec_person.add(cik)
                elif sys_name == "ein":
                    ein = normalize_ein(raw_id)
                    if ein is not None:
                        all_eins.add(ein)

            if orgs_path is not None and Path(orgs_path).is_file():
                _register_parquet(con, "base_orgs", Path(orgs_path))
                pub_rows = con.execute(
                    """
                    SELECT DISTINCT TRIM(i.source_identifier)
                    FROM base_ids AS i
                    JOIN base_orgs AS o ON o.org_id = i.org_id
                    WHERE i.entity_kind = 'organization'
                      AND i.source_system = 'sec'
                      AND i.audience = 'publishable'
                      AND (i.valid_from IS NULL OR i.valid_from <= ?)
                      AND (i.valid_through IS NULL OR i.valid_through >= ?)
                      AND o.status = 'active'
                      AND o.audience = 'publishable'
                    """,
                    [as_of, as_of],
                ).fetchall()
            else:
                pub_rows = con.execute(
                    """
                    SELECT DISTINCT TRIM(source_identifier)
                    FROM base_ids
                    WHERE entity_kind = 'organization'
                      AND source_system = 'sec'
                      AND audience = 'publishable'
                      AND (valid_from IS NULL OR valid_from <= ?)
                      AND (valid_through IS NULL OR valid_through >= ?)
                    """,
                    [as_of, as_of],
                ).fetchall()
            active_pub_sec = {
                cik for (raw,) in pub_rows if (cik := normalize_sec_cik(raw)) is not None
            }
        finally:
            con.close()
    return active_pub_sec, all_sec, all_sec_person, all_eins


def _iter_input_rows(
    path: Path,
    *,
    include_all_corporate_filers: bool = False,
    scratch_dir: Path | None = None,
) -> tuple[Iterable[dict[str, Any]], int, int]:
    """Yield candidate rows from Parquet (filtered in disk-backed DuckDB) or CSV.

    Returns ``(row_iterator, total_rows_read, prefiltered_non_target_rows)``.
    """
    path = Path(path)
    if path.suffix.lower() == ".parquet":
        if scratch_dir is not None:
            Path(scratch_dir).mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            dir=scratch_dir, prefix="sec_edgar_scan_"
        ) as tmp_dir_str:
            tmp_dir = Path(tmp_dir_str)
            con = _open_duckdb(
                temp_dir=tmp_dir / "spill", db_path=tmp_dir / "scan.duckdb"
            )
            try:
                _register_parquet(con, "in_edgar", path)
                total_rows = int(con.execute("SELECT COUNT(*) FROM in_edgar").fetchone()[0])
                cols = {
                    str(r[0]).lower(): str(r[0])
                    for r in con.execute("DESCRIBE in_edgar").fetchall()
                }

                def _col_or_null(name: str, default_sql: str = "NULL") -> str:
                    if name in cols:
                        q = '"' + cols[name].replace('"', '""') + '"'
                        return q
                    return default_sql

                c_has_10k = _col_or_null("has_10k", "FALSE")
                c_has_13f = _col_or_null("has_13f", "FALSE")
                c_has_form_d = _col_or_null("has_form_d", "FALSE")
                c_etype = _col_or_null("entity_type", "''")
                if include_all_corporate_filers:
                    corp_types_sql = ", ".join(
                        f"'{t}'" for t in sorted(_CORPORATE_ENTITY_TYPES)
                    )
                    where_sql = (
                        f"COALESCE(TRY_CAST({c_has_10k} AS BOOLEAN), FALSE) "
                        f"OR COALESCE(TRY_CAST({c_has_13f} AS BOOLEAN), FALSE) "
                        f"OR COALESCE(TRY_CAST({c_has_form_d} AS BOOLEAN), FALSE) "
                        f"OR LOWER(TRIM(COALESCE(CAST({c_etype} AS VARCHAR), ''))) IN ({corp_types_sql})"
                    )
                else:
                    where_sql = (
                        f"COALESCE(TRY_CAST({c_has_10k} AS BOOLEAN), FALSE) "
                        f"OR COALESCE(TRY_CAST({c_has_13f} AS BOOLEAN), FALSE) "
                        f"OR COALESCE(TRY_CAST({c_has_form_d} AS BOOLEAN), FALSE)"
                    )

                sel_cols = [
                    "cik",
                    "entity_name",
                    "entity_type",
                    "sic",
                    "ein",
                    "state_of_incorporation",
                    "has_10k",
                    "has_13f",
                    "has_form_d",
                    "former_names_json",
                    "latest_filing_date",
                    "source_locator",
                ]
                select_exprs = ", ".join(
                    f"{_col_or_null(c)} AS {c}" for c in sel_cols
                )
                arrow_tbl = con.execute(
                    f"SELECT {select_exprs} FROM in_edgar WHERE {where_sql}"
                ).to_arrow_table()
                kept = arrow_tbl.num_rows
                prefiltered = max(0, total_rows - kept)
            finally:
                con.close()

        def _gen_arrow() -> Iterable[dict[str, Any]]:
            for batch in arrow_tbl.to_batches(max_chunksize=16_384):
                col_dict = batch.to_pydict()
                names = list(col_dict.keys())
                for idx in range(batch.num_rows):
                    yield {name: col_dict[name][idx] for name in names}

        return _gen_arrow(), total_rows, prefiltered

    def _gen_csv() -> Iterable[dict[str, Any]]:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            yield from reader

    return _gen_csv(), -1, 0


def _is_confirmed_edgar_org_name(entity_name: str) -> bool:
    """Return True iff ``entity_name`` carries positive corporate/institutional evidence.

    Combines ``sec_owner_kind.has_corporate_marker`` (with its ``CO``/``BANK``/``NV`` guards),
    unambiguous legal-entity designators (``INC``, ``CORP``, ``LLC``, ``LP``, ``LTD``, etc.),
    and ``spicy_docs_persons.is_non_person_or_error_name`` (blocked on trailing ``/ST/`` tags).
    """
    if has_corporate_marker(entity_name):
        return True
    if _EDGAR_LEGAL_ENTITY_RE.search(entity_name):
        return True
    # Allow spicy_docs_persons non-person confirmation only when no trailing /ST/ tag could be a person.
    slash_match = _SLASH_STATE_RE.search(entity_name)
    if not (slash_match and slash_match.group(1).upper() in US_STATE_POSTAL_CODES):
        if sdp.is_non_person_or_error_name(entity_name):
            return True
    return False


def _classify_edgar_issuer(
    *,
    cik: str,
    entity_name: str,
    entity_type: str,
    has_10k: bool,
    has_13f: bool,
    has_form_d: bool,
    include_all_corporate_filers: bool,
    base_sec_person: set[str],
) -> tuple[str | None, str | None, str | None]:
    """Return ``(role_or_kind, audience, skip_reason)`` for a candidate SEC EDGAR entity."""
    if cik in base_sec_person or cik in PORTUGUESE_SA_TRAP_CIKS:
        return None, None, "sec_person_protected"

    etype = _clean_text(entity_type).lower()
    if etype in _INDIVIDUAL_ENTITY_TYPES:
        return None, None, "individual_entity_type"

    is_target = has_10k or has_13f or has_form_d
    if not is_target:
        if not include_all_corporate_filers:
            return None, None, "non_target_filing_class"
        if etype not in _CORPORATE_ENTITY_TYPES or not _is_confirmed_edgar_org_name(
            entity_name
        ):
            return None, None, "non_corporate_other_filer"

    # Fail-closed privacy precedence: trusts/GRATs/estates/family vehicles ALWAYS internal!
    if has_trust_or_family_marker(entity_name):
        return KIND_TRUST, INTERNAL, None

    # Non-10-K privacy guards: 13F/Form-D/other filers can include natural-person filers with
    # trailing `/ST/` suffixes or blank/`other` `entity_type`. Require positive institutional /
    # corporate evidence before minting `publishable` `sec_registrant`.
    if not has_10k:
        slash_match = _SLASH_STATE_RE.search(entity_name)
        if slash_match and slash_match.group(1).upper() in US_STATE_POSTAL_CODES:
            if not _is_confirmed_edgar_org_name(entity_name):
                return None, None, "slash_state_person_name"
        if etype not in _CORPORATE_ENTITY_TYPES:
            if not _is_confirmed_edgar_org_name(entity_name):
                return None, None, "uncorroborated_non_10k_person_or_other"

    return KIND_CORP, PUBLISHABLE, None


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


@dataclass(frozen=True, slots=True)
class SecEdgarSpineConnector:
    """Declarative Tier-0 spine connector for SEC EDGAR submissions (`sec_edgar_entities.parquet`)."""

    name: str = "sec_edgar_spine"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    include_all_corporate_filers: bool = False
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Mints authoritative SEC EDGAR 10-K/13F/Form-D corporate issuers as Tier-2 ref_org "
                "anchors; excludes natural persons and sec_person CIKs; routes trusts/GRATs/estates/"
                "family vehicles strictly to internal_evidence_only; emits EIN strictly as unique "
                "non-merge context."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-j0-4-sec-edgar-spine",
            review_doc_path="evaluation/visual-reviews/sec-edgar-spine-visual-review.md",
            original_path="raw/sec_edgar/submissions.zip",
            original_sha256="0" * 64,
            locator_or_page="sec_edgar_entities.parquet#sample:10k-13f-formd",
            viewed_image_path="evaluation/visual-reviews/sec-edgar-spine-sample.png",
            sample_limits=(
                "Derived from SEC EDGAR bulk submissions.zip; individual/trust privacy split "
                "reuses audited sec_owner_kind rules."
            ),
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#sec-foia-adv-and-dera-bulk"
    identifier_systems: tuple[str, ...] = ("sec", "ein")
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract missing SEC EDGAR corporate issuers, former-name aliases, and unique non-merge EINs."""
        if "sec_edgar_entities" not in ctx.input_pins:
            raise ValueError(
                "SecEdgarSpineConnector requires pinned input 'sec_edgar_entities' in ctx.input_pins"
            )
        pin = ctx.input_pins["sec_edgar_entities"]
        pin_sha, _ = verify_input_pin(pin)

        active_pub_sec, all_base_sec, all_sec_person, all_base_eins = (
            _load_base_sec_state(
                ctx.base_tables, as_of=ctx.as_of, scratch_dir=ctx.scratch_dir
            )
        )

        # Deduplicate target input rows deterministically by CIK (latest_filing_date desc, entity_name asc).
        by_cik: dict[str, dict[str, Any]] = {}
        skip_counts: Counter[str] = Counter()
        row_iter, pre_total_rows, prefiltered_rows = _iter_input_rows(
            Path(pin.path),
            include_all_corporate_filers=self.include_all_corporate_filers,
            scratch_dir=ctx.scratch_dir,
        )
        if prefiltered_rows > 0:
            skip_counts["non_target_filing_class"] += prefiltered_rows
        scanned_rows = 0

        for raw in row_iter:
            scanned_rows += 1
            cik = normalize_sec_cik(raw.get("cik"))
            if cik is None:
                skip_counts["invalid_cik"] += 1
                continue
            name = _clean_text(raw.get("entity_name"))
            norm = normalize_name(name)
            if not name or not norm:
                skip_counts["blank_name"] += 1
                continue
            latest_dt = _parse_date(raw.get("latest_filing_date"))
            rec = {
                "cik": cik,
                "entity_name": name,
                "normalized_name": norm,
                "entity_type": _clean_text(raw.get("entity_type")),
                "sic": _clean_text(raw.get("sic")) or None,
                "ein": normalize_ein(raw.get("ein")),
                "state_of_incorporation": _clean_text(
                    raw.get("state_of_incorporation")
                ).upper()
                or None,
                "has_10k": _as_bool(raw.get("has_10k")),
                "has_13f": _as_bool(raw.get("has_13f")),
                "has_form_d": _as_bool(raw.get("has_form_d")),
                "former_names": _parse_former_names(raw.get("former_names_json")),
                "latest_filing_date": latest_dt,
                "source_locator": _clean_text(raw.get("source_locator")) or None,
            }
            prev = by_cik.get(cik)
            if prev is None:
                by_cik[cik] = rec
            else:
                # Merge filing booleans and former names; prefer newer latest_filing_date for canonical fields.
                prev_dt = prev["latest_filing_date"] or date.min
                curr_dt = latest_dt or date.min
                merged_former = prev["former_names"] + rec["former_names"]
                merged_flags = {
                    "has_10k": prev["has_10k"] or rec["has_10k"],
                    "has_13f": prev["has_13f"] or rec["has_13f"],
                    "has_form_d": prev["has_form_d"] or rec["has_form_d"],
                }
                winner = (
                    rec
                    if (curr_dt, rec["entity_name"]) > (prev_dt, prev["entity_name"])
                    else prev
                )
                winner = dict(winner)
                winner.update(merged_flags)
                winner["former_names"] = merged_former
                if winner["ein"] is None:
                    winner["ein"] = prev["ein"] or rec["ein"]
                by_cik[cik] = winner

        # Count EIN uniqueness across all surviving CIK records so shared parent/agent EINs are never attached.
        ein_cik_counts: Counter[str] = Counter(
            rec["ein"] for rec in by_cik.values() if rec["ein"] is not None
        )

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        label_rows: list[dict[str, Any]] = []
        stats: Counter[str] = Counter()

        for cik in sorted(by_cik):
            rec = by_cik[cik]
            role_or_kind, audience, skip_reason = _classify_edgar_issuer(
                cik=cik,
                entity_name=rec["entity_name"],
                entity_type=rec["entity_type"],
                has_10k=rec["has_10k"],
                has_13f=rec["has_13f"],
                has_form_d=rec["has_form_d"],
                include_all_corporate_filers=self.include_all_corporate_filers,
                base_sec_person=all_sec_person,
            )
            if skip_reason is not None or role_or_kind is None or audience is None:
                skip_counts[skip_reason or "filtered"] += 1
                continue

            in_base_any = cik in all_base_sec
            in_base_active_pub = cik in active_pub_sec
            raw_state = rec["state_of_incorporation"]
            us_state = raw_state if raw_state in US_STATE_POSTAL_CODES else None
            country = "US" if us_state is not None else None

            loc_fragment = _compact_json(
                {
                    "cik": cik,
                    "has_10k": rec["has_10k"],
                    "has_13f": rec["has_13f"],
                    "has_form_d": rec["has_form_d"],
                    "source": rec["source_locator"],
                }
            )
            ev_locator = f"spicy-regs:sec_edgar_entities@sha256:{pin_sha}#{loc_fragment}"

            can_attach_claims = False
            entity_audience = audience

            if not in_base_any:
                if not ctx.allow_tier2_mint:
                    skip_counts["tier2_mint_disabled"] += 1
                    continue
                can_attach_claims = True
                stats[f"minted_{role_or_kind}"] += 1
                entity_obs_rows.append(
                    {
                        "obs_key": f"sec_edgar_spine:sec:{cik}",
                        "entity_kind": "organization",
                        "anchor_system": "sec",
                        "anchor_identifier": cik,
                        "canonical_name": rec["entity_name"],
                        "normalized_name": rec["normalized_name"],
                        "role_or_kind": role_or_kind,
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": us_state,
                        "country": country,
                        "birth_year": None,
                        "status": "active",
                        "audience": entity_audience,
                        "mint_tier": "tier2_ref",
                        "source_sha256": pin_sha,
                        "evidence_locator": ev_locator,
                    }
                )
                label_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "sec",
                        "anchor_identifier": cik,
                        "label_kind": "canonical",
                        "label": rec["entity_name"],
                        "tenure": 0,
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": pin_sha,
                    }
                )
            elif in_base_active_pub and role_or_kind == KIND_CORP:
                # Already minted in base: only enrich with former names and missing unique non-merge EIN.
                can_attach_claims = True
                entity_audience = PUBLISHABLE
                stats["enriched_base_sec"] += 1
            else:
                skip_counts["existing_non_pub_or_trust_base_sec"] += 1
                continue

            if not can_attach_claims:
                continue

            # Deduplicate former names by normalized form, dropping canonical duplicates.
            former_by_norm: dict[str, tuple[str, date | None, date | None]] = {}
            for fname, vf, vt in rec["former_names"]:
                fnorm = normalize_name(fname)
                if not fnorm or fnorm == rec["normalized_name"]:
                    continue
                prev_f = former_by_norm.get(fnorm)
                if prev_f is None:
                    former_by_norm[fnorm] = (fname, vf, vt)
                else:
                    p_name, p_vf, p_vt = prev_f
                    new_vf = min(d for d in (p_vf, vf) if d is not None) if (p_vf or vf) else None
                    new_vt = max(d for d in (p_vt, vt) if d is not None) if (p_vt or vt) else None
                    if new_vf is not None and new_vt is not None and new_vf > new_vt:
                        new_vt = None
                    former_by_norm[fnorm] = (min(p_name, fname), new_vf, new_vt)

            for fnorm in sorted(former_by_norm):
                fname, vf, vt = former_by_norm[fnorm]
                label_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "sec",
                        "anchor_identifier": cik,
                        "label_kind": "former",
                        "label": fname,
                        "tenure": 0,
                        "valid_from": vf,
                        "valid_through": vt,
                        "source_sha256": pin_sha,
                    }
                )
                stats["former_labels_emitted"] += 1

            # Attach 1:1 unique non-merge EIN context only (never merge key, never shared EIN!).
            ein = rec["ein"]
            if (
                ein is not None
                and ein_cik_counts[ein] == 1
                and ein not in all_base_eins
            ):
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "sec",
                        "anchor_identifier": cik,
                        "source_system": "ein",
                        "source_identifier": ein,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": entity_audience,
                        "evidence_grade": "E2",
                        "method_version": SEC_EDGAR_SPINE_METHOD_VERSION,
                        "source_sha256": pin_sha,
                        "evidence_locator": ev_locator,
                    }
                )
                stats["unique_ein_claims_emitted"] += 1

        total_rows = pre_total_rows if pre_total_rows >= 0 else scanned_rows
        distinct_ciks_read = len(by_cik)
        del by_cik
        ctx.scratch_dir.mkdir(parents=True, exist_ok=True)
        stats_payload = {
            "total_rows_read": total_rows,
            "distinct_ciks_read": distinct_ciks_read,
            "emitted_entity_obs": len(entity_obs_rows),
            "emitted_id_claims": len(id_claim_rows),
            "emitted_label_claims": len(label_rows),
            "stats": dict(sorted(stats.items())),
            "skipped_by_reason": dict(sorted(skip_counts.items())),
        }
        (ctx.scratch_dir / "sec_edgar_spine_stats.json").write_text(
            json.dumps(stats_payload, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

        entity_obs_rows.sort(key=lambda r: r["obs_key"])
        id_claim_rows.sort(
            key=lambda r: (
                r["anchor_identifier"],
                r["source_system"],
                r["source_identifier"],
            )
        )
        label_rows.sort(
            key=lambda r: (
                r["anchor_identifier"],
                r["label_kind"],
                r["label"],
                r["tenure"],
            )
        )

        entity_obs_tbl = _table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA)
        entity_obs_rows.clear()
        id_claim_tbl = _table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA)
        id_claim_rows.clear()
        label_claim_tbl = _table_from_rows(label_rows, LABEL_CLAIM_SCHEMA)
        label_rows.clear()

        out = ConnectorOutput(
            entity_obs=entity_obs_tbl,
            id_claim=id_claim_tbl,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=label_claim_tbl,
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )
        validate_arrow_table_schema(
            out.entity_obs, ENTITY_OBS_SCHEMA, label="sec_edgar_spine.entity_obs"
        )
        validate_arrow_table_schema(
            out.id_claim, ID_CLAIM_SCHEMA, label="sec_edgar_spine.id_claim"
        )
        validate_arrow_table_schema(
            out.rel_claim, REL_CLAIM_SCHEMA, label="sec_edgar_spine.rel_claim"
        )
        validate_arrow_table_schema(
            out.label_claim, LABEL_CLAIM_SCHEMA, label="sec_edgar_spine.label_claim"
        )
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="sec_edgar_spine.judgement_or_queue",
        )
        return out


__all__ = [
    "SEC_EDGAR_SPINE_METHOD_VERSION",
    "SecEdgarSpineConnector",
    "normalize_ein",
    "normalize_sec_cik",
]
