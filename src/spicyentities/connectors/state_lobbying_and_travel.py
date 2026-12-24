"""Wave C connector for 6-State Lobbying Parquets (Frontier 1) & Senate Privately Sponsored Travel.

Consumes:
1. Frontier 1 ``state_lobbying`` Parquets (single pin ``state_lobbying`` or per-state pins
   ``state_lobbying:ca``, ``state_lobbying:tx``, ``state_lobbying:ny``, ``state_lobbying:fl``,
   ``state_lobbying:wa``, ``state_lobbying:il``, etc.) bridging directly into Wave 3D
   ``openstates`` (``ocd_person`` / ``ocd_organization``) and Wave 4A ``state_charters``
   (``state_charter``):
   - ``state_lobbies_for`` (lobbying firm -> client organization)
   - ``state_lobbyist_at`` (registered public state lobbyist -> lobbying firm / client)
   - ``state_lobbied_bill`` (lobbying client / firm -> state legislature ``ocd_organization`` /
     ``org_mention`` with bill refs in ``role_detail`` & ``evidence_locator`` — NEVER mints
     synthetic bills as ``organizations``!, P2-1)
   - ``state_official_dual_employment`` (corroborated ``ocd_person`` state official -> corporate/lobbying org)
2. Senate Privately Sponsored Travel (normalized ``senate_travel`` Parquet OR raw
   ``senate_travel_xml`` / ``giftruledata.zip`` archive acquired by ``spicy_docs.sources.senate_travel``):
   - ``sponsored_official_travel`` (corporate/foundation sponsor -> corroborated **Senate-only**
     ``bioguide`` or ``congressional_institution:us-senate``)

HARD STATUTORY, PRIVACY & DEDUP INVARIANTS:
1. Refuses all ``52 U.S.C. 30111(a)(4)`` donor/receipt tables, ``5 U.S.C. 13107``
   financial-disclosure tables, and personal PII columns fail-closed.
2. **Daniel Anderl Act & Senate-Only Chamber Guard (P1-6):**
   - Excludes ALL judicial people (``primary_role`` OR ``fjc``/``courtlistener_person``/``scdb_justice``)
     from BOTH OpenStates dual-employment AND Senate travel matching.
   - Restricts Senator matching strictly to Senate-confirmed legislators (``lis`` identifier OR
     ``source/bioguide-members-ref`` ``chamber = 'senate'``) so House Representatives never
     receive Senate Gift Rule travel edges (falling back safely to ``us-senate``).
   - Requires ``explicit_ocd in base_ocd_by_id`` fail-closed on ``state_official_dual_employment``.
   - Scrubs & validates ``lob_nm`` before minting ``state_lobbyist`` (rejecting placeholders,
     emails, and corporate/org strings).
3. **Exact PK Aggregation Across All Pins (P1-3)** & **Full-XML Case-Insensitive DOCTYPE/ENTITY Guard (P2-3)**.
"""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
import zipfile
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from spicyentities.connector_engine import StatutoryWallViolationError
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    verify_input_pin,
)
from spicyentities.connectors._wavec_common import (
    NATURAL_PERSON_ORG_PLACEHOLDERS,
    assert_local_file_pin,
    assert_no_forbidden_columns,
    assert_no_judicial_pii_in_rows,
    assert_statutory_walls_on_pin,
    build_validated_output,
    clamp_date_range,
    clean_text,
    compact_json,
    has_corporate_or_institutional_marker,
    is_natural_person_or_placeholder_org,
    match_corroborated_org,
    open_duckdb,
    parse_date,
    probe_base_orgs,
    probe_base_system_ids,
    register_parquet_literal,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

STATE_LOBBYING_TRAVEL_METHOD_VERSION = "state-lobbying-travel-connector@1.0"
STATE_LOBBYING_TRAVEL_ACTOR = "connector:state-lobbying-travel"
ASSERTER_STATE_LOBBYING = "state-lobbying:filings"
ASSERTER_SENATE_TRAVEL = "senate:gift-rule-travel"
RULING_DUAL_EMP_AMBIGUOUS = "state-dual-employment-ambiguous-held"

ALLOWED_STATE_ORG_SPINE_SYSTEMS: frozenset[str] = frozenset({"state_charter", "sam", "sec"})
ALLOWED_TRAVEL_SPONSOR_SPINE_SYSTEMS: frozenset[str] = frozenset({"sam", "sec", "ipeds_unitid", "ror"})
ALLOWED_STATE_LOBBYING_TRAVEL_PINS: frozenset[str] = frozenset({
    "state_lobbying",
    "senate_travel",
    "senate_travel_xml",
})
ALLOWED_STATE_LOBBYING_TRAVEL_PREFIXES: tuple[str, ...] = ("state_lobbying:",)

_OCD_PERSON_RE = re.compile(
    r"^ocd-person/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
_BIOGUIDE_RE = re.compile(r"^[A-Z][0-9]{6}$")
_STATE_RE = re.compile(r"^[A-Z]{2}$")
_EMAIL_RE = re.compile(r"[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}", re.I)
_XML_FORBIDDEN_DECL_RE = re.compile(rb"<!(?:DOCTYPE|ENTITY)\b", re.I)
_FORBIDDEN_PERSONAL_PII_COLS: frozenset[str] = frozenset({
    "home_address",
    "residential_address",
    "personal_email",
    "personal_phone",
    "home_phone",
    "ssn",
    "birth_date",
    "date_of_birth",
    "dob",
    "spouse_name",
})
_MAX_TRAVEL_XML_BYTES = 128 * 1024 * 1024


def _slug_id(value: str, *, max_len: int = 48) -> str:
    s = re.sub(r"[^a-z0-9_.-]+", "-", value.strip().lower()).strip("-._")
    return s[:max_len] or "unknown"


def _to_decimal(val: object) -> Decimal:
    if val is None:
        return Decimal("0")
    try:
        d = Decimal(str(val))
        return d if d > 0 else Decimal("0")
    except InvalidOperation:
        return Decimal("0")


def _is_valid_lobbyist_person_name(raw_name: object) -> bool:
    """Validate & scrub registered state lobbyist person names (P1-6)."""
    cleaned = clean_text(raw_name)
    if not cleaned or len(cleaned) < 2:
        return False
    if _EMAIL_RE.search(cleaned):
        return False
    norm = normalize_name(cleaned)
    if not norm or norm.isdigit() or norm in NATURAL_PERSON_ORG_PLACEHOLDERS:
        return False
    # Never mint corporate/organization strings as a person!
    if has_corporate_or_institutional_marker(cleaned):
        return False
    return True


def _probe_base_openstates_people(
    base_tables: dict[str, Path],
) -> tuple[dict[str, tuple[str, str]], dict[tuple[str, str], list[str]]]:
    """Return ``(by_ocd_id -> (person_id, norm_name), by_name_state -> [ocd_person_id, ...])`` excluding judicial people."""
    people_path = base_tables.get("linked/people")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not people_path
        or not ids_path
        or not Path(people_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, {}
    con = open_duckdb()
    try:
        pcols = register_parquet_literal(con, "b_people", Path(people_path))
        register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.person_id"
            res_pid = "COALESCE(r.current_id, i.person_id)"
        else:
            redir_join = ""
            res_pid = "i.person_id"

        state_expr = "UPPER(COALESCE(p.state, ''))" if "state" in pcols else "''"
        rows = con.execute(
            f"""
            WITH res AS (
                SELECT i.source_system, i.source_identifier, {res_pid} AS pid
                FROM b_ids AS i
                {redir_join}
                WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
            ),
            judicial AS (
                SELECT person_id AS pid FROM b_people
                WHERE primary_role IN ('judge', 'non_article_iii_judge')
                UNION
                SELECT pid FROM res
                WHERE source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
            )
            SELECT r.source_identifier, p.person_id, p.canonical_name, {state_expr}
            FROM res AS r
            JOIN b_people AS p ON p.person_id = r.pid
            WHERE r.source_system = 'ocd_person'
              AND p.status IN ('active', 'inactive')
              AND p.audience = 'publishable'
              AND p.person_id NOT IN (SELECT pid FROM judicial)
            """
        ).fetchall()
        by_ocd: dict[str, tuple[str, str]] = {}
        by_name_state: dict[tuple[str, str], list[str]] = {}
        for ocd_id_raw, pid_raw, cname_raw, st_raw in rows:
            ocd_id = clean_text(ocd_id_raw)
            norm = normalize_name(clean_text(cname_raw))
            st = clean_text(st_raw).upper()
            by_ocd[ocd_id] = (str(pid_raw), norm)
            if norm and st:
                by_name_state.setdefault((norm, st), []).append(ocd_id)
        return by_ocd, by_name_state
    finally:
        con.close()


def _probe_base_state_legislatures(base_tables: dict[str, Path]) -> dict[str, str]:
    """Return ``state_code -> ocd_organization_id`` for active publishable state legislative bodies."""
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not orgs_path
        or not ids_path
        or not Path(orgs_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}
    con = open_duckdb()
    try:
        ocols = register_parquet_literal(con, "b_orgs", Path(orgs_path))
        register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            res_oid = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            res_oid = "i.org_id"
        kind_filter = (
            "AND COALESCE(o.org_kind, '') = 'state_legislative_body'"
            if "org_kind" in ocols
            else ""
        )
        rows = con.execute(
            f"""
            SELECT UPPER(COALESCE(o.state, '')) AS st, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {res_oid}
            WHERE i.entity_kind = 'organization'
              AND i.source_system = 'ocd_organization'
              AND i.is_primary = TRUE
              AND o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
              {kind_filter}
            """
        ).fetchall()
        by_state: dict[str, list[str]] = {}
        for st, oid in rows:
            st_c = clean_text(st).upper()
            if _STATE_RE.fullmatch(st_c) and oid:
                by_state.setdefault(st_c, []).append(str(oid))
        return {st: oids[0] for st, oids in by_state.items() if len(set(oids)) == 1}
    finally:
        con.close()


def _probe_base_senators(base_tables: dict[str, Path]) -> tuple[dict[str, list[str]], set[str]]:
    """Return ``(norm_name -> [bioguide_id, ...], verified_senator_bioguides)`` strictly for **Senate** non-judicial legislators (P1-6)."""
    people_path = base_tables.get("linked/people")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not people_path
        or not ids_path
        or not Path(people_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, set()

    con = open_duckdb()
    try:
        pcols = register_parquet_literal(con, "b_people", Path(people_path))
        register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.person_id"
            res_pid = "COALESCE(r.current_id, i.person_id)"
        else:
            redir_join = ""
            res_pid = "i.person_id"

        # Senate chamber verification via `lis` identifier OR `source/bioguide-members-ref` chamber='senate'
        # OR `linked/people.chamber = 'senate'` (never matching House Representatives!).
        bio_ref_path = base_tables.get("source/bioguide-members-ref")
        senate_bioguides_from_ref: set[str] = set()
        if bio_ref_path and Path(bio_ref_path).is_file():
            bcols = register_parquet_literal(con, "b_bioref", Path(bio_ref_path))
            if "bioguide_id" in bcols and "chamber" in bcols:
                for (bid,) in con.execute(
                    "SELECT DISTINCT UPPER(TRIM(CAST(bioguide_id AS VARCHAR))) FROM b_bioref "
                    "WHERE LOWER(TRIM(COALESCE(CAST(chamber AS VARCHAR), ''))) IN ('senate', 'sen')"
                ).fetchall():
                    if bid and _BIOGUIDE_RE.fullmatch(str(bid)):
                        senate_bioguides_from_ref.add(str(bid))

        chamber_col_sql = (
            "LOWER(TRIM(COALESCE(CAST(p.chamber AS VARCHAR), '')))"
            if "chamber" in pcols
            else "''"
        )
        rows = con.execute(
            f"""
            WITH res AS (
                SELECT i.source_system, i.source_identifier, {res_pid} AS pid
                FROM b_ids AS i
                {redir_join}
                WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
            ),
            judicial AS (
                SELECT person_id AS pid FROM b_people
                WHERE primary_role IN ('judge', 'non_article_iii_judge')
                UNION
                SELECT pid FROM res
                WHERE source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
            ),
            has_lis AS (
                SELECT DISTINCT pid FROM res WHERE source_system = 'lis'
            )
            SELECT UPPER(TRIM(r.source_identifier)) AS bioguide_id,
                   p.canonical_name,
                   (l.pid IS NOT NULL) AS is_lis_senator,
                   ({chamber_col_sql} IN ('senate', 'sen')) AS is_chamber_senator
            FROM res AS r
            JOIN b_people AS p ON p.person_id = r.pid
            LEFT JOIN has_lis AS l ON l.pid = p.person_id
            WHERE r.source_system = 'bioguide'
              AND p.status IN ('active', 'inactive')
              AND p.audience = 'publishable'
              AND p.person_id NOT IN (SELECT pid FROM judicial)
            """
        ).fetchall()

        by_name: dict[str, list[str]] = {}
        senator_bioguides: set[str] = set()
        for bio_raw, cname_raw, is_lis, is_chamber_sen in rows:
            bio = clean_text(bio_raw).upper()
            cname = clean_text(cname_raw)
            if not _BIOGUIDE_RE.fullmatch(bio) or not cname:
                continue
            # P1-6: STRICT Senate-only filter — House Representatives NEVER qualify!
            if not (bool(is_lis) or bool(is_chamber_sen) or bio in senate_bioguides_from_ref):
                continue
            senator_bioguides.add(bio)
            norm = normalize_name(cname)
            if norm:
                by_name.setdefault(norm, []).append(bio)
                toks = norm.split()
                if len(toks) >= 2:
                    rev_variants = [f"{toks[-1]} {toks[0]}"]
                    if len(toks) >= 3:
                        # Support real Senate GiftRule OfficeName variants like
                        # "CAPITO, SHELLEY MOORE" and "RISCH, JAMES E".
                        rev_variants.append(f"{toks[-1]} {' '.join(toks[:-1])}")
                        rev_variants.append(f"{toks[-1]} {toks[0]} {toks[1][0]}")
                    for rev in rev_variants:
                        if bio not in by_name.setdefault(rev, []):
                            by_name[rev].append(bio)
        return by_name, senator_bioguides
    finally:
        con.close()


def _parse_senate_travel_xml_or_zip(path: Path) -> list[dict[str, Any]]:
    """Safely parse Senate ``GiftRule`` XML or ``giftruledata.zip`` (P2-3: full-XML case-insensitive DOCTYPE/ENTITY guard!)."""
    raw = path.read_bytes()
    if path.suffix.lower() == ".zip" or raw[:2] == b"PK":
        with zipfile.ZipFile(path, "r") as zf:
            xml_members = [m for m in zf.infolist() if not m.is_dir() and m.filename.lower().endswith(".xml")]
            if not xml_members:
                raise ValueError(f"Senate travel ZIP contains no XML member: {path}")
            selected = next((m for m in xml_members if m.filename.lower() == "giftrule.xml"), xml_members[0])
            if selected.file_size > _MAX_TRAVEL_XML_BYTES:
                raise ValueError(f"Senate travel XML member exceeds max size: {selected.file_size}")
            xml_bytes = zf.read(selected)
    else:
        if len(raw) > _MAX_TRAVEL_XML_BYTES:
            raise ValueError(f"Senate travel XML exceeds max size: {len(raw)}")
        xml_bytes = raw

    # P2-3: Scan ENTIRE xml_bytes case-insensitively (catches late or lowercase <!doctype / <!entity)!
    if _XML_FORBIDDEN_DECL_RE.search(xml_bytes):
        raise ValueError("Senate travel XML refuses DOCTYPE/ENTITY declarations fail-closed")

    text = xml_bytes.decode("utf-8-sig")
    root = ET.fromstring(text)
    if root.tag != "GiftRule":
        raise ValueError(f"Senate travel XML root must be 'GiftRule', got {root.tag!r}")

    records: list[dict[str, Any]] = []
    for filer_el in root.findall("dbo.filer"):
        for office_el in filer_el.findall("dbo.Office"):
            office_name = clean_text(office_el.attrib.get("OfficeName"))
            for doc_el in office_el.findall("dbo.Document"):
                ryear = clean_text(doc_el.attrib.get("ReportingYear"))
                begin_d = clean_text(doc_el.attrib.get("BeginTravelDate"))
                end_d = clean_text(doc_el.attrib.get("EndTravelDate"))
                rec_d = clean_text(doc_el.attrib.get("DateReceived"))
                doc_sponsor = clean_text(
                    doc_el.attrib.get("SponsorName") or doc_el.attrib.get("Sponsor")
                )
                dest = clean_text(doc_el.attrib.get("Destination"))
                for rep_el in doc_el.findall("dbo.Reports"):
                    sponsor = clean_text(
                        rep_el.attrib.get("SponsorName")
                        or rep_el.attrib.get("Sponsor")
                        or doc_sponsor
                    )
                    records.append({
                        "document_id": clean_text(rep_el.attrib.get("DocURL") or doc_el.attrib.get("DocumentID")),
                        "doc_url": clean_text(rep_el.attrib.get("DocURL")),
                        "reporting_year": int(ryear) if ryear.isdigit() else None,
                        "begin_travel_date": begin_d,
                        "end_travel_date": end_d,
                        "date_received": rec_d,
                        "report_title": clean_text(rep_el.attrib.get("ReportTitle")),
                        "office_name": office_name,
                        "sponsor_name": sponsor,
                        "destination": dest,
                        "bioguide_id": None,
                    })
    return records


@dataclass(frozen=True, slots=True)
class StateLobbyingAndTravelConnector:
    """Declarative Wave C connector for 6-state lobbying disclosures & Senate privately sponsored travel."""

    name: str = "state_lobbying_and_travel"
    version: str = "wavec.1.0"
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
                "Bridges 6-state public lobbying disclosures into OpenStates (ocd_person/ocd_organization) "
                "and state_charters without bare-name dual-employment merges or synthetic bill orgs; emits "
                "Senate privately sponsored official travel strictly to Senate-only bioguides or us-senate "
                "without minting junior staffers; refuses all 52 U.S.C., 5 U.S.C., and personal PII fields."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-state-lobbying-travel",
            review_doc_path="evaluation/visual-reviews/wavec-state-lobbying-travel.md",
            original_path="raw/senate-travel/giftruledata.zip",
            original_sha256="edff153e26ed2f57b783492884214eb97bfbdcd75e1427f82168e21c758e6000",
            locator_or_page="giftrule.xml#GiftRule/dbo.filer;7BjNuKvaSUiUS5IUnAYCKw.pdf#p1-p2;state_lobbying:WA,CO,MN,TX,CA,NY",
            viewed_image_path="artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-state-lobbying-travel-sample.png",
            sample_limits="Full XML audit of live Senate giftruledata.zip (2,000 docs) + visual inspection of 2-page Member RE-3 PDF 7BjNuKvaSUiUS5IUnAYCKw.pdf + reused Frontier 1 raw visual reviews across 6 states (WA, CO, MN, TX, CA, NY); documented giftrule.xml sponsor-in-PDF structural gap and extended Senator OfficeName middle-name matching.",
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#wavec-state-lobbying-travel"
    identifier_systems: tuple[str, ...] = (
        "state_lobbying_firm",
        "state_lobbying_client",
        "state_lobbyist",
        "state_charter",
        "ocd_person",
        "ocd_organization",
        "bioguide",
        "congressional_institution",
        "sam",
        "sec",
        "ipeds_unitid",
        "ror",
    )
    relationship_types: tuple[str, ...] = (
        "state_lobbies_for",
        "state_lobbyist_at",
        "state_lobbied_bill",
        "state_official_dual_employment",
        "sponsored_official_travel",
    )
    asserters: tuple[str, ...] = (
        ASSERTER_STATE_LOBBYING,
        ASSERTER_SENATE_TRAVEL,
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "StateLobbyingAndTravelConnector requires 'state_lobbying*' and/or 'senate_travel*'"
            )

        for pin_key, pin in ctx.input_pins.items():
            assert_statutory_walls_on_pin(
                pin_key,
                pin,
                connector_name=self.name,
                allowed_pin_keys=ALLOWED_STATE_LOBBYING_TRAVEL_PINS,
                allowed_pin_prefixes=ALLOWED_STATE_LOBBYING_TRAVEL_PREFIXES,
            )

        state_pins: list[ConnectorInputPin] = []
        if "state_lobbying" in ctx.input_pins:
            state_pins.append(ctx.input_pins["state_lobbying"])
        for k in sorted(ctx.input_pins):
            if k.startswith("state_lobbying:"):
                state_pins.append(ctx.input_pins[k])
        travel_pq_pin = ctx.input_pins.get("senate_travel")
        travel_xml_pin = ctx.input_pins.get("senate_travel_xml")

        used_pins: list[ConnectorInputPin] = []
        for pin in (*state_pins, travel_pq_pin, travel_xml_pin):
            if pin is not None:
                assert_local_file_pin(pin, connector_name=self.name)
                verify_input_pin(pin)
                used_pins.append(pin)

        base_tables_dict = dict(ctx.base_tables)
        by_ein, by_name_state, _ = probe_base_orgs(ctx.base_tables)
        base_charters = probe_base_system_ids(
            ctx.base_tables, entity_kind="organization", source_systems=("state_charter",)
        )
        base_ocd_by_id, base_ocd_by_name_state = _probe_base_openstates_people(base_tables_dict)
        base_state_leg = _probe_base_state_legislatures(base_tables_dict)
        base_senators_by_name, verified_senator_bioguides = _probe_base_senators(base_tables_dict)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        entity_obs_by_key: dict[str, dict[str, Any]] = {}
        rel_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_dual_holds: set[str] = set()

        # Cross-pin exact PK accumulators (P1-3!)
        lobbies_for_pk: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
        lobbyist_at_pk: dict[tuple[str, str, str, date], dict[str, Any]] = {}
        bill_pk: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
        dual_pk: dict[tuple[str, str, str, date], dict[str, Any]] = {}
        trav_pk: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}

        def _anchor_state_org(
            kind_prefix: str,
            anchor_sys: str,
            role_kind: str,
            state_code: str,
            native_id: str,
            org_name: str,
            charter_id: str | None,
            source_sha256: str,
            ev_locator: str,
        ) -> tuple[str, str]:
            # P0-3: Check hit[1] in ALLOWED_STATE_ORG_SPINE_SYSTEMS!
            if charter_id and ("state_charter", charter_id) in base_charters:
                hit = base_charters[("state_charter", charter_id)]
                if hit[1] in ALLOWED_STATE_ORG_SPINE_SYSTEMS:
                    return hit[1], hit[2]
            matched = match_corroborated_org(
                org_name,
                allowed_systems=ALLOWED_STATE_ORG_SPINE_SYSTEMS,
                state=state_code,
                by_ein=by_ein,
                by_name_state=by_name_state,
            )
            if matched is not None:
                return matched[0], matched[1]

            st_low = state_code.lower()
            ident_part = _slug_id(native_id) if native_id else _slug_id(normalize_name(org_name))
            anchor_id = f"{kind_prefix}:{st_low}:{ident_part}"
            if anchor_id not in entity_obs_by_key:
                entity_obs_by_key[anchor_id] = {
                    "obs_key": anchor_id,
                    "entity_kind": "organization",
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "canonical_name": org_name,
                    "normalized_name": normalize_name(org_name) or ident_part,
                    "role_or_kind": role_kind,
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": state_code,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": source_sha256,
                    "evidence_locator": ev_locator,
                }
            return anchor_sys, anchor_id

        con = open_duckdb(ctx.scratch_dir)
        try:
            # 1. Frontier 1 State Lobbying Parquets (CA, TX, NY, FL, WA, IL, ...)
            for p_idx, spin in enumerate(state_pins):
                vname = f"state_lob_{p_idx}"
                cols = register_parquet_literal(con, vname, Path(spin.path))
                assert_no_forbidden_columns(
                    cols,
                    connector_name=self.name,
                    view_name=vname,
                    extra_forbidden_cols=_FORBIDDEN_PERSONAL_PII_COLS,
                )

                def _col_or_null(*candidates: str) -> str:
                    for c in candidates:
                        if c in cols:
                            return c
                    return "NULL"

                rows = con.execute(
                    f"""
                    SELECT {_col_or_null('record_id', 'filing_id')},
                           {_col_or_null('state_code', 'state')},
                           {_col_or_null('filing_year', 'session_year', 'year')},
                           {_col_or_null('period_start', 'effective_date')},
                           {_col_or_null('period_end', 'termination_date')},
                           {_col_or_null('lobbyist_id')},
                           {_col_or_null('lobbyist_name')},
                           {_col_or_null('firm_id', 'employer_or_firm_id', 'registrant_id')},
                           {_col_or_null('firm_name', 'registrant_name')},
                           {_col_or_null('client_id')},
                           {_col_or_null('client_name')},
                           {_col_or_null('bill_id', 'bill_number')},
                           {_col_or_null('position', 'bill_position')},
                           {_col_or_null('compensation_usd', 'amount_usd')},
                           {_col_or_null('openstates_person_id', 'ocd_person_id')},
                           {_col_or_null('official_dual_role', 'public_office_held')},
                           {_col_or_null('firm_state_charter_id')},
                           {_col_or_null('client_state_charter_id', 'state_charter_id')}
                    FROM {vname}
                    """
                ).fetchall()

                for (
                    rec_id_raw,
                    st_raw,
                    fy_raw,
                    pstart_raw,
                    pend_raw,
                    lob_id_raw,
                    lob_nm_raw,
                    firm_id_raw,
                    firm_nm_raw,
                    cli_id_raw,
                    cli_nm_raw,
                    bill_raw,
                    pos_raw,
                    comp_raw,
                    ocd_pid_raw,
                    dual_role_raw,
                    firm_charter_raw,
                    cli_charter_raw,
                ) in rows:
                    st = clean_text(st_raw).upper()
                    if not _STATE_RE.fullmatch(st):
                        continue
                    pstart = parse_date(pstart_raw)
                    pend = parse_date(pend_raw)
                    fy = int(fy_raw) if fy_raw is not None else (pstart.year if pstart else ctx.as_of.year)
                    v_from = pstart or date(fy, 1, 1)
                    v_through = pend or date(fy, 12, 31)
                    v_from, v_through = clamp_date_range(v_from, v_through)

                    rec_id = clean_text(rec_id_raw) or f"{st}:{fy}"
                    ev_base = (
                        f"spicy-regs:state_lobbying@sha256:{spin.sha256}"
                        f"#{compact_json({'record_id': rec_id, 'state_code': st, 'year': fy})}"
                    )

                    firm_nm = clean_text(firm_nm_raw)
                    cli_nm = clean_text(cli_nm_raw)
                    firm_anchor: tuple[str, str] | None = None
                    cli_anchor: tuple[str, str] | None = None

                    if firm_nm and not is_natural_person_or_placeholder_org(firm_nm):
                        firm_anchor = _anchor_state_org(
                            "slob-firm",
                            "state_lobbying_firm",
                            "state_lobbying_firm",
                            st,
                            clean_text(firm_id_raw),
                            firm_nm,
                            clean_text(firm_charter_raw) or None,
                            spin.sha256,
                            ev_base,
                        )
                    if cli_nm and not is_natural_person_or_placeholder_org(cli_nm):
                        cli_anchor = _anchor_state_org(
                            "slob-client",
                            "state_lobbying_client",
                            "state_lobbying_client",
                            st,
                            clean_text(cli_id_raw),
                            cli_nm,
                            clean_text(cli_charter_raw) or None,
                            spin.sha256,
                            ev_base,
                        )

                    comp_usd = _to_decimal(comp_raw)

                    # (a) state_lobbies_for: firm -> client (P1-7 self-loop guard + P1-3 exact PK)
                    if firm_anchor is not None and cli_anchor is not None and firm_anchor != cli_anchor:
                        lkey = (firm_anchor[0], firm_anchor[1], cli_anchor[0], cli_anchor[1], v_from)
                        cur = lobbies_for_pk.get(lkey)
                        if cur is None:
                            lobbies_for_pk[lkey] = {
                                "state": st,
                                "fy": fy,
                                "v_through": v_through,
                                "comp_usd": comp_usd,
                                "count": 1,
                                "primary_rec": rec_id,
                                "sha256": spin.sha256,
                            }
                        else:
                            cur["comp_usd"] += comp_usd
                            cur["count"] += 1
                            if v_through > cur["v_through"]:
                                cur["v_through"] = v_through
                            if rec_id < cur["primary_rec"]:
                                cur["primary_rec"] = rec_id
                                cur["sha256"] = spin.sha256

                    # (b) state_lobbyist_at: P1-6 scrub & validate lob_nm before minting state_lobbyist!
                    lob_id_clean = clean_text(lob_id_raw)
                    lob_nm = clean_text(lob_nm_raw)
                    target_org = firm_anchor or cli_anchor
                    if lob_id_clean and _is_valid_lobbyist_person_name(lob_nm) and target_org is not None:
                        slob_id = f"slob-person:{st.lower()}:{_slug_id(lob_id_clean)}"
                        if slob_id not in entity_obs_by_key:
                            entity_obs_by_key[slob_id] = {
                                "obs_key": slob_id,
                                "entity_kind": "person",
                                "anchor_system": "state_lobbyist",
                                "anchor_identifier": slob_id,
                                "canonical_name": lob_nm,
                                "normalized_name": normalize_name(lob_nm) or _slug_id(lob_id_clean),
                                "role_or_kind": "lobbyist",
                                "parent_anchor_system": None,
                                "parent_anchor_identifier": None,
                                "state": st,
                                "country": "US",
                                "birth_year": None,
                                "status": "active",
                                "audience": "publishable",
                                "mint_tier": "tier2_ref",
                                "source_sha256": spin.sha256,
                                "evidence_locator": ev_base,
                            }
                        lakey = (slob_id, target_org[0], target_org[1], v_from)
                        lacur = lobbyist_at_pk.get(lakey)
                        if lacur is None:
                            lobbyist_at_pk[lakey] = {
                                "state": st,
                                "fy": fy,
                                "v_through": v_through,
                                "count": 1,
                                "primary_rec": rec_id,
                                "sha256": spin.sha256,
                            }
                        else:
                            lacur["count"] += 1
                            if v_through > lacur["v_through"]:
                                lacur["v_through"] = v_through
                            if rec_id < lacur["primary_rec"]:
                                lacur["primary_rec"] = rec_id
                                lacur["sha256"] = spin.sha256

                    # (c) state_lobbied_bill: P2-1 do NOT mint bills as organizations!
                    # Target corroborated OpenStates state legislature (`ocd_organization`) or `org_mention`
                    # and carry exact bill_id(s) + positions in role_detail and evidence_locator!
                    bill_num = clean_text(bill_raw)
                    bill_actor = cli_anchor or firm_anchor
                    if bill_num and bill_actor is not None:
                        if st in base_state_leg:
                            leg_sys = "ocd_organization"
                            leg_id = base_state_leg[st]
                            leg_mention: str | None = None
                            leg_basis = "publisher_stated"
                        else:
                            leg_sys = "org_mention"
                            leg_label = f"{st} State Legislature"
                            leg_id = mention_identifier("state-legislature", normalize_name(leg_label))
                            leg_mention = leg_label
                            leg_basis = "publisher_stated_name_endpoint"
                        if bill_actor != (leg_sys, leg_id):
                            pos = clean_text(pos_raw).lower()
                            bkey = (bill_actor[0], bill_actor[1], leg_sys, leg_id, v_from)
                            bcur = bill_pk.get(bkey)
                            if bcur is None:
                                bill_pk[bkey] = {
                                    "state": st,
                                    "fy": fy,
                                    "leg_mention": leg_mention,
                                    "leg_basis": leg_basis,
                                    "bills": {bill_num},
                                    "positions": {pos} if pos else set(),
                                    "v_through": v_through,
                                    "count": 1,
                                    "primary_rec": rec_id,
                                    "sha256": spin.sha256,
                                }
                            else:
                                bcur["count"] += 1
                                bcur["bills"].add(bill_num)
                                if pos:
                                    bcur["positions"].add(pos)
                                if v_through > bcur["v_through"]:
                                    bcur["v_through"] = v_through
                                if rec_id < bcur["primary_rec"]:
                                    bcur["primary_rec"] = rec_id
                                    bcur["sha256"] = spin.sha256

                    # (d) state_official_dual_employment: P1-6 fail-closed explicit_ocd in base_ocd_by_id!
                    dual_role = clean_text(dual_role_raw)
                    explicit_ocd = clean_text(ocd_pid_raw)
                    if (dual_role or explicit_ocd) and target_org is not None:
                        resolved_ocd: str | None = None
                        if explicit_ocd and _OCD_PERSON_RE.fullmatch(explicit_ocd):
                            # P1-6: STRICT fail-closed check against non-judicial OpenStates base people!
                            if explicit_ocd in base_ocd_by_id:
                                resolved_ocd = explicit_ocd
                        elif lob_nm:
                            norm_l = normalize_name(lob_nm)
                            hits = base_ocd_by_name_state.get((norm_l, st), [])
                            if len(hits) == 1:
                                resolved_ocd = hits[0]
                            elif len(hits) > 1:
                                hkey = f"{st}:{norm_l}"
                                if hkey not in seen_dual_holds:
                                    seen_dual_holds.add(hkey)
                                    handle = mention_identifier("state-dual-emp", hkey)
                                    jq_rows.append({
                                        "record_kind": "review_queue",
                                        "entity_kind": "person",
                                        "left_source_system": "person_mention",
                                        "left_source_identifier": handle,
                                        "right_source_system": None,
                                        "right_source_identifier": None,
                                        "verdict_or_proposed": "positive",
                                        "evidence_grade": None,
                                        "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                                        "actor": STATE_LOBBYING_TRAVEL_ACTOR,
                                        "created_at": now_utc,
                                        "retracted_at": None,
                                        "rationale_or_detail": f"Ambiguous state official dual-employment match in {st} ({len(hits)} OpenStates candidates)",
                                        "audience": "internal_evidence_only",
                                        "category": "state-dual-employment-ambiguous",
                                        "reason": "Ambiguous multi-candidate OpenStates namesake held out of state_official_dual_employment",
                                        "locator": ev_base,
                                        "disposition": "held",
                                        "ruling": RULING_DUAL_EMP_AMBIGUOUS,
                                        "source_sha256": spin.sha256,
                                    })
                        if resolved_ocd is not None:
                            dkey = (resolved_ocd, target_org[0], target_org[1], v_from)
                            dcur = dual_pk.get(dkey)
                            if dcur is None:
                                dual_pk[dkey] = {
                                    "state": st,
                                    "fy": fy,
                                    "role": dual_role or "state_official",
                                    "v_through": v_through,
                                    "count": 1,
                                    "primary_rec": rec_id,
                                    "sha256": spin.sha256,
                                }
                            else:
                                dcur["count"] += 1
                                if v_through > dcur["v_through"]:
                                    dcur["v_through"] = v_through
                                if rec_id < dcur["primary_rec"]:
                                    dcur["primary_rec"] = rec_id
                                    dcur["sha256"] = spin.sha256

            # 2. Senate Privately Sponsored Travel -> sponsored_official_travel
            travel_records_by_pin: list[tuple[ConnectorInputPin, list[dict[str, Any]]]] = []
            if travel_pq_pin is not None:
                tcols = register_parquet_literal(con, "sen_travel", Path(travel_pq_pin.path))
                assert_no_forbidden_columns(
                    tcols,
                    connector_name=self.name,
                    view_name="sen_travel",
                    extra_forbidden_cols=_FORBIDDEN_PERSONAL_PII_COLS,
                )

                def _tcol(*candidates: str) -> str:
                    for c in candidates:
                        if c in tcols:
                            return c
                    return "NULL"

                trows = con.execute(
                    f"""
                    SELECT {_tcol('document_id', 'doc_url')},
                           {_tcol('doc_url')},
                           {_tcol('reporting_year')},
                           {_tcol('begin_travel_date')},
                           {_tcol('end_travel_date')},
                           {_tcol('date_received')},
                           {_tcol('report_title')},
                           {_tcol('office_name')},
                           {_tcol('sponsor_name', 'sponsor')},
                           {_tcol('sponsor_state')},
                           {_tcol('destination')},
                           {_tcol('bioguide_id')}
                    FROM sen_travel
                    """
                ).fetchall()
                travel_records_by_pin.append((
                    travel_pq_pin,
                    [
                        {
                            "document_id": clean_text(r[0]),
                            "doc_url": clean_text(r[1]),
                            "reporting_year": int(r[2]) if r[2] is not None else None,
                            "begin_travel_date": r[3],
                            "end_travel_date": r[4],
                            "date_received": r[5],
                            "report_title": clean_text(r[6]),
                            "office_name": clean_text(r[7]),
                            "sponsor_name": clean_text(r[8]),
                            "sponsor_state": clean_text(r[9]).upper() or None,
                            "destination": clean_text(r[10]),
                            "bioguide_id": clean_text(r[11]).upper() or None,
                        }
                        for r in trows
                    ],
                ))

            if travel_xml_pin is not None:
                travel_records_by_pin.append(
                    (travel_xml_pin, _parse_senate_travel_xml_or_zip(Path(travel_xml_pin.path)))
                )

            for tpin, trecs in travel_records_by_pin:
                for rec in trecs:
                    sponsor = clean_text(rec.get("sponsor_name"))
                    if not sponsor or is_natural_person_or_placeholder_org(sponsor):
                        continue
                    matched_spon = match_corroborated_org(
                        sponsor,
                        allowed_systems=ALLOWED_TRAVEL_SPONSOR_SPINE_SYSTEMS,
                        state=rec.get("sponsor_state"),
                        by_ein=by_ein,
                        by_name_state=by_name_state,
                    )
                    if matched_spon is None and not has_corporate_or_institutional_marker(sponsor):
                        continue
                    if matched_spon is not None:
                        subj_sys, subj_id, subj_mention, basis = (
                            matched_spon[0], matched_spon[1], None, "publisher_stated"
                        )
                    else:
                        subj_sys = "org_mention"
                        subj_id = mention_identifier("senate-travel-sponsor", normalize_name(sponsor))
                        subj_mention = sponsor
                        basis = "publisher_stated_name_endpoint"

                    # P1-6: Match strictly to Senate-only bioguides; NEVER match House Reps or judges!
                    bio_explicit = clean_text(rec.get("bioguide_id")).upper()
                    office_name = clean_text(rec.get("office_name"))
                    obj_kind = "organization"
                    obj_sys = "congressional_institution"
                    obj_id = "us-senate"
                    if (
                        bio_explicit
                        and _BIOGUIDE_RE.fullmatch(bio_explicit)
                        and bio_explicit in verified_senator_bioguides
                    ):
                        obj_kind, obj_sys, obj_id = "person", "bioguide", bio_explicit
                    elif office_name:
                        norm_off = normalize_name(office_name)
                        bio_hits = base_senators_by_name.get(norm_off, [])
                        if len(bio_hits) == 1:
                            obj_kind, obj_sys, obj_id = "person", "bioguide", bio_hits[0]

                    bdate = parse_date(rec.get("begin_travel_date"))
                    edate = parse_date(rec.get("end_travel_date"))
                    rdate = parse_date(rec.get("date_received"))
                    ryear = rec.get("reporting_year")
                    v_from = bdate or rdate or (date(int(ryear), 1, 1) if ryear else ctx.as_of)
                    v_through = edate or v_from
                    v_from, v_through = clamp_date_range(v_from, v_through)

                    doc_ref = clean_text(rec.get("doc_url") or rec.get("document_id")) or v_from.isoformat()
                    rtitle = clean_text(rec.get("report_title")) or "Reimbursed Travel"
                    tkey = (subj_sys, subj_id, obj_sys, obj_id, v_from)
                    cur = trav_pk.get(tkey)
                    if cur is None:
                        trav_pk[tkey] = {
                            "subj_mention": subj_mention,
                            "basis": basis,
                            "obj_kind": obj_kind,
                            "v_through": v_through,
                            "count": 1,
                            "primary_doc": doc_ref,
                            "report_title": rtitle,
                            "office_name": office_name,
                            "destination": clean_text(rec.get("destination")),
                            "sha256": tpin.sha256,
                        }
                    else:
                        cur["count"] += 1
                        if v_through > cur["v_through"]:
                            cur["v_through"] = v_through
                        if doc_ref < cur["primary_doc"]:
                            cur["primary_doc"] = doc_ref
                            cur["sha256"] = tpin.sha256
        finally:
            con.close()

        # Emit deduplicated cross-pin edges
        for (fsys, fid, csys, cid, v_from), rec in sorted(lobbies_for_pk.items()):
            ev_loc = (
                f"spicy-regs:state_lobbying@sha256:{rec['sha256']}"
                f"#{compact_json({'record_id': rec['primary_rec'], 'state_code': rec['state'], 'year': rec['fy']})}"
            )
            detail = f"state={rec['state']};year={rec['fy']};filings={rec['count']}" + (
                f";compensation_usd={rec['comp_usd']:.2f}" if rec["comp_usd"] > 0 else ""
            )
            rel_rows.append({
                "relationship_type": "state_lobbies_for",
                "subject_kind": "organization",
                "subject_system": fsys,
                "subject_identifier": fid,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": csys,
                "object_identifier": cid,
                "object_mention_text": None,
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "filing_period",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": detail,
                "asserted_by": ASSERTER_STATE_LOBBYING,
                "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for (slob_id, osys, oid, v_from), rec in sorted(lobbyist_at_pk.items()):
            ev_loc = (
                f"spicy-regs:state_lobbying@sha256:{rec['sha256']}"
                f"#{compact_json({'record_id': rec['primary_rec'], 'state_code': rec['state'], 'year': rec['fy']})}"
            )
            rel_rows.append({
                "relationship_type": "state_lobbyist_at",
                "subject_kind": "person",
                "subject_system": "state_lobbyist",
                "subject_identifier": slob_id,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": osys,
                "object_identifier": oid,
                "object_mention_text": None,
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "filing_period",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": f"state={rec['state']};year={rec['fy']};filings={rec['count']}",
                "asserted_by": ASSERTER_STATE_LOBBYING,
                "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for (asys, aid, leg_sys, leg_id, v_from), rec in sorted(bill_pk.items()):
            bills_sorted = sorted(rec["bills"])
            pos_str = ",".join(sorted(rec["positions"])[:4])
            ev_loc = (
                f"spicy-regs:state_lobbying@sha256:{rec['sha256']}"
                f"#{compact_json({'bills': bills_sorted[:8], 'record_id': rec['primary_rec'], 'state_code': rec['state'], 'year': rec['fy']})}"
            )
            detail = f"state={rec['state']};bills={','.join(bills_sorted[:8])};year={rec['fy']}" + (
                f";positions={pos_str}" if pos_str else ""
            )
            rel_rows.append({
                "relationship_type": "state_lobbied_bill",
                "subject_kind": "organization",
                "subject_system": asys,
                "subject_identifier": aid,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": leg_sys,
                "object_identifier": leg_id,
                "object_mention_text": rec["leg_mention"],
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "filing_period",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": detail,
                "asserted_by": ASSERTER_STATE_LOBBYING,
                "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": rec["leg_basis"],
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for (ocd_id, osys, oid, v_from), rec in sorted(dual_pk.items()):
            ev_loc = (
                f"spicy-regs:state_lobbying@sha256:{rec['sha256']}"
                f"#{compact_json({'ocd_person': ocd_id, 'record_id': rec['primary_rec'], 'state_code': rec['state'], 'year': rec['fy']})}"
            )
            rel_rows.append({
                "relationship_type": "state_official_dual_employment",
                "subject_kind": "person",
                "subject_system": "ocd_person",
                "subject_identifier": ocd_id,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": osys,
                "object_identifier": oid,
                "object_mention_text": None,
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "filing_period",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": f"state={rec['state']};dual_role={rec['role'][:80]};year={rec['fy']}",
                "asserted_by": ASSERTER_STATE_LOBBYING,
                "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for (subj_sys, subj_id, obj_sys, obj_id, v_from), rec in sorted(trav_pk.items()):
            ev_loc = (
                f"spicy-regs:senate_travel@sha256:{rec['sha256']}"
                f"#{compact_json({'begin_travel_date': v_from.isoformat(), 'doc_ref': rec['primary_doc'], 'report_title': rec['report_title']})}"
            )
            detail_parts = [f"report_title={rec['report_title']}"]
            if rec["office_name"] and obj_sys == "congressional_institution":
                detail_parts.append(f"office={rec['office_name'][:60]}")
            if rec["destination"]:
                detail_parts.append(f"destination={rec['destination'][:60]}")
            rel_rows.append({
                "relationship_type": "sponsored_official_travel",
                "subject_kind": "organization",
                "subject_system": subj_sys,
                "subject_identifier": subj_id,
                "subject_mention_text": rec["subj_mention"],
                "object_kind": rec["obj_kind"],
                "object_system": obj_sys,
                "object_identifier": obj_id,
                "object_mention_text": None,
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "stated",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": ";".join(detail_parts),
                "asserted_by": ASSERTER_SENATE_TRAVEL,
                "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": rec["basis"],
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for row in rel_rows:
            if row["subject_system"] == "person_mention" or row["object_system"] == "person_mention":
                raise StatutoryWallViolationError(
                    "StateLobbyingAndTravelConnector privacy wall violation: person_mention emitted on rel_claim"
                )
        entity_obs_rows = [entity_obs_by_key[k] for k in sorted(entity_obs_by_key)]
        assert_no_judicial_pii_in_rows(entity_obs_rows, connector_name=self.name)
        assert_no_judicial_pii_in_rows(rel_rows, connector_name=self.name)

        rel_rows.sort(
            key=lambda r: (
                r["relationship_type"],
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["asserted_by"],
                r["valid_from"],
            )
        )
        return build_validated_output(
            connector_name=self.name,
            entity_obs_rows=entity_obs_rows,
            rel_claim_rows=rel_rows,
            judgement_or_queue_rows=jq_rows,
            source_pins=used_pins,
        )


__all__ = [
    "ALLOWED_STATE_LOBBYING_TRAVEL_PINS",
    "ALLOWED_STATE_ORG_SPINE_SYSTEMS",
    "ALLOWED_TRAVEL_SPONSOR_SPINE_SYSTEMS",
    "ASSERTER_SENATE_TRAVEL",
    "ASSERTER_STATE_LOBBYING",
    "STATE_LOBBYING_TRAVEL_ACTOR",
    "STATE_LOBBYING_TRAVEL_METHOD_VERSION",
    "StateLobbyingAndTravelConnector",
]
