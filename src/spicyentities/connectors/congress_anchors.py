"""Congressional institutional anchors connector (Wave 2A).

Anchors bicameral United States legislative institutions lacking Federal Register
agency slugs under the closed three-value ``congressional_institution`` vocabulary
(``us-congress``, ``us-senate``, ``us-house-of-representatives``) and resolves
validated Senate LDA covered-office mentions:

- ``lda-covered-office:b96bb61f9d0aa9ae`` -> ``congressional_institution:us-senate`` (+2,756 edges)
- ``lda-covered-office:6ae0ba3483948b30`` -> ``congressional_institution:us-congress`` (+1,737 edges)
- ``lda-covered-office:61765035803f3938`` -> ``courtlistener_court:scotus`` (+1 edge)

Permanently excludes and assert-guards all five generic catch-all bucket mentions
(including ``lda-covered-office:4d30c6073cfbff13``, which collides by name with
FEC PAC ``C00084749``), routing them strictly to negative/held exclusion records
and NEVER minting or positively linking them.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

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
from spicyentities.names import normalize_name

CONGRESS_ANCHORS_METHOD_VERSION = "congress-anchors@v1"
CONGRESS_ANCHORS_ACTOR = "connector:congress-anchors"
CONGRESSIONAL_INSTITUTION_PATTERN = re.compile(r"^(?:us-congress|us-senate|us-house-of-representatives)$")
DUCKDB_LIMITS_SQL = (
    "SET memory_limit = '2GB'; "
    "SET threads = 3; "
    "SET preserve_insertion_order = false; "
    "SET TimeZone = 'UTC';"
)

# Canonical mention keys verified in LDA-LOBBYISTS/out/former_official_mentions.parquet.
SENATE_MENTION_ID = "lda-covered-office:b96bb61f9d0aa9ae"
CONGRESS_MENTION_ID = "lda-covered-office:6ae0ba3483948b30"
SCOTUS_MENTION_ID = "lda-covered-office:61765035803f3938"

# Exact five permanently excluded catch-all buckets (NEVER mint, NEVER positively link!).
EXCLUDED_CONGRESS_CATCHALL_MENTIONS: Mapping[str, str] = {
    "lda-covered-office:51bd0c34fab2999c": "United States House Committee",
    "lda-covered-office:8148af07d183d05c": "United States Senate Committee",
    "lda-covered-office:4d30c6073cfbff13": "United States Congressional Committee",
    "lda-covered-office:67ed3cdbe0b8005f": "United States Executive Branch",
    "lda-covered-office:e593ebddb2dcfdbb": "United States Federal Judiciary",
}
CATCHALL_PAC_COLLISION_MENTION_ID = "lda-covered-office:4d30c6073cfbff13"
CATCHALL_PAC_COLLISION_COMMITTEE_ID = "C00084749"

CATCHALL_REVIEW_CATEGORY = "congress-catchall-excluded"
CATCHALL_REVIEW_RULING = "congress-catchall-excluded"

# Verified SHA-256 of LDA-LOBBYISTS/out/former_official_mentions.parquet (bundles/phase2.pin.json).
DEFAULT_FORMER_OFFICIAL_MENTIONS_SHA256 = (
    "7d6880e3910a43e2537603c58037bb9568bd956e7a1436dcf7e9b010fd77448b"
)

# Institutional anchor definitions.
CONGRESS_ANCHOR_ID = "us-congress"
SENATE_ANCHOR_ID = "us-senate"
HOUSE_ANCHOR_ID = "us-house-of-representatives"
HOUSE_FEDERAL_AGENCY_SLUG = "u-s-house-of-representatives"
SCOTUS_COURTLISTENER_ID = "scotus"

LCNAF_US_CONGRESS = "n79006865"
LCNAF_US_SENATE = "n79022861"

# Target mention -> (target_system, target_identifier, canonical_label) mappings.
ADMITTED_MENTION_RESOLUTIONS: Mapping[str, tuple[str, str, str]] = {
    SENATE_MENTION_ID: ("congressional_institution", SENATE_ANCHOR_ID, "United States Senate"),
    CONGRESS_MENTION_ID: ("congressional_institution", CONGRESS_ANCHOR_ID, "United States Congress"),
    SCOTUS_MENTION_ID: ("courtlistener_court", SCOTUS_COURTLISTENER_ID, "Supreme Court of the United States"),
}


def _default_attestation() -> StatutoryWallAttestation:
    return StatutoryWallAttestation(
        excludes_52_usc_30111_a_4=True,
        excludes_5_usc_13107=True,
        excludes_daniel_anderl_pii=True,
        ein_never_merge_key=True,
        private_individuals_internal=True,
        notes=(
            "Constitutional legislative institutional anchors (Congress, Senate, House) and "
            "verified SCOTUS/covered-office mention resolutions; zero donor, disclosure, or "
            "judicial personal PII; all 5 generic catch-all buckets permanently excluded."
        ),
    )


def _default_visual_review() -> RawVisualReviewRef:
    return RawVisualReviewRef(
        ticket_id="ss-uwj0",
        review_doc_path="acquisitions/GOV-B/VISUAL-REVIEW.md",
        original_path="acquisitions/LDA-LOBBYISTS/out/former_official_mentions.parquet",
        original_sha256=DEFAULT_FORMER_OFFICIAL_MENTIONS_SHA256,
        locator_or_page="former_official_mentions.parquet rows 1-8 (us-senate, us-congress, scotus, 5 excluded buckets)",
        viewed_image_path="acquisitions/LDA-LOBBYISTS/RECEIPTS.json",
        sample_limits=(
            "Exhaustive 8-row audit of LDA covered-office org_mention buckets from "
            "lobbying_activity_lobbyists.parquet; 3 institutional resolutions admitted, "
            "5 generic catch-all buckets permanently excluded."
        ),
        disposition="valid",
    )


def _register_parquet_safe(con: duckdb.DuckDBPyConnection, view_name: str, path: Path) -> None:
    """Register a Parquet file without triggering DuckDB glob expansion on metacharacters."""
    raw = str(path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _canonical_pair(
    left: tuple[str, str],
    right: tuple[str, str],
) -> tuple[str, str, str, str]:
    (ls, li), (rs, ri) = sorted((left, right))
    return ls, li, rs, ri


def _probe_base_identifiers(
    base_tables: Mapping[str, Path],
    targets: tuple[tuple[str, str], ...],
) -> tuple[bool, set[tuple[str, str]]]:
    """Return ``(has_base_index, present_org_identifiers)`` for the requested ``(system, id)`` pairs."""
    ids_path = base_tables.get("linked/entity-identifiers")
    if ids_path is None or not Path(ids_path).is_file():
        return False, set()
    con = duckdb.connect(":memory:", config={"threads": 3})
    try:
        con.execute(DUCKDB_LIMITS_SQL)
        _register_parquet_safe(con, "base_ids", Path(ids_path))
        con.register(
            "wanted",
            pa.table({
                "source_system": pa.array([s for s, _ in targets], type=pa.string()),
                "source_identifier": pa.array([i for _, i in targets], type=pa.string()),
            }),
        )
        rows = con.execute(
            """
            SELECT DISTINCT b.source_system, b.source_identifier
            FROM base_ids AS b
            JOIN wanted AS w
              ON b.entity_kind = 'organization'
             AND b.source_system = w.source_system
             AND b.source_identifier = w.source_identifier
            """
        ).fetchall()
        return True, {(str(s), str(i)) for s, i in rows}
    finally:
        con.close()


def _read_former_official_mentions(path: Path) -> dict[str, dict[str, Any]]:
    """Read ``former_official_mentions.parquet`` glob-safely via DuckDB and key by ``mention_identifier``."""
    con = duckdb.connect(":memory:", config={"threads": 3})
    try:
        con.execute(DUCKDB_LIMITS_SQL)
        _register_parquet_safe(con, "fom", path)
        cols = {row[0] for row in con.execute("DESCRIBE fom").fetchall()}
        required = {"mention_system", "mention_identifier", "mention_text"}
        if not required.issubset(cols):
            missing = sorted(required - cols)
            raise ValueError(f"former_official_mentions parquet missing required column(s): {missing}")
        edge_col = "CAST(edge_count AS BIGINT)" if "edge_count" in cols else "CAST(0 AS BIGINT)"
        loc_col = "CAST(locator AS VARCHAR)" if "locator" in cols else "''"
        rows = con.execute(
            f"""
            SELECT
                CAST(mention_system AS VARCHAR) AS mention_system,
                CAST(mention_identifier AS VARCHAR) AS mention_identifier,
                CAST(mention_text AS VARCHAR) AS mention_text,
                {edge_col} AS edge_count,
                {loc_col} AS locator
            FROM fom
            WHERE mention_system = 'org_mention'
            ORDER BY mention_identifier
            """
        ).fetchall()
        result: dict[str, dict[str, Any]] = {}
        for msys, mid, mtext, ecnt, mloc in rows:
            result[str(mid)] = {
                "mention_system": str(msys),
                "mention_identifier": str(mid),
                "mention_text": str(mtext),
                "edge_count": int(ecnt) if ecnt is not None else 0,
                "locator": str(mloc or ""),
            }
        return result
    finally:
        con.close()


def assert_no_catchall_congress_links(
    entity_obs: pa.Table,
    id_claim: pa.Table,
    rel_claim: pa.Table,
    judgement_or_queue: pa.Table,
) -> None:
    """Fail-closed guard ensuring NONE of the 5 catch-all buckets are minted or positively linked."""
    excluded_ids = set(EXCLUDED_CONGRESS_CATCHALL_MENTIONS)
    excluded_norm_names = {normalize_name(label) for label in EXCLUDED_CONGRESS_CATCHALL_MENTIONS.values()}

    for row in entity_obs.to_pylist():
        if row["anchor_identifier"] in excluded_ids or row["normalized_name"] in excluded_norm_names:
            raise ValueError(
                f"guard:congress-catchall-excluded violated: catch-all bucket minted in entity_obs: {row}"
            )
        if row["anchor_system"] == "congressional_institution" and not CONGRESSIONAL_INSTITUTION_PATTERN.fullmatch(
            row["anchor_identifier"]
        ):
            raise ValueError(
                f"Invalid congressional_institution anchor_identifier in entity_obs: {row['anchor_identifier']!r}"
            )

    for row in id_claim.to_pylist():
        if row["source_identifier"] in excluded_ids or row["anchor_identifier"] in excluded_ids:
            raise ValueError(
                f"guard:congress-catchall-excluded violated: catch-all bucket present in id_claim: {row}"
            )
        if row["source_system"] == "congressional_institution" and not CONGRESSIONAL_INSTITUTION_PATTERN.fullmatch(
            row["source_identifier"]
        ):
            raise ValueError(
                f"Invalid congressional_institution source_identifier in id_claim: {row['source_identifier']!r}"
            )

    for row in rel_claim.to_pylist():
        if row["subject_identifier"] in excluded_ids or row["object_identifier"] in excluded_ids:
            raise ValueError(
                f"guard:congress-catchall-excluded violated: catch-all bucket present in rel_claim: {row}"
            )

    for row in judgement_or_queue.to_pylist():
        if row["record_kind"] != "judgement":
            continue
        if row["retracted_at"] is not None:
            continue
        left_pair = (row["left_source_system"], row["left_source_identifier"])
        right_pair = (row["right_source_system"], row["right_source_identifier"])
        # Specifically refuse any non-negative link between the Congressional Committee bucket and PAC C00084749.
        touches_pac_collision = (
            ("org_mention", CATCHALL_PAC_COLLISION_MENTION_ID) in (left_pair, right_pair)
            and ("fec_committee", CATCHALL_PAC_COLLISION_COMMITTEE_ID) in (left_pair, right_pair)
        )
        if touches_pac_collision and row["verdict_or_proposed"] != "negative":
            raise ValueError(
                "guard:congress-catchall-excluded violated: non-negative judgement links "
                f"{CATCHALL_PAC_COLLISION_MENTION_ID} with fec_committee:{CATCHALL_PAC_COLLISION_COMMITTEE_ID}"
            )
        touches_excluded = any(
            sys_name == "org_mention" and ident in excluded_ids
            for sys_name, ident in (left_pair, right_pair)
        )
        if touches_excluded and row["verdict_or_proposed"] != "negative":
            raise ValueError(
                f"guard:congress-catchall-excluded violated: non-negative judgement touches excluded mention: {row}"
            )


@dataclass(frozen=True)
class CongressAnchorsConnector:
    """Declarative ``ConnectorSpec`` anchoring U.S. Congress, U.S. Senate, and House secondary IDs."""

    input_pins: Mapping[str, ConnectorInputPin] = field(default_factory=dict)
    name: str = "congress-anchors"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier1_minted"
    statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_default_attestation)
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_default_visual_review)
    lineage_entry_ref: str = "evaluation/lineage.md#congressional-institution-anchors-wave2a"
    identifier_systems: tuple[str, ...] = (
        "congressional_institution",
        "federal_agencies",
        "lcnaf",
        "courtlistener_court",
        "house_committee",
        "bioguide",
        "lda_lobbyist",
        "fec_committee",
    )
    relationship_types: tuple[str, ...] = (
        "former_official_of",
        "committee_member",
    )
    asserters: tuple[str, ...] = (
        "lda:covered-position",
        "congress:committee-assignments",
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        merged_pins = {**self.input_pins, **ctx.input_pins}
        mentions_pin = merged_pins.get("former_official_mentions")
        if mentions_pin is None:
            raise ValueError(
                "CongressAnchorsConnector requires a pinned 'former_official_mentions' ConnectorInputPin"
            )
        actual_sha, _ = verify_input_pin(mentions_pin)
        observed_mentions = _read_former_official_mentions(Path(mentions_pin.path))

        has_base, present_in_base = _probe_base_identifiers(
            ctx.base_tables,
            (
                ("federal_agencies", HOUSE_FEDERAL_AGENCY_SLUG),
                ("courtlistener_court", SCOTUS_COURTLISTENER_ID),
                ("fec_committee", CATCHALL_PAC_COLLISION_COMMITTEE_ID),
                ("congressional_institution", CONGRESS_ANCHOR_ID),
                ("congressional_institution", SENATE_ANCHOR_ID),
            ),
        )
        created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, 0, 0, tzinfo=UTC)

        # 1. Entity observations: U.S. Congress (root) and U.S. Senate (child of Congress).
        # House of Representatives is NEVER duplicated when federal_agencies:u-s-house-of-representatives exists.
        entity_obs_rows: list[dict[str, Any]] = [
            {
                "obs_key": f"congress-inst:{CONGRESS_ANCHOR_ID}",
                "entity_kind": "organization",
                "anchor_system": "congressional_institution",
                "anchor_identifier": CONGRESS_ANCHOR_ID,
                "canonical_name": "United States Congress",
                "normalized_name": normalize_name("United States Congress"),
                "role_or_kind": "legislative_body",
                "parent_anchor_system": None,
                "parent_anchor_identifier": None,
                "state": "DC",
                "country": "US",
                "birth_year": None,
                "status": "active",
                "audience": "publishable",
                "mint_tier": "tier1_minted",
                "source_sha256": actual_sha,
                "evidence_locator": (
                    f"spicy-regs:former_official_mentions@sha256:{actual_sha}#"
                    + json.dumps(
                        {
                            "congressional_institution": CONGRESS_ANCHOR_ID,
                            "lcnaf": LCNAF_US_CONGRESS,
                            "mention": CONGRESS_MENTION_ID,
                        },
                        separators=(",", ":"),
                        sort_keys=True,
                    )
                ),
            },
            {
                "obs_key": f"congress-inst:{SENATE_ANCHOR_ID}",
                "entity_kind": "organization",
                "anchor_system": "congressional_institution",
                "anchor_identifier": SENATE_ANCHOR_ID,
                "canonical_name": "United States Senate",
                "normalized_name": normalize_name("United States Senate"),
                "role_or_kind": "legislative_body",
                "parent_anchor_system": "congressional_institution",
                "parent_anchor_identifier": CONGRESS_ANCHOR_ID,
                "state": "DC",
                "country": "US",
                "birth_year": None,
                "status": "active",
                "audience": "publishable",
                "mint_tier": "tier1_minted",
                "source_sha256": actual_sha,
                "evidence_locator": (
                    f"spicy-regs:former_official_mentions@sha256:{actual_sha}#"
                    + json.dumps(
                        {
                            "congressional_institution": SENATE_ANCHOR_ID,
                            "lcnaf": LCNAF_US_SENATE,
                            "mention": SENATE_MENTION_ID,
                        },
                        separators=(",", ":"),
                        sort_keys=True,
                    )
                ),
            },
        ]

        # 2. Secondary identifier claims (LCNAF authority headings + House secondary ID when base holds House).
        id_claim_rows: list[dict[str, Any]] = [
            {
                "entity_kind": "organization",
                "anchor_system": "congressional_institution",
                "anchor_identifier": CONGRESS_ANCHOR_ID,
                "source_system": "lcnaf",
                "source_identifier": LCNAF_US_CONGRESS,
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
                "evidence_grade": "E4",
                "method_version": CONGRESS_ANCHORS_METHOD_VERSION,
                "source_sha256": actual_sha,
                "evidence_locator": (
                    f"spicy-regs:former_official_mentions@sha256:{actual_sha}#"
                    + json.dumps(
                        {"congressional_institution": CONGRESS_ANCHOR_ID, "lcnaf": LCNAF_US_CONGRESS},
                        separators=(",", ":"),
                        sort_keys=True,
                    )
                ),
            },
            {
                "entity_kind": "organization",
                "anchor_system": "congressional_institution",
                "anchor_identifier": SENATE_ANCHOR_ID,
                "source_system": "lcnaf",
                "source_identifier": LCNAF_US_SENATE,
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
                "evidence_grade": "E4",
                "method_version": CONGRESS_ANCHORS_METHOD_VERSION,
                "source_sha256": actual_sha,
                "evidence_locator": (
                    f"spicy-regs:former_official_mentions@sha256:{actual_sha}#"
                    + json.dumps(
                        {"congressional_institution": SENATE_ANCHOR_ID, "lcnaf": LCNAF_US_SENATE},
                        separators=(",", ":"),
                        sort_keys=True,
                    )
                ),
            },
        ]

        if ("federal_agencies", HOUSE_FEDERAL_AGENCY_SLUG) in present_in_base:
            id_claim_rows.append({
                "entity_kind": "organization",
                "anchor_system": "federal_agencies",
                "anchor_identifier": HOUSE_FEDERAL_AGENCY_SLUG,
                "source_system": "congressional_institution",
                "source_identifier": HOUSE_ANCHOR_ID,
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
                "evidence_grade": "E4",
                "method_version": CONGRESS_ANCHORS_METHOD_VERSION,
                "source_sha256": actual_sha,
                "evidence_locator": (
                    f"spicy-regs:former_official_mentions@sha256:{actual_sha}#"
                    + json.dumps(
                        {
                            "federal_agencies": HOUSE_FEDERAL_AGENCY_SLUG,
                            "congressional_institution": HOUSE_ANCHOR_ID,
                        },
                        separators=(",", ":"),
                        sort_keys=True,
                    )
                ),
            })

        # 3. Short/alias labels (canonical labels come from entity_obs.canonical_name).
        label_claim_rows: list[dict[str, Any]] = [
            {
                "entity_kind": "organization",
                "anchor_system": "congressional_institution",
                "anchor_identifier": CONGRESS_ANCHOR_ID,
                "label_kind": "short",
                "label": "U.S. Congress",
                "tenure": 0,
                "valid_from": None,
                "valid_through": None,
                "source_sha256": actual_sha,
            },
            {
                "entity_kind": "organization",
                "anchor_system": "congressional_institution",
                "anchor_identifier": SENATE_ANCHOR_ID,
                "label_kind": "short",
                "label": "U.S. Senate",
                "tenure": 0,
                "valid_from": None,
                "valid_through": None,
                "source_sha256": actual_sha,
            },
        ]

        # 4. Positive mention-resolution judgements + permanent catch-all exclusions.
        jq_rows: list[dict[str, Any]] = []

        # Emit positive mention resolutions for Senate and Congress (always) and SCOTUS (when indexed or standalone).
        for mention_id, (target_sys, target_id, target_label) in ADMITTED_MENTION_RESOLUTIONS.items():
            if mention_id == SCOTUS_MENTION_ID and has_base and (target_sys, target_id) not in present_in_base:
                continue
            obs_row = observed_mentions.get(mention_id)
            edge_count = obs_row["edge_count"] if obs_row is not None else 0
            ls, li, rs, ri = _canonical_pair((target_sys, target_id), ("org_mention", mention_id))
            jq_rows.append({
                "record_kind": "judgement",
                "entity_kind": "organization",
                "left_source_system": ls,
                "left_source_identifier": li,
                "right_source_system": rs,
                "right_source_identifier": ri,
                "verdict_or_proposed": "positive",
                "evidence_grade": "E4",
                "method_version": CONGRESS_ANCHORS_METHOD_VERSION,
                "actor": CONGRESS_ANCHORS_ACTOR,
                "created_at": created_at,
                "retracted_at": None,
                "rationale_or_detail": (
                    f"Exact constitutional institution resolution of LDA covered-office mention "
                    f"{mention_id} ({target_label}; {edge_count} former_official_of edges) "
                    f"to {target_sys}:{target_id}."
                ),
                # Mention keys are never in entity_identifiers; guard:judgement-audience-within-participants
                # requires mention judgements to carry internal_evidence_only (while still resolving mentions
                # for publishable answers/projected-relationships).
                "audience": "internal_evidence_only",
                "category": None,
                "reason": None,
                "locator": (
                    f"spicy-regs:former_official_mentions@sha256:{actual_sha}#"
                    + json.dumps(
                        {
                            "mention_identifier": mention_id,
                            "target_system": target_sys,
                            "target_identifier": target_id,
                            "edge_count": edge_count,
                        },
                        separators=(",", ":"),
                        sort_keys=True,
                    )
                ),
                "disposition": None,
                "ruling": None,
                "source_sha256": actual_sha,
            })

        # Emit explicit permanent exclusion records for all 5 catch-all buckets.
        for mention_id, label in sorted(EXCLUDED_CONGRESS_CATCHALL_MENTIONS.items()):
            obs_row = observed_mentions.get(mention_id)
            edge_count = obs_row["edge_count"] if obs_row is not None else 0
            pac_note = (
                f" Collides by name with FEC PAC {CATCHALL_PAC_COLLISION_COMMITTEE_ID}; never link."
                if mention_id == CATCHALL_PAC_COLLISION_MENTION_ID
                else ""
            )
            jq_rows.append({
                "record_kind": "review_queue",
                "entity_kind": "organization",
                "left_source_system": "org_mention",
                "left_source_identifier": mention_id,
                "right_source_system": None,
                "right_source_identifier": None,
                "verdict_or_proposed": "negative",
                "evidence_grade": None,
                "method_version": CONGRESS_ANCHORS_METHOD_VERSION,
                "actor": CONGRESS_ANCHORS_ACTOR,
                "created_at": created_at,
                "retracted_at": None,
                "rationale_or_detail": json.dumps(
                    {
                        "excluded_label": label,
                        "edge_count": edge_count,
                        "pac_collision_guard": (
                            CATCHALL_PAC_COLLISION_COMMITTEE_ID
                            if mention_id == CATCHALL_PAC_COLLISION_MENTION_ID
                            else None
                        ),
                    },
                    separators=(",", ":"),
                    sort_keys=True,
                ),
                "audience": "internal_evidence_only",
                "category": CATCHALL_REVIEW_CATEGORY,
                "reason": (
                    f"Generic catch-all LDA covered-office bucket ({label!r}) is permanently excluded "
                    f"from entity minting and mention resolution.{pac_note}"
                ),
                "locator": (
                    f"spicy-regs:former_official_mentions@sha256:{actual_sha}#"
                    + json.dumps(
                        {"excluded_catchall_mention": mention_id, "label": label},
                        separators=(",", ":"),
                        sort_keys=True,
                    )
                ),
                "disposition": "closed",
                "ruling": CATCHALL_REVIEW_RULING,
                "source_sha256": actual_sha,
            })

        # Emit an explicit standing negative judgement against FEC PAC C00084749 when indexed in base
        # (a negative judgement requires at least one side indexed under guard:identity-targets-resolve).
        if not has_base or ("fec_committee", CATCHALL_PAC_COLLISION_COMMITTEE_ID) in present_in_base:
            ls, li, rs, ri = _canonical_pair(
                ("fec_committee", CATCHALL_PAC_COLLISION_COMMITTEE_ID),
                ("org_mention", CATCHALL_PAC_COLLISION_MENTION_ID),
            )
            jq_rows.append({
                "record_kind": "judgement",
                "entity_kind": "organization",
                "left_source_system": ls,
                "left_source_identifier": li,
                "right_source_system": rs,
                "right_source_identifier": ri,
                "verdict_or_proposed": "negative",
                "evidence_grade": "E4",
                "method_version": CONGRESS_ANCHORS_METHOD_VERSION,
                "actor": CONGRESS_ANCHORS_ACTOR,
                "created_at": created_at,
                "retracted_at": None,
                "rationale_or_detail": (
                    "Standing negative guard: generic LDA covered-office catch-all bucket "
                    "'United States Congressional Committee' is NOT FEC political committee "
                    f"{CATCHALL_PAC_COLLISION_COMMITTEE_ID}."
                ),
                "audience": "internal_evidence_only",
                "category": None,
                "reason": None,
                "locator": (
                    f"spicy-regs:former_official_mentions@sha256:{actual_sha}#"
                    + json.dumps(
                        {
                            "standing_negative_pac": CATCHALL_PAC_COLLISION_COMMITTEE_ID,
                            "excluded_mention": CATCHALL_PAC_COLLISION_MENTION_ID,
                        },
                        separators=(",", ":"),
                        sort_keys=True,
                    )
                ),
                "disposition": None,
                "ruling": None,
                "source_sha256": actual_sha,
            })

        # 5. J0-8 Re-binding & Promotion from Base Relationships:
        #    (a) Promote the 4,493 (+1 SCOTUS) internal_evidence_only `lda:covered-position`
        #        `former_official_of` rows targeting ADMITTED_MENTION_RESOLUTIONS in-place to
        #        `publishable` (NEVER touching the 5 permanently excluded catch-all buckets!).
        #    (b) Re-bind `congress:committee-assignments` `org_mention:house-committee-code:*`
        #        edges directly onto active publishable `house_committee` anchors so all 11,935
        #        publishable `committee_member` keys survive L3 -> L4 on `house_committee`!
        rel_claim_rows: list[dict[str, Any]] = []
        base_rels_path = ctx.base_tables.get("linked/entity-relationships")
        if base_rels_path is not None and Path(base_rels_path).is_file():
            con = duckdb.connect(":memory:", config={"threads": 3})
            try:
                con.execute(DUCKDB_LIMITS_SQL)
                _register_parquet_safe(con, "base_rels", Path(base_rels_path))
                base_rels_cols = {
                    str(r[0]).lower()
                    for r in con.execute("DESCRIBE base_rels").fetchall()
                }
                rel_sha_expr = (
                    "CAST(source_sha256 AS VARCHAR)"
                    if "source_sha256" in base_rels_cols
                    else "NULL::VARCHAR"
                )
                r_rel_sha_expr = (
                    "CAST(r.source_sha256 AS VARCHAR)"
                    if "source_sha256" in base_rels_cols
                    else "NULL::VARCHAR"
                )

                def _resolve_rel_sha(raw_sha: object) -> str:
                    s = str(raw_sha or "").strip().lower()
                    if len(s) == 64 and all(ch in "0123456789abcdef" for ch in s):
                        return s
                    return actual_sha

                # 5a) Promote admitted Senate / Congress / SCOTUS covered-position edges in-place.
                admitted_ids = [
                    mid
                    for mid, (tsys, tid, _lbl) in ADMITTED_MENTION_RESOLUTIONS.items()
                    if not (
                        mid == SCOTUS_MENTION_ID
                        and has_base
                        and (tsys, tid) not in present_in_base
                    )
                ]
                if admitted_ids:
                    adm_in_sql = ", ".join(f"'{m}'" for m in admitted_ids)
                    for row in (
                        con.execute(
                            f"""
                            SELECT
                                relationship_type, subject_kind, subject_system, subject_identifier,
                                object_kind, object_system, object_identifier,
                                valid_from, valid_through, validity_basis,
                                first_observed_on, last_observed_on, observation_count,
                                role_detail, asserted_by, method_version, evidence_locator,
                                assertion_basis, {rel_sha_expr} AS orig_source_sha256
                            FROM base_rels
                            WHERE asserted_by = 'lda:covered-position'
                              AND relationship_type = 'former_official_of'
                              AND object_system = 'org_mention'
                              AND object_identifier IN ({adm_in_sql})
                              AND audience = 'internal_evidence_only'
                            ORDER BY subject_system, subject_identifier, object_identifier, valid_from
                            """
                        )
                        .to_arrow_table()
                        .to_pylist()
                    ):
                        obj_id = str(row["object_identifier"])
                        rel_claim_rows.append(
                            {
                                "relationship_type": str(row["relationship_type"]),
                                "subject_kind": str(row["subject_kind"]),
                                "subject_system": str(row["subject_system"]),
                                "subject_identifier": str(row["subject_identifier"]),
                                "subject_mention_text": None,
                                "object_kind": str(row["object_kind"]),
                                "object_system": "org_mention",
                                "object_identifier": obj_id,
                                "object_mention_text": ADMITTED_MENTION_RESOLUTIONS[obj_id][2],
                                "valid_from": row["valid_from"],
                                "valid_through": row["valid_through"],
                                "validity_basis": str(row["validity_basis"]),
                                "first_observed_on": row["first_observed_on"],
                                "last_observed_on": row["last_observed_on"],
                                "observation_count": int(row["observation_count"] or 1),
                                "role_detail": row["role_detail"],
                                "asserted_by": "lda:covered-position",
                                "method_version": str(
                                    row["method_version"]
                                    or CONGRESS_ANCHORS_METHOD_VERSION
                                ),
                                "evidence_locator": str(row["evidence_locator"]),
                                "assertion_basis": str(
                                    row["assertion_basis"] or "publisher_stated"
                                ),
                                "audience": "publishable",
                                "source_sha256": _resolve_rel_sha(row["orig_source_sha256"]),
                            }
                        )

                # 5b) Crosswalk `congress:committee-assignments` house-committee-code mentions directly
                # onto active publishable `house_committee` orgs (plus any missing E4 mention judgement,
                # and in-place promotion of internal_evidence_only mention rows so relationship_episodes.sql
                # never downgrades the merged episode to internal_evidence_only!).
                rm_path = ctx.base_tables.get("source/relationship-mentions")
                ids_path = ctx.base_tables.get("linked/entity-identifiers")
                orgs_path = ctx.base_tables.get("linked/organizations")
                redir_path = ctx.base_tables.get("linked/entity-redirects")
                jdg_path = ctx.base_tables.get("linked/entity-judgements")
                if (
                    rm_path is not None
                    and Path(rm_path).is_file()
                    and ids_path is not None
                    and Path(ids_path).is_file()
                ):
                    _register_parquet_safe(con, "base_rm", Path(rm_path))
                    _register_parquet_safe(con, "base_ids", Path(ids_path))
                    b_ids_cols = {
                        str(r[0]).lower()
                        for r in con.execute("DESCRIBE base_ids").fetchall()
                    }
                    as_of_iso = ctx.as_of.isoformat()
                    id_aud_clause = (
                        "AND i.audience = 'publishable'"
                        if "audience" in b_ids_cols
                        else ""
                    )
                    id_vf_clause = (
                        f"AND (i.valid_from IS NULL OR i.valid_from <= CAST('{as_of_iso}' AS DATE))"
                        if "valid_from" in b_ids_cols
                        else ""
                    )
                    id_vt_clause = (
                        f"AND (i.valid_through IS NULL OR i.valid_through >= CAST('{as_of_iso}' AS DATE))"
                        if "valid_through" in b_ids_cols
                        else ""
                    )
                    if redir_path is not None and Path(redir_path).is_file():
                        _register_parquet_safe(con, "base_redir", Path(redir_path))
                        redir_join = "LEFT JOIN base_redir AS rr ON rr.superseded_id = i.org_id"
                        resolved_oid = "COALESCE(rr.current_id, i.org_id)"
                    else:
                        redir_join = ""
                        resolved_oid = "i.org_id"

                    if orgs_path is not None and Path(orgs_path).is_file():
                        _register_parquet_safe(con, "base_orgs", Path(orgs_path))
                        hc_cte = f"""
                            active_hc AS (
                                SELECT DISTINCT LOWER(TRIM(i.source_identifier)) AS hc_code,
                                       i.source_identifier AS hc_id
                                FROM base_ids AS i
                                {redir_join}
                                JOIN base_orgs AS o ON o.org_id = {resolved_oid}
                                WHERE i.entity_kind = 'organization'
                                  AND i.source_system = 'house_committee'
                                  AND o.status IN ('active', 'inactive')
                                  AND o.audience = 'publishable'
                                  {id_aud_clause}
                                  {id_vf_clause}
                                  {id_vt_clause}
                            )
                        """
                    else:
                        hc_cte = f"""
                            active_hc AS (
                                SELECT DISTINCT LOWER(TRIM(i.source_identifier)) AS hc_code,
                                       i.source_identifier AS hc_id
                                FROM base_ids AS i
                                WHERE i.entity_kind = 'organization'
                                  AND i.source_system = 'house_committee'
                                  {id_aud_clause}
                                  {id_vf_clause}
                                  {id_vt_clause}
                            )
                        """
                    # Track ALL existing active judgements (positive/negative/unsure) touching any org_mention
                    # so we never collide with an existing judgement or override a standing negative!
                    existing_any_mention_judgements: set[str] = set()
                    existing_negative_mentions: set[str] = set()
                    if jdg_path is not None and Path(jdg_path).is_file():
                        _register_parquet_safe(con, "base_jdg", Path(jdg_path))
                        for ls, li, rs, ri, verdict in con.execute(
                            """
                            SELECT left_source_system, left_source_identifier,
                                   right_source_system, right_source_identifier,
                                   LOWER(TRIM(CAST(judgement AS VARCHAR))) AS verdict
                            FROM base_jdg
                            WHERE retracted_at IS NULL
                              AND (left_source_system = 'org_mention' OR right_source_system = 'org_mention')
                            """
                        ).fetchall():
                            for s_sys, s_id in ((str(ls), str(li)), (str(rs), str(ri))):
                                if s_sys == "org_mention":
                                    existing_any_mention_judgements.add(s_id)
                                    if str(verdict) == "negative":
                                        existing_negative_mentions.add(s_id)

                    seen_new_hc_judgements: set[tuple[str, str]] = set()
                    for row in (
                        con.execute(
                            f"""
                            WITH {hc_cte},
                            existing_direct AS (
                                SELECT DISTINCT subject_system, subject_identifier, object_identifier, valid_from
                                FROM base_rels
                                WHERE asserted_by = 'congress:committee-assignments'
                                  AND relationship_type = 'committee_member'
                                  AND object_system = 'house_committee'
                            )
                            SELECT
                                r.subject_kind, r.subject_system, r.subject_identifier,
                                r.object_identifier AS mention_id,
                                m.mention_text,
                                hc.hc_id,
                                r.valid_from, r.valid_through, r.validity_basis,
                                r.first_observed_on, r.last_observed_on, r.observation_count,
                                r.role_detail, r.method_version, r.evidence_locator,
                                r.assertion_basis,
                                r.audience,
                                {r_rel_sha_expr} AS orig_source_sha256,
                                (ed.object_identifier IS NOT NULL) AS has_existing_direct
                            FROM base_rels AS r
                            JOIN base_rm AS m
                              ON m.mention_system = r.object_system
                             AND m.mention_identifier = r.object_identifier
                            JOIN active_hc AS hc
                              ON hc.hc_code = LOWER(TRIM(m.mention_text))
                            LEFT JOIN existing_direct AS ed
                              ON ed.subject_system = r.subject_system
                             AND ed.subject_identifier = r.subject_identifier
                             AND ed.object_identifier = hc.hc_id
                             AND ed.valid_from = r.valid_from
                            WHERE r.asserted_by = 'congress:committee-assignments'
                              AND r.relationship_type = 'committee_member'
                              AND r.object_system = 'org_mention'
                              AND starts_with(r.object_identifier, 'house-committee-code:')
                            ORDER BY r.subject_system, r.subject_identifier, hc.hc_id, r.valid_from
                            """
                        )
                        .to_arrow_table()
                        .to_pylist()
                    ):
                        hc_id = str(row["hc_id"])
                        mention_id = str(row["mention_id"])
                        if mention_id in existing_negative_mentions:
                            continue
                        orig_sha = _resolve_rel_sha(row["orig_source_sha256"])

                        if not row["has_existing_direct"]:
                            rel_claim_rows.append(
                                {
                                    "relationship_type": "committee_member",
                                    "subject_kind": str(row["subject_kind"]),
                                    "subject_system": str(row["subject_system"]),
                                    "subject_identifier": str(row["subject_identifier"]),
                                    "subject_mention_text": None,
                                    "object_kind": "organization",
                                    "object_system": "house_committee",
                                    "object_identifier": hc_id,
                                    "object_mention_text": None,
                                    "valid_from": row["valid_from"],
                                    "valid_through": row["valid_through"],
                                    "validity_basis": str(row["validity_basis"]),
                                    "first_observed_on": row["first_observed_on"],
                                    "last_observed_on": row["last_observed_on"],
                                    "observation_count": int(row["observation_count"] or 1),
                                    "role_detail": row["role_detail"],
                                    "asserted_by": "congress:committee-assignments",
                                    "method_version": CONGRESS_ANCHORS_METHOD_VERSION,
                                    "evidence_locator": str(row["evidence_locator"]),
                                    "assertion_basis": "publisher_stated",
                                    "audience": "publishable",
                                    "source_sha256": orig_sha,
                                }
                            )

                        # P0-5: If the base org_mention row had audience='internal_evidence_only',
                        # ALSO emit its in-place promotion row to 'publishable' so
                        # relationship_episodes.sql computes MIN(ep_pub)=1 instead of downgrading!
                        if str(row["audience"] or "") == "internal_evidence_only":
                            rel_claim_rows.append(
                                {
                                    "relationship_type": "committee_member",
                                    "subject_kind": str(row["subject_kind"]),
                                    "subject_system": str(row["subject_system"]),
                                    "subject_identifier": str(row["subject_identifier"]),
                                    "subject_mention_text": None,
                                    "object_kind": "organization",
                                    "object_system": "org_mention",
                                    "object_identifier": mention_id,
                                    "object_mention_text": str(row["mention_text"] or hc_id),
                                    "valid_from": row["valid_from"],
                                    "valid_through": row["valid_through"],
                                    "validity_basis": str(row["validity_basis"]),
                                    "first_observed_on": row["first_observed_on"],
                                    "last_observed_on": row["last_observed_on"],
                                    "observation_count": int(row["observation_count"] or 1),
                                    "role_detail": row["role_detail"],
                                    "asserted_by": "congress:committee-assignments",
                                    "method_version": str(
                                        row["method_version"]
                                        or CONGRESS_ANCHORS_METHOD_VERSION
                                    ),
                                    "evidence_locator": str(row["evidence_locator"]),
                                    "assertion_basis": str(
                                        row["assertion_basis"] or "publisher_stated"
                                    ),
                                    "audience": "publishable",
                                    "source_sha256": orig_sha,
                                }
                            )

                        j_pair = (hc_id, mention_id)
                        if (
                            mention_id not in existing_any_mention_judgements
                            and j_pair not in seen_new_hc_judgements
                        ):
                            seen_new_hc_judgements.add(j_pair)
                            ls, li, rs, ri = _canonical_pair(
                                ("house_committee", hc_id),
                                ("org_mention", mention_id),
                            )
                            jq_rows.append(
                                {
                                    "record_kind": "judgement",
                                    "entity_kind": "organization",
                                    "left_source_system": ls,
                                    "left_source_identifier": li,
                                    "right_source_system": rs,
                                    "right_source_identifier": ri,
                                    "verdict_or_proposed": "positive",
                                    "evidence_grade": "E4",
                                    "method_version": CONGRESS_ANCHORS_METHOD_VERSION,
                                    "actor": CONGRESS_ANCHORS_ACTOR,
                                    "created_at": created_at,
                                    "retracted_at": None,
                                    "rationale_or_detail": (
                                        f"Exact crosswalk of house-committee-code mention {mention_id} "
                                        f"to active house_committee:{hc_id}."
                                    ),
                                    "audience": "internal_evidence_only",
                                    "category": None,
                                    "reason": None,
                                    "locator": (
                                        f"spicy-regs:former_official_mentions@sha256:{actual_sha}#"
                                        + json.dumps(
                                            {
                                                "house_committee": hc_id,
                                                "mention_identifier": mention_id,
                                            },
                                            separators=(",", ":"),
                                            sort_keys=True,
                                        )
                                    ),
                                    "disposition": None,
                                    "ruling": None,
                                    "source_sha256": actual_sha,
                                }
                            )
            finally:
                con.close()

        entity_obs = pa.Table.from_pylist(entity_obs_rows, schema=ENTITY_OBS_SCHEMA)
        id_claim = pa.Table.from_pylist(id_claim_rows, schema=ID_CLAIM_SCHEMA)
        rel_claim = (
            pa.Table.from_pylist(rel_claim_rows, schema=REL_CLAIM_SCHEMA)
            if rel_claim_rows
            else REL_CLAIM_SCHEMA.empty_table()
        )
        label_claim = pa.Table.from_pylist(label_claim_rows, schema=LABEL_CLAIM_SCHEMA)
        judgement_or_queue = pa.Table.from_pylist(jq_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)

        # Validate all 5 Arrow schemas and fail-closed catch-all exclusion guard.
        validate_arrow_table_schema(entity_obs, ENTITY_OBS_SCHEMA, label=f"{self.name}.entity_obs")
        validate_arrow_table_schema(id_claim, ID_CLAIM_SCHEMA, label=f"{self.name}.id_claim")
        validate_arrow_table_schema(rel_claim, REL_CLAIM_SCHEMA, label=f"{self.name}.rel_claim")
        validate_arrow_table_schema(label_claim, LABEL_CLAIM_SCHEMA, label=f"{self.name}.label_claim")
        validate_arrow_table_schema(
            judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label=f"{self.name}.judgement_or_queue",
        )
        assert_no_catchall_congress_links(entity_obs, id_claim, rel_claim, judgement_or_queue)

        return ConnectorOutput(
            entity_obs=entity_obs,
            id_claim=id_claim,
            rel_claim=rel_claim,
            label_claim=label_claim,
            judgement_or_queue=judgement_or_queue,
            source_pins=(mentions_pin,),
        )


__all__ = [
    "ADMITTED_MENTION_RESOLUTIONS",
    "CATCHALL_PAC_COLLISION_COMMITTEE_ID",
    "CATCHALL_PAC_COLLISION_MENTION_ID",
    "CATCHALL_REVIEW_CATEGORY",
    "CATCHALL_REVIEW_RULING",
    "CONGRESSIONAL_INSTITUTION_PATTERN",
    "CONGRESS_ANCHORS_ACTOR",
    "CONGRESS_ANCHORS_METHOD_VERSION",
    "CONGRESS_ANCHOR_ID",
    "CONGRESS_MENTION_ID",
    "DEFAULT_FORMER_OFFICIAL_MENTIONS_SHA256",
    "EXCLUDED_CONGRESS_CATCHALL_MENTIONS",
    "HOUSE_ANCHOR_ID",
    "HOUSE_FEDERAL_AGENCY_SLUG",
    "LCNAF_US_CONGRESS",
    "LCNAF_US_SENATE",
    "SCOTUS_COURTLISTENER_ID",
    "SCOTUS_MENTION_ID",
    "SENATE_ANCHOR_ID",
    "SENATE_MENTION_ID",
    "CongressAnchorsConnector",
    "assert_no_catchall_congress_links",
]
