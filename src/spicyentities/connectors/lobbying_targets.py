"""Wave C connector for Federal LDA Lobbying Agency Targets, Quarterly Profiles & Convictions.

Consumes live DDK tables from ``spicygov:lobbying-filings`` and
``spicygov:lobbying-quarterly-profiles``:
- ``lobbying_activities`` (3.70M rows — ``government_entities`` list of ``{id, name}``)
- ``lobbying_quarterly_profiles`` (97.5K rows — authoritative ``selection_status = 'selected'``)
- ``lobbying_filings`` (optional fallback when quarterly profiles are absent)
- ``lobbying_conviction_disclosures`` (1.6K rows — statutory LD-2 lobbyist conviction filings)

Hard invariants:
1. **VECTORIZED DUCKDB SEMI-JOIN & UNNEST (P0-6 / P1-1):** Joins 3.70M ``lobbying_activities``
   directly against deduplicated ``selected_filings`` and unnests ``government_entities``
   inside DuckDB SQL, returning only compact aggregated tuples to Python.
2. **AMENDED-FILING DEDUPLICATION:** Uses ``selection_status = 'selected'`` from
   ``lobbying_quarterly_profiles`` to eliminate double-counting across amended quarters.
3. **EXACT PK DEDUPLICATION (P1-3):** Aggregates ``lobbied_agency`` and
   ``lobbyist_conviction_recorded`` on exact ``entity_relationships`` PKs so repeat
   convictions or overlapping quarters on the same ``valid_from`` never collide.
4. **EXACT AGENCY CROSSWALK & COLLIDING REGISTRANT EXCLUSION:** Maps agency names via
   RefSpec View 1.9 + ``congressional_institution``; excludes the 8 colliding House-era
   ``EXCLUDED_LDA_REGISTRANT_IDS``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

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
    assert_local_file_pin,
    assert_no_forbidden_columns,
    assert_statutory_walls_on_pin,
    build_validated_output,
    clamp_date_range,
    clean_text,
    compact_json,
    iter_sequence,
    open_duckdb,
    probe_agency_crosswalk,
    register_parquet_literal,
    resolve_agency_target,
)
from spicyentities.connectors.lda import EXCLUDED_LDA_REGISTRANT_IDS
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

LOBBYING_TARGETS_METHOD_VERSION = "lobbying-targets-connector@1.0"
LOBBYING_TARGETS_ACTOR = "connector:lobbying-targets"
LOBBYING_TARGETS_ASSERTER = "lda:lobbying-targets"
LOBBYING_CONVICTION_ASSERTER = "lda:conviction-records"
LOBBYING_TARGETS_RULING_UNMAPPED_AGENCY = "lda-target-agency-unmapped-held"

ALLOWED_LOBBYING_TARGETS_PINS: frozenset[str] = frozenset({
    "lobbying_activities",
    "lobbying_quarterly_profiles",
    "lobbying_filings",
    "lobbying_conviction_disclosures",
})

_LDA_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
_LDA_LOBBYIST_ID_RE = re.compile(r"^[1-9][0-9]{0,9}$")


def _to_decimal(raw: object) -> Decimal:
    if raw is None:
        return Decimal("0")
    try:
        val = Decimal(str(raw))
        return val if val > 0 else Decimal("0")
    except InvalidOperation:
        return Decimal("0")


def _quarter_bounds_sql(year_col: str, period_col: str) -> tuple[str, str]:
    p = f"LOWER(COALESCE({period_col}, ''))"
    start_sql = (
        f"CASE "
        f"WHEN {p} LIKE '%first%' OR {p} = 'q1' THEN make_date({year_col}, 1, 1) "
        f"WHEN {p} LIKE '%second%' OR {p} = 'q2' THEN make_date({year_col}, 4, 1) "
        f"WHEN {p} LIKE '%third%' OR {p} = 'q3' THEN make_date({year_col}, 7, 1) "
        f"WHEN {p} LIKE '%fourth%' OR {p} = 'q4' THEN make_date({year_col}, 10, 1) "
        f"WHEN {p} LIKE '%mid%' THEN make_date({year_col}, 1, 1) "
        f"WHEN {p} LIKE '%year_end%' OR {p} LIKE '%year-end%' THEN make_date({year_col}, 7, 1) "
        f"ELSE make_date({year_col}, 1, 1) END"
    )
    end_sql = (
        f"CASE "
        f"WHEN {p} LIKE '%first%' OR {p} = 'q1' THEN make_date({year_col}, 3, 31) "
        f"WHEN {p} LIKE '%second%' OR {p} = 'q2' THEN make_date({year_col}, 6, 30) "
        f"WHEN {p} LIKE '%third%' OR {p} = 'q3' THEN make_date({year_col}, 9, 30) "
        f"WHEN {p} LIKE '%fourth%' OR {p} = 'q4' THEN make_date({year_col}, 12, 31) "
        f"WHEN {p} LIKE '%mid%' THEN make_date({year_col}, 6, 30) "
        f"WHEN {p} LIKE '%year_end%' OR {p} LIKE '%year-end%' THEN make_date({year_col}, 12, 31) "
        f"ELSE make_date({year_col}, 12, 31) END"
    )
    return start_sql, end_sql


@dataclass(frozen=True, slots=True)
class LobbyingTargetsConnector:
    """Declarative Wave C connector for LDA lobbied agencies, deduplicated quarterly spend & convictions."""

    name: str = "lobbying_targets"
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
                "Reads public Senate LDA lobbying_activities, lobbying_quarterly_profiles, "
                "lobbying_filings, and lobbying_conviction_disclosures only; deduplicates amended "
                "filings via selection_status='selected' inside DuckDB; refuses donor/receipt and "
                "5 U.S.C. 13107 financial-disclosure tables fail-closed."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-lobbying-targets",
            review_doc_path="evaluation/visual-reviews/wavec-lobbying-targets.md",
            original_path="raw/lobbying-filings/lda_api_v1_filings_20260926_20261026.json",
            original_sha256="a11b38c0938fdf2aec029ddbc7911eae4a5174ca2245da843bc03ac891735cbf",
            locator_or_page="results[0..3]#lobbying_activities.government_entities",
            viewed_image_path="artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-lobbying-targets-sample.png",
            sample_limits="Bounded visual sample of 3 retained Senate LDA API v1 JSON pages (75 filings, 2026-09-26..2026-10-26); added Army/Navy/Air Force Dept of & President of the U.S. crosswalk mappings; conviction_disclosures array empty on sampled standard quarterly pages (0/75).",
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#wavec-lobbying-targets"
    identifier_systems: tuple[str, ...] = (
        "lda_client",
        "lda_registrant",
        "lda_lobbyist",
        "federal_agencies",
        "congressional_institution",
    )
    relationship_types: tuple[str, ...] = (
        "lobbied_agency",
        "lobbyist_conviction_recorded",
    )
    asserters: tuple[str, ...] = (
        LOBBYING_TARGETS_ASSERTER,
        LOBBYING_CONVICTION_ASSERTER,
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "LobbyingTargetsConnector requires pinned 'lobbying_activities' "
                "(and 'lobbying_quarterly_profiles' or 'lobbying_filings') or 'lobbying_conviction_disclosures'"
            )

        for pin_key, pin in ctx.input_pins.items():
            assert_statutory_walls_on_pin(
                pin_key,
                pin,
                connector_name=self.name,
                allowed_pin_keys=ALLOWED_LOBBYING_TARGETS_PINS,
            )

        act_pin = ctx.input_pins.get("lobbying_activities")
        prof_pin = ctx.input_pins.get("lobbying_quarterly_profiles")
        fil_pin = ctx.input_pins.get("lobbying_filings")
        conv_pin = ctx.input_pins.get("lobbying_conviction_disclosures")

        if act_pin is not None and prof_pin is None and fil_pin is None:
            raise ValueError(
                "LobbyingTargetsConnector requires 'lobbying_quarterly_profiles' or 'lobbying_filings' "
                "alongside 'lobbying_activities' to resolve client/registrant endpoints"
            )

        used_pins: list[ConnectorInputPin] = []
        for pin in (act_pin, prof_pin, fil_pin, conv_pin):
            if pin is not None:
                assert_local_file_pin(pin, connector_name=self.name)
                verify_input_pin(pin)
                used_pins.append(pin)

        by_code, by_name = probe_agency_crosswalk(ctx.base_tables)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        rel_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_unmapped: set[str] = set()

        con = open_duckdb(ctx.scratch_dir)
        try:
            # 1. Build deduplicated selected_filings inside DuckDB (P0-6 / P1-1)
            q_start_prof, q_end_prof = _quarter_bounds_sql("CAST(filing_year AS INTEGER)", "filing_period")
            if prof_pin is not None:
                pcols = register_parquet_literal(con, "lda_prof", Path(prof_pin.path))
                assert_no_forbidden_columns(pcols, connector_name=self.name, view_name="lda_prof")
                ps_e = "TRY_CAST(period_start AS DATE)" if "period_start" in pcols else "NULL"
                pe_e = "TRY_CAST(period_end AS DATE)" if "period_end" in pcols else "NULL"
                inc_sql = (
                    "CASE WHEN LOWER(TRIM(COALESCE(CAST(income_status AS VARCHAR), ''))) IN ('reported_estimate', 'exact', '') "
                    "THEN GREATEST(COALESCE(TRY_CAST(REPLACE(REPLACE(TRIM(CAST(income AS VARCHAR)), ',', ''), '$', '') AS DECIMAL(18,2)), 0), 0) ELSE 0 END"
                )
                exp_sql = (
                    "CASE WHEN LOWER(TRIM(COALESCE(CAST(expenses_status AS VARCHAR), ''))) IN ('reported_estimate', 'exact', '') "
                    "THEN GREATEST(COALESCE(TRY_CAST(REPLACE(REPLACE(TRIM(CAST(expenses AS VARCHAR)), ',', ''), '$', '') AS DECIMAL(18,2)), 0), 0) ELSE 0 END"
                )
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP VIEW prof_selected AS
                    SELECT
                        TRIM(CAST(selected_filing_uuid AS VARCHAR)) AS filing_uuid,
                        TRIM(COALESCE(CAST(registrant_id AS VARCHAR), '')) AS registrant_id,
                        TRIM(COALESCE(CAST(client_id AS VARCHAR), '')) AS client_id,
                        CAST(filing_year AS INTEGER) AS filing_year,
                        LOWER(TRIM(COALESCE(CAST(filing_period AS VARCHAR), ''))) AS filing_period_norm,
                        COALESCE({ps_e}, {q_start_prof}) AS period_start,
                        COALESCE({pe_e}, {q_end_prof}) AS period_end,
                        CASE WHEN ({inc_sql}) > 0 THEN ({inc_sql}) ELSE ({exp_sql}) END AS spend_usd,
                        'quarterly_profile_selected' AS dedup_basis
                    FROM lda_prof
                    WHERE LOWER(TRIM(COALESCE(CAST(selection_status AS VARCHAR), ''))) = 'selected'
                      AND NULLIF(TRIM(COALESCE(CAST(selected_filing_uuid AS VARCHAR), '')), '') IS NOT NULL
                      AND filing_year IS NOT NULL
                    """
                )
            else:
                con.execute(
                    "CREATE OR REPLACE TEMP VIEW prof_selected AS "
                    "SELECT CAST(NULL AS VARCHAR) AS filing_uuid, CAST(NULL AS VARCHAR) AS registrant_id, "
                    "CAST(NULL AS VARCHAR) AS client_id, CAST(NULL AS INTEGER) AS filing_year, "
                    "CAST(NULL AS VARCHAR) AS filing_period_norm, CAST(NULL AS DATE) AS period_start, "
                    "CAST(NULL AS DATE) AS period_end, CAST(0 AS DECIMAL(18,2)) AS spend_usd, "
                    "CAST('' AS VARCHAR) AS dedup_basis WHERE FALSE"
                )

            if fil_pin is not None:
                fcols = register_parquet_literal(con, "lda_fil", Path(fil_pin.path))
                assert_no_forbidden_columns(fcols, connector_name=self.name, view_name="lda_fil")
                dt_e = "dt_posted" if "dt_posted" in fcols else "NULL"
                inc_e = "GREATEST(COALESCE(TRY_CAST(income AS DECIMAL(18,2)), 0), 0)" if "income" in fcols else "CAST(0 AS DECIMAL(18,2))"
                exp_e = "GREATEST(COALESCE(TRY_CAST(expenses AS DECIMAL(18,2)), 0), 0)" if "expenses" in fcols else "CAST(0 AS DECIMAL(18,2))"
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP VIEW fil_fallback AS
                    WITH ranked AS (
                        SELECT
                            TRIM(CAST(filing_uuid AS VARCHAR)) AS filing_uuid,
                            TRIM(COALESCE(CAST(registrant_id AS VARCHAR), '')) AS registrant_id,
                            TRIM(COALESCE(CAST(client_id AS VARCHAR), '')) AS client_id,
                            CAST(filing_year AS INTEGER) AS filing_year,
                            LOWER(TRIM(COALESCE(CAST(filing_period AS VARCHAR), ''))) AS filing_period_norm,
                            {q_start_prof} AS period_start,
                            {q_end_prof} AS period_end,
                            CASE WHEN ({inc_e}) > 0 THEN ({inc_e}) ELSE ({exp_e}) END AS spend_usd,
                            'latest_filing_fallback' AS dedup_basis,
                            ROW_NUMBER() OVER (
                                PARTITION BY registrant_id, client_id, filing_year, LOWER(COALESCE(filing_period, ''))
                                ORDER BY {dt_e} DESC NULLS LAST, filing_uuid DESC
                            ) AS rn
                        FROM lda_fil
                        WHERE NULLIF(TRIM(COALESCE(CAST(filing_uuid AS VARCHAR), '')), '') IS NOT NULL
                          AND filing_year IS NOT NULL
                    )
                    SELECT r.filing_uuid, r.registrant_id, r.client_id, r.filing_year,
                           r.filing_period_norm, r.period_start, r.period_end, r.spend_usd, r.dedup_basis
                    FROM ranked AS r
                    LEFT JOIN prof_selected AS p
                      ON (p.filing_uuid = r.filing_uuid)
                      OR (p.registrant_id = r.registrant_id AND p.client_id = r.client_id
                          AND p.filing_year = r.filing_year AND p.filing_period_norm = r.filing_period_norm)
                    WHERE r.rn = 1 AND p.filing_uuid IS NULL
                    """
                )
            else:
                con.execute(
                    "CREATE OR REPLACE TEMP VIEW fil_fallback AS SELECT * FROM prof_selected WHERE FALSE"
                )

            con.execute(
                """
                CREATE OR REPLACE TEMP VIEW selected_filings AS
                SELECT * FROM prof_selected
                UNION ALL
                SELECT * FROM fil_fallback
                """
            )

            # 2. Vectorized DuckDB JOIN + UNNEST + GROUP BY over 3.70M lobbying_activities (P0-6)
            if act_pin is not None:
                acols = register_parquet_literal(con, "lda_act", Path(act_pin.path))
                assert_no_forbidden_columns(acols, connector_name=self.name, view_name="lda_act")
                issue_e = "UPPER(TRIM(COALESCE(CAST(a.general_issue_code AS VARCHAR), '')))" if "general_issue_code" in acols else "''"
                # Detect whether government_entities is STRUCT[] or VARCHAR[]
                ge_type = str(
                    con.execute(
                        "SELECT column_type FROM (DESCRIBE lda_act) WHERE LOWER(column_name) = 'government_entities'"
                    ).fetchone()[0]
                ).upper()
                ge_name_expr = "TRIM(CAST(ge.val.name AS VARCHAR))" if "STRUCT" in ge_type else "TRIM(CAST(ge.val AS VARCHAR))"

                agg_rows = con.execute(
                    f"""
                    WITH expanded AS (
                        SELECT
                            f.filing_uuid,
                            f.registrant_id,
                            f.client_id,
                            f.filing_year,
                            f.period_start,
                            f.period_end,
                            f.spend_usd,
                            f.dedup_basis,
                            {issue_e} AS issue_code,
                            {ge_name_expr} AS ge_name
                        FROM lda_act AS a
                        INNER JOIN selected_filings AS f
                          ON f.filing_uuid = TRIM(CAST(a.filing_uuid AS VARCHAR))
                        CROSS JOIN UNNEST(a.government_entities) AS ge(val)
                        WHERE a.government_entities IS NOT NULL
                    )
                    SELECT
                        registrant_id,
                        client_id,
                        filing_year,
                        ge_name,
                        MIN(period_start) AS min_start,
                        MAX(period_end) AS max_end,
                        COUNT(*) AS activity_count,
                        MIN(filing_uuid) AS primary_filing_uuid,
                        MIN(dedup_basis) AS dedup_basis,
                        LIST(DISTINCT NULLIF(issue_code, '')) AS issue_codes,
                        LIST(DISTINCT struct_pack(fuuid := filing_uuid, spend := spend_usd)) AS filing_spends
                    FROM expanded
                    WHERE NULLIF(ge_name, '') IS NOT NULL
                    GROUP BY registrant_id, client_id, filing_year, ge_name
                    """
                ).fetchall()

                # Roll up into exact (subj_sys, subj_id, obj_sys, obj_id, filing_year) + deduplicate by PK
                year_agg: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}
                for (
                    reg_id,
                    cli_id,
                    fy_raw,
                    ge_name_raw,
                    min_start,
                    max_end,
                    act_cnt,
                    prim_uuid,
                    dedup_basis,
                    issue_list,
                    fspend_list,
                ) in agg_rows:
                    ge_name = clean_text(ge_name_raw)
                    if not ge_name:
                        continue
                    target = resolve_agency_target(ge_name, by_code=by_code, by_name=by_name)
                    if target is None:
                        norm_ge = normalize_name(ge_name)
                        if norm_ge and norm_ge not in seen_unmapped:
                            seen_unmapped.add(norm_ge)
                            handle = mention_identifier("lda-target-agency", norm_ge)
                            loc = (
                                f"spicy-regs:lobbying_activities@sha256:{act_pin.sha256}"
                                f"#{compact_json({'filing_uuid': str(prim_uuid), 'government_entity': ge_name})}"
                            )
                            jq_rows.append({
                                "record_kind": "review_queue",
                                "entity_kind": "organization",
                                "left_source_system": "org_mention",
                                "left_source_identifier": handle,
                                "right_source_system": None,
                                "right_source_identifier": None,
                                "verdict_or_proposed": "positive",
                                "evidence_grade": None,
                                "method_version": LOBBYING_TARGETS_METHOD_VERSION,
                                "actor": LOBBYING_TARGETS_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": f"Unmapped LDA government_entity={ge_name!r} filing_uuid={prim_uuid}",
                                "audience": "internal_evidence_only",
                                "category": "lda-target-agency-unmapped",
                                "reason": "LDA government entity outside curated federal agency / congressional crosswalk",
                                "locator": loc,
                                "disposition": "held",
                                "ruling": LOBBYING_TARGETS_RULING_UNMAPPED_AGENCY,
                                "source_sha256": act_pin.sha256,
                            })
                        continue

                    fy = int(fy_raw)
                    pstart, pend = clamp_date_range(min_start, max_end)
                    subjects: list[tuple[str, str]] = []
                    if cli_id and _LDA_ID_RE.fullmatch(cli_id):
                        subjects.append(("lda_client", cli_id))
                    if reg_id and _LDA_ID_RE.fullmatch(reg_id) and reg_id not in EXCLUDED_LDA_REGISTRANT_IDS:
                        subjects.append(("lda_registrant", reg_id))
                    if not subjects:
                        continue

                    issues = {clean_text(i) for i in iter_sequence(issue_list) if clean_text(i)}
                    fspends = {
                        str(item["fuuid"]): _to_decimal(item["spend"])
                        for item in iter_sequence(fspend_list)
                        if isinstance(item, dict) and item.get("fuuid")
                    }
                    obj_sys, obj_id = target
                    for subj_sys, subj_id in subjects:
                        if (subj_sys, subj_id) == (obj_sys, obj_id):
                            continue
                        ekey = (subj_sys, subj_id, obj_sys, obj_id, fy)
                        cur = year_agg.get(ekey)
                        if cur is None:
                            year_agg[ekey] = {
                                "valid_from": pstart,
                                "valid_through": pend,
                                "activity_count": int(act_cnt),
                                "issue_codes": set(issues),
                                "filing_spend": dict(fspends),
                                "primary_filing_uuid": str(prim_uuid),
                                "dedup_basis": str(dedup_basis),
                            }
                        else:
                            cur["activity_count"] += int(act_cnt)
                            cur["issue_codes"].update(issues)
                            for fu, sp in fspends.items():
                                if fu not in cur["filing_spend"]:
                                    cur["filing_spend"][fu] = sp
                            if str(prim_uuid) < cur["primary_filing_uuid"]:
                                cur["primary_filing_uuid"] = str(prim_uuid)
                            if pstart < cur["valid_from"]:
                                cur["valid_from"] = pstart
                            if pend > cur["valid_through"]:
                                cur["valid_through"] = pend

                # Collapse any cross-year valid_from PK collisions (P1-3)
                pk_agg: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
                for (subj_sys, subj_id, obj_sys, obj_id, fy), rec in sorted(year_agg.items()):
                    pk = (subj_sys, subj_id, obj_sys, obj_id, rec["valid_from"])
                    cur = pk_agg.get(pk)
                    if cur is None:
                        pk_agg[pk] = {**rec, "filing_year": fy}
                    else:
                        cur["activity_count"] += rec["activity_count"]
                        cur["issue_codes"].update(rec["issue_codes"])
                        cur["filing_spend"].update(rec["filing_spend"])
                        if rec["primary_filing_uuid"] < cur["primary_filing_uuid"]:
                            cur["primary_filing_uuid"] = rec["primary_filing_uuid"]
                        if rec["valid_through"] > cur["valid_through"]:
                            cur["valid_through"] = rec["valid_through"]

                for (subj_sys, subj_id, obj_sys, obj_id, v_from), rec in sorted(pk_agg.items()):
                    total_spend = sum(rec["filing_spend"].values(), Decimal("0"))
                    issues_str = ",".join(sorted(rec["issue_codes"])[:8])
                    detail_parts = [
                        f"filing_year={rec['filing_year']}",
                        f"dedup_basis={rec['dedup_basis']}",
                        f"selected_filings={len(rec['filing_spend'])}",
                        f"activities={rec['activity_count']}",
                    ]
                    if total_spend > 0:
                        detail_parts.append(f"dedup_spend_usd={total_spend:.2f}")
                    if issues_str:
                        detail_parts.append(f"issues={issues_str}")
                    ev_locator = (
                        f"spicy-regs:lobbying_activities@sha256:{act_pin.sha256}"
                        f"#{compact_json({'dedup_spend_usd': str(total_spend.quantize(Decimal('0.01'))), 'filing_year': rec['filing_year'], 'selected_filing_uuid': rec['primary_filing_uuid'], 'target': f'{obj_sys}:{obj_id}'})}"
                    )
                    rel_rows.append({
                        "relationship_type": "lobbied_agency",
                        "subject_kind": "organization",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": obj_sys,
                        "object_identifier": obj_id,
                        "object_mention_text": None,
                        "valid_from": v_from,
                        "valid_through": rec["valid_through"],
                        "validity_basis": "filing_period",
                        "first_observed_on": v_from,
                        "last_observed_on": rec["valid_through"],
                        "observation_count": rec["activity_count"],
                        "role_detail": ";".join(detail_parts),
                        "asserted_by": LOBBYING_TARGETS_ASSERTER,
                        "method_version": LOBBYING_TARGETS_METHOD_VERSION,
                        "evidence_locator": ev_locator,
                        "assertion_basis": "publisher_stated",
                        "audience": "publishable",
                        "source_sha256": act_pin.sha256,
                    })

            # 3. Statutory LDA lobbyist conviction records — aggregated by exact PK (lob_id, cdate) (P1-3)
            if conv_pin is not None:
                ccols = register_parquet_literal(con, "lda_conv", Path(conv_pin.path))
                assert_no_forbidden_columns(ccols, connector_name=self.name, view_name="lda_conv")
                idx_expr = "COALESCE(conviction_disclosure_index, 0)" if "conviction_disclosure_index" in ccols else "0"
                conv_rows = con.execute(
                    f"""
                    SELECT TRIM(CAST(lobbyist_id AS VARCHAR)) AS lob_id,
                           COALESCE(TRY_CAST(date AS DATE), DATE '{ctx.as_of.isoformat()}') AS cdate,
                           COUNT(*) AS cnt,
                           arg_min(TRIM(CAST(filing_uuid AS VARCHAR)), struct_pack(idx := {idx_expr}, fid := TRIM(CAST(filing_uuid AS VARCHAR)))) AS prim_fid,
                           arg_min({idx_expr}, struct_pack(idx := {idx_expr}, fid := TRIM(CAST(filing_uuid AS VARCHAR)))) AS prim_idx,
                           arg_min(COALESCE(CAST(description AS VARCHAR), ''), struct_pack(idx := {idx_expr}, fid := TRIM(CAST(filing_uuid AS VARCHAR)))) AS prim_desc
                    FROM lda_conv
                    WHERE regexp_full_match(TRIM(COALESCE(CAST(lobbyist_id AS VARCHAR), '')), '^[1-9][0-9]{{0,9}}$')
                      AND NULLIF(TRIM(COALESCE(CAST(filing_uuid AS VARCHAR), '')), '') IS NOT NULL
                    GROUP BY lob_id, cdate
                    ORDER BY lob_id ASC, cdate ASC
                    """
                ).fetchall()
                for lob_id, cdate, cnt, prim_fid, prim_idx, prim_desc in conv_rows:
                    if not _LDA_LOBBYIST_ID_RE.fullmatch(str(lob_id)):
                        continue
                    desc = clean_text(prim_desc)[:160]
                    ev_locator = (
                        f"spicy-regs:lobbying_conviction_disclosures@sha256:{conv_pin.sha256}"
                        f"#{compact_json({'conviction_index': int(prim_idx or 0), 'count': int(cnt), 'filing_uuid': str(prim_fid), 'lobbyist_id': str(lob_id)})}"
                    )
                    rel_rows.append({
                        "relationship_type": "lobbyist_conviction_recorded",
                        "subject_kind": "person",
                        "subject_system": "lda_lobbyist",
                        "subject_identifier": str(lob_id),
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": "congressional_institution",
                        "object_identifier": "us-senate",
                        "object_mention_text": None,
                        "valid_from": cdate,
                        "valid_through": cdate,
                        "validity_basis": "stated",
                        "first_observed_on": cdate,
                        "last_observed_on": cdate,
                        "observation_count": int(cnt),
                        "role_detail": f"conviction_summary={desc}" if desc else "lda_conviction_recorded",
                        "asserted_by": LOBBYING_CONVICTION_ASSERTER,
                        "method_version": LOBBYING_TARGETS_METHOD_VERSION,
                        "evidence_locator": ev_locator,
                        "assertion_basis": "publisher_stated",
                        "audience": "publishable",
                        "source_sha256": conv_pin.sha256,
                    })
        finally:
            con.close()

        rel_rows.sort(
            key=lambda r: (
                r["relationship_type"],
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["valid_from"],
            )
        )
        return build_validated_output(
            connector_name=self.name,
            rel_claim_rows=rel_rows,
            judgement_or_queue_rows=jq_rows,
            source_pins=used_pins,
        )


__all__ = [
    "ALLOWED_LOBBYING_TARGETS_PINS",
    "LOBBYING_CONVICTION_ASSERTER",
    "LOBBYING_TARGETS_ACTOR",
    "LOBBYING_TARGETS_ASSERTER",
    "LOBBYING_TARGETS_METHOD_VERSION",
    "LobbyingTargetsConnector",
]
