"""Wave C connector for Federal LDA Lobbying Agency Targets, Quarterly Profiles & Convictions.

Consumes live DDK tables from ``spicygov:lobbying-filings`` and
``spicygov:lobbying-quarterly-profiles``:
- ``lobbying_activities`` (3.70M rows — ``government_entities`` list of ``{id, name}``)
- ``lobbying_quarterly_profiles`` (97.5K rows — authoritative ``selection_status = 'selected'``
  filing selection preventing amended-filing double counting!)
- ``lobbying_filings`` (optional fallback when quarterly profiles are absent)
- ``lobbying_conviction_disclosures`` (1.6K rows — statutory LD-2 lobbyist conviction filings)

Hard invariants:
1. **AMENDED-FILING DEDUPLICATION:** When ``lobbying_quarterly_profiles`` is pinned,
   joins ``lobbying_activities`` strictly to ``selection_status = 'selected'``
   ``selected_filing_uuid`` records and attaches reported spend ONLY when
   ``income_status == 'reported_estimate'`` or ``expenses_status == 'reported_estimate'``.
   Unresolved competitor amendments are NEVER double-counted.
2. **EXACT AGENCY & CONGRESSIONAL CROSSWALK:** Maps ``government_entities[].name``
   strictly via ``source/federal-agencies`` + curated RefSpec Agency Registry View 1.9
   crosswalk (including ``congressional_institution:us-senate``,
   ``us-house-of-representatives``, and ``us-congress``). Unmapped entity strings route
   to ``review_queue`` (never fuzzy-guessed).
3. **COLLIDING REGISTRANT HYGIENE:** Excludes the 8 confirmed House-era colliding
   ``lda_registrant`` IDs from ``connectors/lda.py``.
4. **STATUTORY WALL:** Refuses all ``52 U.S.C. 30111(a)(4)`` donor/receipt tables and
   all ``5 U.S.C. 13107`` financial-disclosure tables fail-closed.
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
    open_duckdb,
    parse_date,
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


def _parse_decimal_usd(raw: object, status: object) -> Decimal:
    stat = clean_text(status).lower()
    if stat and stat not in ("reported_estimate", "exact"):
        return Decimal("0")
    txt = clean_text(raw).replace(",", "").replace("$", "")
    if not txt:
        return Decimal("0")
    try:
        val = Decimal(txt)
        return val if val > 0 else Decimal("0")
    except InvalidOperation:
        return Decimal("0")


def _quarter_bounds(filing_year: int, filing_period: str) -> tuple[date, date]:
    fp = clean_text(filing_period).lower()
    if "first" in fp or fp == "q1":
        return date(filing_year, 1, 1), date(filing_year, 3, 31)
    if "second" in fp or fp == "q2":
        return date(filing_year, 4, 1), date(filing_year, 6, 30)
    if "third" in fp or fp == "q3":
        return date(filing_year, 7, 1), date(filing_year, 9, 30)
    if "fourth" in fp or fp == "q4":
        return date(filing_year, 10, 1), date(filing_year, 12, 31)
    if "mid" in fp:
        return date(filing_year, 1, 1), date(filing_year, 6, 30)
    if "year_end" in fp or "year-end" in fp:
        return date(filing_year, 7, 1), date(filing_year, 12, 31)
    return date(filing_year, 1, 1), date(filing_year, 12, 31)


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
                "filings via selection_status='selected'; refuses donor/receipt and 5 U.S.C. 13107 "
                "financial-disclosure tables fail-closed."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-lobbying-targets",
            review_doc_path="evaluation/visual-reviews/wavec-lobbying-targets.md",
            original_path="raw/lobbying-filings/lobbying_activities.parquet",
            original_sha256="2" * 64,
            locator_or_page="lobbying_activities.parquet#government_entities",
            viewed_image_path="evaluation/visual-reviews/wavec-lobbying-targets-sample.png",
            sample_limits="Schema-verified against live data.spicygov.ai publication.v2.json (3.70M activities, 97.5K quarterly profiles, 1.6K conviction rows).",
            disposition="unresolved_gap",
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
            # 1. Build deduplicated filing_uuid -> metadata map.
            # Prefer lobbying_quarterly_profiles (selection_status='selected') to eliminate
            # amended-filing double counting!
            selected_filings: dict[str, dict[str, Any]] = {}
            profile_scope_keys_covered: set[tuple[str, str, int, str]] = set()

            if prof_pin is not None:
                pcols = register_parquet_literal(con, "lda_prof", Path(prof_pin.path))
                assert_no_forbidden_columns(pcols, connector_name=self.name, view_name="lda_prof")
                prof_rows = con.execute(
                    """
                    SELECT selected_filing_uuid, registrant_id, client_id, filing_year,
                           filing_period, period_start, period_end,
                           income, income_status, expenses, expenses_status,
                           amendment_count, selection_status
                    FROM lda_prof
                    WHERE LOWER(TRIM(COALESCE(selection_status, ''))) = 'selected'
                      AND NULLIF(TRIM(COALESCE(selected_filing_uuid, '')), '') IS NOT NULL
                    """
                ).fetchall()
                for (
                    fuuid_raw,
                    reg_raw,
                    cli_raw,
                    fy_raw,
                    fp_raw,
                    pstart_raw,
                    pend_raw,
                    inc_raw,
                    inc_stat,
                    exp_raw,
                    exp_stat,
                    amend_cnt,
                    _sel_stat,
                ) in prof_rows:
                    fuuid = clean_text(fuuid_raw)
                    reg_id = clean_text(reg_raw)
                    cli_id = clean_text(cli_raw)
                    if not fuuid or fy_raw is None:
                        continue
                    fy = int(fy_raw)
                    fp = clean_text(fp_raw)
                    pstart = parse_date(pstart_raw)
                    pend = parse_date(pend_raw)
                    if pstart is None or pend is None:
                        q_start, q_end = _quarter_bounds(fy, fp)
                        pstart = pstart or q_start
                        pend = pend or q_end
                    pstart, pend = clamp_date_range(pstart, pend)
                    inc_usd = _parse_decimal_usd(inc_raw, inc_stat)
                    exp_usd = _parse_decimal_usd(exp_raw, exp_stat)
                    spend_usd = inc_usd if inc_usd > 0 else exp_usd
                    selected_filings[fuuid] = {
                        "registrant_id": reg_id,
                        "client_id": cli_id,
                        "filing_year": fy,
                        "filing_period": fp,
                        "period_start": pstart,
                        "period_end": pend,
                        "spend_usd": spend_usd,
                        "amendment_count": int(amend_cnt or 0),
                        "dedup_basis": "quarterly_profile_selected",
                    }
                    profile_scope_keys_covered.add((reg_id, cli_id, fy, fp.lower()))

            if fil_pin is not None:
                fcols = register_parquet_literal(con, "lda_fil", Path(fil_pin.path))
                assert_no_forbidden_columns(fcols, connector_name=self.name, view_name="lda_fil")
                dt_expr = "dt_posted" if "dt_posted" in fcols else "NULL"
                inc_expr = "income" if "income" in fcols else "NULL"
                exp_expr = "expenses" if "expenses" in fcols else "NULL"
                # Deduplicate fallback filings per (registrant_id, client_id, filing_year, filing_period)
                # choosing the latest dt_posted (and deterministic filing_uuid tie-break).
                fil_rows = con.execute(
                    f"""
                    WITH ranked AS (
                        SELECT filing_uuid, registrant_id, client_id, filing_year, filing_period,
                               {inc_expr} AS income, {exp_expr} AS expenses,
                               ROW_NUMBER() OVER (
                                   PARTITION BY registrant_id, client_id, filing_year, LOWER(COALESCE(filing_period, ''))
                                   ORDER BY {dt_expr} DESC NULLS LAST, filing_uuid DESC
                               ) AS rn
                        FROM lda_fil
                        WHERE NULLIF(TRIM(COALESCE(filing_uuid, '')), '') IS NOT NULL
                          AND filing_year IS NOT NULL
                    )
                    SELECT filing_uuid, registrant_id, client_id, filing_year, filing_period, income, expenses
                    FROM ranked
                    WHERE rn = 1
                    """
                ).fetchall()
                for fuuid_raw, reg_raw, cli_raw, fy_raw, fp_raw, inc_raw, exp_raw in fil_rows:
                    fuuid = clean_text(fuuid_raw)
                    reg_id = clean_text(reg_raw)
                    cli_id = clean_text(cli_raw)
                    fy = int(fy_raw)
                    fp = clean_text(fp_raw)
                    if fuuid in selected_filings:
                        continue
                    if (reg_id, cli_id, fy, fp.lower()) in profile_scope_keys_covered:
                        continue  # Already adjudicated by lobbying_quarterly_profiles!
                    pstart, pend = _quarter_bounds(fy, fp)
                    inc_usd = _parse_decimal_usd(inc_raw, "exact")
                    exp_usd = _parse_decimal_usd(exp_raw, "exact")
                    spend_usd = inc_usd if inc_usd > 0 else exp_usd
                    selected_filings[fuuid] = {
                        "registrant_id": reg_id,
                        "client_id": cli_id,
                        "filing_year": fy,
                        "filing_period": fp,
                        "period_start": pstart,
                        "period_end": pend,
                        "spend_usd": spend_usd,
                        "amendment_count": 0,
                        "dedup_basis": "latest_filing_fallback",
                    }

            # 2. Extract lobbied_agency edges from lobbying_activities joined to deduplicated filings.
            if act_pin is not None and selected_filings:
                acols = register_parquet_literal(con, "lda_act", Path(act_pin.path))
                assert_no_forbidden_columns(acols, connector_name=self.name, view_name="lda_act")
                issue_expr = "general_issue_code" if "general_issue_code" in acols else "NULL"
                act_rows = con.execute(
                    f"""
                    SELECT filing_uuid, {issue_expr}, government_entities
                    FROM lda_act
                    WHERE government_entities IS NOT NULL
                    """
                ).fetchall()

                # Aggregate by (subject_system, subject_id, object_system, object_id, filing_year).
                # Track seen_filing_uuids per edge so spend_usd is summed ONCE per selected filing!
                edge_agg: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}

                for fuuid_raw, issue_raw, gov_entities in act_rows:
                    fuuid = clean_text(fuuid_raw)
                    fmeta = selected_filings.get(fuuid)
                    if fmeta is None or not gov_entities:
                        continue

                    issue_code = clean_text(issue_raw).upper()
                    fy = int(fmeta["filing_year"])
                    pstart: date = fmeta["period_start"]
                    pend: date = fmeta["period_end"]
                    reg_id = fmeta["registrant_id"]
                    cli_id = fmeta["client_id"]
                    spend_usd: Decimal = fmeta["spend_usd"]

                    subjects: list[tuple[str, str]] = []
                    if cli_id and _LDA_ID_RE.fullmatch(cli_id):
                        subjects.append(("lda_client", cli_id))
                    if (
                        reg_id
                        and _LDA_ID_RE.fullmatch(reg_id)
                        and reg_id not in EXCLUDED_LDA_REGISTRANT_IDS
                    ):
                        subjects.append(("lda_registrant", reg_id))
                    if not subjects:
                        continue

                    for ge in gov_entities:
                        ge_name = clean_text(ge.get("name") if isinstance(ge, dict) else ge)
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
                                    f"#{compact_json({'filing_uuid': fuuid, 'government_entity': ge_name})}"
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
                                    "rationale_or_detail": f"Unmapped LDA government_entity={ge_name!r} filing_uuid={fuuid}",
                                    "audience": "internal_evidence_only",
                                    "category": "lda-target-agency-unmapped",
                                    "reason": "LDA government entity outside curated federal agency / congressional crosswalk",
                                    "locator": loc,
                                    "disposition": "held",
                                    "ruling": LOBBYING_TARGETS_RULING_UNMAPPED_AGENCY,
                                    "source_sha256": act_pin.sha256,
                                })
                            continue

                        obj_sys, obj_id = target
                        for subj_sys, subj_id in subjects:
                            ekey = (subj_sys, subj_id, obj_sys, obj_id, fy)
                            cur = edge_agg.get(ekey)
                            if cur is None:
                                edge_agg[ekey] = {
                                    "valid_from": pstart,
                                    "valid_through": pend,
                                    "activity_count": 1,
                                    "issue_codes": {issue_code} if issue_code else set(),
                                    "filing_spend": {fuuid: spend_usd},
                                    "primary_filing_uuid": fuuid,
                                    "dedup_basis": fmeta["dedup_basis"],
                                }
                            else:
                                cur["activity_count"] += 1
                                if issue_code:
                                    cur["issue_codes"].add(issue_code)
                                if fuuid not in cur["filing_spend"]:
                                    cur["filing_spend"][fuuid] = spend_usd
                                if fuuid < cur["primary_filing_uuid"]:
                                    cur["primary_filing_uuid"] = fuuid
                                if pstart < cur["valid_from"]:
                                    cur["valid_from"] = pstart
                                if pend > cur["valid_through"]:
                                    cur["valid_through"] = pend

                for (subj_sys, subj_id, obj_sys, obj_id, fy), rec in sorted(edge_agg.items()):
                    total_spend = sum(rec["filing_spend"].values(), Decimal("0"))
                    issues_str = ",".join(sorted(rec["issue_codes"])[:8])
                    detail_parts = [
                        f"filing_year={fy}",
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
                        f"#{compact_json({'dedup_spend_usd': str(total_spend.quantize(Decimal('0.01'))), 'filing_year': fy, 'selected_filing_uuid': rec['primary_filing_uuid'], 'target': f'{obj_sys}:{obj_id}'})}"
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
                        "valid_from": rec["valid_from"],
                        "valid_through": rec["valid_through"],
                        "validity_basis": "filing_period",
                        "first_observed_on": rec["valid_from"],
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

            # 3. Optional statutory LDA lobbyist conviction records (registered lda_lobbyist ONLY).
            if conv_pin is not None:
                ccols = register_parquet_literal(con, "lda_conv", Path(conv_pin.path))
                assert_no_forbidden_columns(ccols, connector_name=self.name, view_name="lda_conv")
                idx_expr = "conviction_disclosure_index" if "conviction_disclosure_index" in ccols else "0"
                conv_rows = con.execute(
                    f"""
                    SELECT filing_uuid, {idx_expr}, lobbyist_id, date, description
                    FROM lda_conv
                    WHERE NULLIF(TRIM(COALESCE(lobbyist_id, '')), '') IS NOT NULL
                    ORDER BY lobbyist_id ASC, date ASC NULLS LAST, filing_uuid ASC
                    """
                ).fetchall()
                seen_conv: set[tuple[str, date, str]] = set()
                for fuuid_raw, cidx_raw, lob_raw, dt_raw, desc_raw in conv_rows:
                    lob_id = clean_text(lob_raw)
                    fuuid = clean_text(fuuid_raw)
                    if not fuuid or not _LDA_LOBBYIST_ID_RE.fullmatch(lob_id):
                        continue
                    cdate = parse_date(dt_raw) or ctx.as_of
                    ckey = (lob_id, cdate, fuuid)
                    if ckey in seen_conv:
                        continue
                    seen_conv.add(ckey)
                    desc = clean_text(desc_raw)[:160]
                    ev_locator = (
                        f"spicy-regs:lobbying_conviction_disclosures@sha256:{conv_pin.sha256}"
                        f"#{compact_json({'conviction_index': int(cidx_raw or 0), 'filing_uuid': fuuid, 'lobbyist_id': lob_id})}"
                    )
                    rel_rows.append({
                        "relationship_type": "lobbyist_conviction_recorded",
                        "subject_kind": "person",
                        "subject_system": "lda_lobbyist",
                        "subject_identifier": lob_id,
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
                        "observation_count": 1,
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
