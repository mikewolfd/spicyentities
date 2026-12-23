"""Unit tests for the FAC 2025 single-audit bridge connector (`connectors/fac.py`)."""

from __future__ import annotations

from datetime import date
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
    validate_arrow_table_schema,
    validate_connector_registration,
)
from spicyentities.connectors.fac import (
    FAC_METHOD_EIN,
    FAC_METHOD_SPLIT,
    FAC_QUEUE_RULING,
    FacSingleAuditConnector,
    _connect_duckdb,
)


def _write_pin(path: Path, payload: bytes, *, system: str = "sam") -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=sha256(payload).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope="Synthetic FAC 2025 test cohort",
    )


def _write_base_tables(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    orgs_path = root / "organizations.parquet"
    ids_path = root / "entity-identifiers.parquet"
    labels_path = root / "entity-labels.parquet"

    pq.write_table(
        pa.table({
            "org_id": [
                "org-sam-clean",
                "org-sam-split",
                "org-ipeds-split",
                "org-sam-bare-ein",
                "org-ipeds-diff-name",
                "org-sam-conflict-ein",
                "org-sam-internal",
            ],
            "canonical_name": [
                "Metro Civic Research Inc",
                "Northern State University",
                "Northern State University",
                "River Valley Institute",
                "Completely Different College",
                "Conflict Hospital Corp",
                "Internal Restricted Org",
            ],
            "org_kind": [
                "sam_registrant",
                "sam_registrant",
                "ipeds_institution",
                "sam_registrant",
                "ipeds_institution",
                "sam_registrant",
                "sam_registrant",
            ],
            "state": ["VA", "OH", "OH", "TX", "CA", "NY", "VA"],
            "status": ["active"] * 7,
            "audience": [
                "publishable",
                "publishable",
                "publishable",
                "publishable",
                "publishable",
                "publishable",
                "internal_evidence_only",
            ],
        }),
        orgs_path,
    )

    pq.write_table(
        pa.table({
            "entity_kind": ["organization"] * 9,
            "org_id": [
                "org-sam-clean",
                "org-sam-split",
                "org-ipeds-split",
                "org-ipeds-split",
                "org-sam-bare-ein",
                "org-ipeds-diff-name",
                "org-ipeds-diff-name",
                "org-sam-conflict-ein",
                "org-sam-conflict-ein",
            ],
            "source_system": [
                "sam",
                "sam",
                "ipeds_unitid",
                "ein",
                "sam",
                "ipeds_unitid",
                "ein",
                "sam",
                "ein",
            ],
            "source_identifier": [
                "A1B2C3D4E5F6",
                "B2C3D4E5F6G7",
                "204796",
                "316025986",
                "C3D4E5F6G7H8",
                "110635",
                "751234567",
                "D4E5F6G7H8J9",
                "139999888",
            ],
            "is_primary": [True, True, True, False, True, True, False, True, False],
            "valid_from": pa.array([None] * 9, type=pa.date32()),
            "valid_through": pa.array([None] * 9, type=pa.date32()),
        }),
        ids_path,
    )

    pq.write_table(
        pa.table({
            "entity_kind": ["organization"],
            "entity_id": ["org-ipeds-split"],
            "label_kind": ["alias"],
            "label": ["Northern State University Main Campus"],
        }),
        labels_path,
    )
    return {
        "linked/organizations": orgs_path,
        "linked/entity-identifiers": ids_path,
        "linked/entity-labels": labels_path,
    }


def test_fac_registration_and_duckdb_memory_limit() -> None:
    connector = FacSingleAuditConnector()
    assert isinstance(connector, ConnectorSpec)
    assert validate_connector_registration(connector) == []

    con = _connect_duckdb()
    try:
        mem = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
        assert "1.8" in str(mem) or "2" in str(mem) or "2000" in str(mem) or "GiB" in str(mem)
        assert int(threads) == 3
    finally:
        con.close()


def test_fac_extract_enforces_all_guards_and_glob_safe_paths(tmp_path: Path) -> None:
    # Include glob metacharacters in directory path to prove glob-safe Parquet reads.
    glob_dir = tmp_path / "base[fac]_star*"
    base_tables = _write_base_tables(glob_dir)

    csv_text = "\n".join([
        ",".join([
            "report_id",
            "audit_year",
            "fac_accepted_date",
            "fy_start_date",
            "fy_end_date",
            "auditee_uei",
            "auditee_ein",
            "auditor_ein",
            "is_public",
            "resubmission_status",
            "resubmission_version",
            "is_multiple_eins",
            "is_additional_ueis",
            "is_secondary_auditors",
            "auditee_name",
            "auditee_state",
        ]),
        # 1) Clean EIN attachment on existing publishable SAM entity
        "RPT-CLEAN,2025,2025-10-01,2024-07-01,2025-06-30,A1B2C3D4E5F6,541234567,991122334,t,most_recent,1,No,No,No,Metro Civic Research Inc,VA",
        # 2) Corroborated IPEDS vs SAM split (same UEI+name+state+EIN)
        "RPT-SPLIT,2025,2025-10-02,2024-07-01,2025-06-30,B2C3D4E5F6G7,316025986,881122334,t,most_recent,1,f,f,f,Northern State University,OH",
        # 3) Bare EIN overlap with completely different name & state -> NEVER merge, route to review_queue!
        "RPT-BARE-EIN,2025,2025-10-03,2024-07-01,2025-06-30,C3D4E5F6G7H8,751234567,771122334,t,most_recent,1,No,No,No,River Valley Institute,TX",
        # 4) Nonpublic report -> strictly excluded
        "RPT-NONPUBLIC,2025,2025-10-04,2024-07-01,2025-06-30,A1B2C3D4E5F6,541234567,991122334,f,most_recent,1,No,No,No,Metro Civic Research Inc,VA",
        # 5) Superseded report -> strictly excluded
        "RPT-SUPERSEDED,2025,2025-10-05,2024-07-01,2025-06-30,A1B2C3D4E5F6,541234567,991122334,t,superseded,0,No,No,No,Metro Civic Research Inc,VA",
        # 6) Self-audit (auditor_ein == auditee_ein) -> dropped & held in review_queue
        "RPT-SELF-AUDIT,2025,2025-10-06,2024-07-01,2025-06-30,E5F6G7H8J9K1,223344556,223344556,t,most_recent,1,No,No,No,Self Audit Corp,MA",
        # 7) Multi-UEI companion flag -> NEVER Cartesian-join, held in review_queue
        "RPT-MULTI-UEI,2025,2025-10-07,2024-07-01,2025-06-30,F6G7H8J9K1L2,334455667,661122334,t,most_recent,1,No,t,No,Multi UEI System,NY",
        # 8) Multi-EIN companion flag -> NEVER Cartesian-join, held in review_queue
        "RPT-MULTI-EIN,2025,2025-10-08,2024-07-01,2025-06-30,G7H8J9K1L2M3,445566778,551122334,t,most_recent,1,Yes,No,No,Multi EIN System,NY",
        # 9) Existing catalog EIN conflict -> held in review_queue, not overwritten
        "RPT-CONFLICT,2025,2025-10-09,2024-07-01,2025-06-30,D4E5F6G7H8J9,138888777,441122334,t,most_recent,1,No,No,No,Conflict Hospital Corp,NY",
    ]) + "\n"

    pin = _write_pin(tmp_path / "inputs[1]" / "general.csv", csv_text.encode("utf-8"))
    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"fac_general": pin},
    )
    output = FacSingleAuditConnector().extract(ctx)

    # Validate exact 5-table Arrow schemas.
    validate_arrow_table_schema(output.entity_obs, ENTITY_OBS_SCHEMA, label="fac.entity_obs")
    validate_arrow_table_schema(output.id_claim, ID_CLAIM_SCHEMA, label="fac.id_claim")
    validate_arrow_table_schema(output.rel_claim, REL_CLAIM_SCHEMA, label="fac.rel_claim")
    validate_arrow_table_schema(output.label_claim, LABEL_CLAIM_SCHEMA, label="fac.label_claim")
    validate_arrow_table_schema(output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="fac.jq")

    assert output.entity_obs.num_rows == 0
    assert output.rel_claim.num_rows == 0

    # Check non-merge EIN attachments (clean + split SAM + bare-EIN SAM; NEVER self-audit, multi-ID, or conflict).
    id_rows = output.id_claim.to_pylist()
    attached_pairs = {(r["anchor_identifier"], r["source_identifier"]) for r in id_rows}
    assert ("A1B2C3D4E5F6", "541234567") in attached_pairs
    assert ("B2C3D4E5F6G7", "316025986") in attached_pairs
    assert ("C3D4E5F6G7H8", "751234567") in attached_pairs
    # Self-audit, multi-UEI, multi-EIN, and conflicting EIN must NEVER attach.
    assert not any(r["anchor_identifier"] in {"E5F6G7H8J9K1", "F6G7H8J9K1L2", "G7H8J9K1L2M3", "D4E5F6G7H8J9"} for r in id_rows)
    assert all(r["source_system"] == "ein" and r["is_primary"] is False for r in id_rows)
    assert all(r["method_version"] == FAC_METHOD_EIN for r in id_rows)

    jq_rows = output.judgement_or_queue.to_pylist()
    judgements = [r for r in jq_rows if r["record_kind"] == "judgement"]
    queues = [r for r in jq_rows if r["record_kind"] == "review_queue"]

    # Exactly 1 corroborated IPEDS vs SAM split judgement (and ZERO EIN endpoints in judgements!).
    assert len(judgements) == 1
    assert judgements[0]["left_source_system"] == "sam"
    assert judgements[0]["left_source_identifier"] == "B2C3D4E5F6G7"
    assert judgements[0]["right_source_system"] == "ipeds_unitid"
    assert judgements[0]["right_source_identifier"] == "204796"
    assert judgements[0]["verdict_or_proposed"] == "positive"
    assert judgements[0]["method_version"] == FAC_METHOD_SPLIT
    assert all(
        j["left_source_system"] != "ein" and j["right_source_system"] != "ein"
        for j in judgements
    )

    # Verify queue holds: self-audit, multi-UEI, multi-EIN, EIN conflict, AND bare-EIN split!
    categories = {q["category"] for q in queues}
    assert "fac-self-audit-held" in categories
    assert "fac-multi-id-held" in categories
    assert "fac-ein-conflict-held" in categories
    assert "fac-split-bare-ein-held" in categories
    assert all(q["disposition"] == "held" and q["ruling"] == FAC_QUEUE_RULING for q in queues)
    # Nonpublic & superseded reports never leak into queue or claims.
    assert not any("RPT-NONPUBLIC" in (q["locator"] or "") or "RPT-SUPERSEDED" in (q["locator"] or "") for q in queues)


def test_fac_rejects_tampered_pin_digest(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    p = tmp_path / "general.csv"
    p.write_text("report_id\n1\n", encoding="utf-8")
    bad_pin = ConnectorInputPin(
        system="sam",
        provenance="retained",
        path=p,
        sha256="f" * 64,
        observed_at="2026-12-23T00:00:00Z",
        scope="Tampered pin test",
    )
    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"fac_general": bad_pin},
    )
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        FacSingleAuditConnector().extract(ctx)
