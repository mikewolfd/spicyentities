"""Unit tests for the FDP Clearinghouse university UEI connector (`connectors/fdp.py`)."""

from __future__ import annotations

from datetime import date
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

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
from spicyentities.connectors.fdp import (
    FDP_METHOD_VERSION,
    FDP_QUEUE_RULING,
    FdpClearinghouseConnector,
    _connect_duckdb,
    is_separate_foundation,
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
        scope="Synthetic FDP Clearinghouse test roster",
    )


def _write_base_higher_ed(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    orgs_path = root / "organizations.parquet"
    ids_path = root / "entity-identifiers.parquet"
    labels_path = root / "entity-labels.parquet"

    pq.write_table(
        pa.table({
            "org_id": [
                "org-suny-sys",
                "org-suny-rf",
                "org-univ-ipeds",
                "org-univ-sam",
                "org-bare-name",
                "org-campus-foundation",
            ],
            "canonical_name": [
                "State University of New York",
                "Research Foundation for the State University of New York",
                "Midwest Tech University",
                "Midwest Tech University",
                "Plain Name College",
                "Midwest Tech University Foundation",
            ],
            "org_kind": [
                "ipeds_system",
                "sam_registrant",
                "ipeds_institution",
                "sam_registrant",
                "ipeds_institution",
                "sam_registrant",
            ],
            "state": ["NY", "NY", "IL", "IL", "PA", "IL"],
            "domain": [
                "suny.edu",
                "rfsuny.org",
                "midwesttech.edu",
                "midwesttech.edu",
                "plainname.edu",
                "midwesttechfoundation.org",
            ],
            "status": ["active"] * 6,
            "audience": ["publishable"] * 6,
        }),
        orgs_path,
    )

    pq.write_table(
        pa.table({
            "entity_kind": ["organization"] * 7,
            "org_id": [
                "org-suny-sys",
                "org-suny-rf",
                "org-univ-ipeds",
                "org-univ-ipeds",
                "org-univ-sam",
                "org-bare-name",
                "org-campus-foundation",
            ],
            "source_system": [
                "ipeds_system",
                "sam",
                "ipeds_unitid",
                "opeid",
                "sam",
                "ipeds_unitid",
                "sam",
            ],
            "source_identifier": [
                "136020",
                "RFSUNY999999",
                "145637",
                "00177500",
                "MWTECH111111",
                "214777",
                "MWFNDN222222",
            ],
            "is_primary": [True, True, True, False, True, True, True],
            "valid_through": pa.array([None] * 7, type=pa.date32()),
        }),
        ids_path,
    )

    pq.write_table(
        pa.table({
            "entity_kind": ["organization"],
            "entity_id": ["org-suny-sys"],
            "label_kind": ["short"],
            "label": ["SUNY"],
        }),
        labels_path,
    )
    return {
        "linked/organizations": orgs_path,
        "linked/entity-identifiers": ids_path,
        "linked/entity-labels": labels_path,
    }


def test_fdp_registration_and_foundation_detector() -> None:
    connector = FdpClearinghouseConnector()
    assert isinstance(connector, ConnectorSpec)
    assert validate_connector_registration(connector) == []

    assert is_separate_foundation("Research Foundation for the State University of New York") is True
    assert is_separate_foundation("Midwest Tech University Foundation") is True
    assert is_separate_foundation("State University of New York") is False
    assert is_separate_foundation("Midwest Tech University") is False

    con = _connect_duckdb()
    try:
        threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
        assert int(threads) == 3
    finally:
        con.close()


def test_fdp_suny_missing_uei_aliases_and_strict_foundation_isolation(tmp_path: Path) -> None:
    glob_dir = tmp_path / "fdp[1]_star*"
    base_tables = _write_base_higher_ed(glob_dir / "base")

    csv_text = "\n".join([
        "uei,fdp_id,legal_name,common_name,state,domain,opeid,ipeds_unitid,ror_id,status,organization_type",
        # 1) SUNY missing UEI -> attaches id_claim onto org-suny-sys + emits aliases; NEVER touches RF SUNY!
        "SUNY12345678,FDP-SUNY,The State University of New York,SUNY System,NY,suny.edu,,,,active,university",
        # 2) Corroborated university split (SAM + IPEDS with OPEID & domain) -> positive judgement + common_name alias
        "MWTECH111111,FDP-MWT,Midwest Tech University,Midwest Tech,IL,midwesttech.edu,00177500,145637,,active,university",
        # 3) Foundation propagation trap: separate Research Foundation trying to match SUNY campus -> BLOCKED!
        "RFSUNY999999,FDP-RF,Research Foundation for the State University of New York,SUNY Research Foundation,NY,suny.edu,,,,active,research_foundation",
        # 4) Separate foundation UEI paired with campus IPEDS UnitID -> STRICTLY BLOCKED!
        "MWFNDN222222,FDP-MWF,Midwest Tech University Foundation,Midwest Tech,IL,midwesttech.edu,,145637,,active,foundation",
        # 5) Bare name-only match (no domain/OPEID/IPEDS/ROR corroboration) -> HELD in review_queue!
        "PLNCLL999999,FDP-PLAIN,Plain Name College,Plain College,PA,,,,,active,university",
        # 6) Invalid UEI grammar (contains forbidden letter O) -> HELD in review_queue!
        "MWFOUND22222,FDP-BAD,Invalid UEI College,Invalid UEI,PA,,,,,active,university",
    ]) + "\n"

    pin = _write_pin(glob_dir / "fdp_roster.csv", csv_text.encode("utf-8"))
    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"fdp_roster": pin},
    )
    output = FdpClearinghouseConnector().extract(ctx)

    validate_arrow_table_schema(output.entity_obs, ENTITY_OBS_SCHEMA, label="fdp.entity_obs")
    validate_arrow_table_schema(output.id_claim, ID_CLAIM_SCHEMA, label="fdp.id_claim")
    validate_arrow_table_schema(output.rel_claim, REL_CLAIM_SCHEMA, label="fdp.rel_claim")
    validate_arrow_table_schema(output.label_claim, LABEL_CLAIM_SCHEMA, label="fdp.label_claim")
    validate_arrow_table_schema(output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="fdp.jq")

    # 1) SUNY missing UEI attached onto ipeds_system:136020!
    id_rows = output.id_claim.to_pylist()
    assert len(id_rows) == 1
    assert id_rows[0]["anchor_system"] == "ipeds_system"
    assert id_rows[0]["anchor_identifier"] == "136020"
    assert id_rows[0]["source_system"] == "sam"
    assert id_rows[0]["source_identifier"] == "SUNY12345678"
    assert id_rows[0]["is_primary"] is False
    assert id_rows[0]["method_version"] == FDP_METHOD_VERSION

    # 2) common_name / legal_name aliases emitted cleanly (ZERO foundation labels propagated to campuses!).
    lbl_rows = output.label_claim.to_pylist()
    labels_by_anchor = {(r["anchor_identifier"], r["label"]) for r in lbl_rows}
    assert ("136020", "SUNY System") in labels_by_anchor
    assert ("136020", "The State University of New York") in labels_by_anchor
    assert ("145637", "Midwest Tech") in labels_by_anchor
    assert not any("foundation" in r["label"].lower() for r in lbl_rows if r["anchor_identifier"] in {"136020", "145637"})

    # 3) Corroborated SAM <-> IPEDS positive judgement ONLY for Midwest Tech University (NEVER foundations!).
    jq_rows = output.judgement_or_queue.to_pylist()
    judgements = [r for r in jq_rows if r["record_kind"] == "judgement"]
    queues = [r for r in jq_rows if r["record_kind"] == "review_queue"]

    assert len(judgements) == 1
    assert judgements[0]["left_source_system"] == "sam"
    assert judgements[0]["left_source_identifier"] == "MWTECH111111"
    assert judgements[0]["right_source_system"] == "ipeds_unitid"
    assert judgements[0]["right_source_identifier"] == "145637"
    assert judgements[0]["verdict_or_proposed"] == "positive"

    # Foundation propagation, bare name-only matches, & invalid UEIs are strictly held!
    held_by_uei = {q["left_source_identifier"]: q for q in queues}
    assert "MWFNDN222222" in held_by_uei
    assert held_by_uei["MWFNDN222222"]["category"] == "fdp-foundation-blocked"
    assert held_by_uei["MWFNDN222222"]["right_source_system"] is None
    assert held_by_uei["MWFNDN222222"]["right_source_identifier"] is None
    assert "ipeds_unitid:145637" in (held_by_uei["MWFNDN222222"]["rationale_or_detail"] or "")
    assert "RFSUNY999999" in held_by_uei
    assert held_by_uei["RFSUNY999999"]["category"] == "fdp-foundation-blocked"
    assert held_by_uei["RFSUNY999999"]["right_source_system"] is None
    assert held_by_uei["RFSUNY999999"]["right_source_identifier"] is None
    assert "ipeds_system:136020" in (held_by_uei["RFSUNY999999"]["rationale_or_detail"] or "")
    assert "PLNCLL999999" in held_by_uei
    assert held_by_uei["PLNCLL999999"]["category"] == "fdp-uncorroborated-name-held"
    assert "MWFOUND22222" in held_by_uei
    assert held_by_uei["MWFOUND22222"]["category"] == "fdp-invalid-uei-held"
    assert all(q["disposition"] == "held" and q["ruling"] == FDP_QUEUE_RULING for q in queues)


def test_fdp_p2_conflicting_existing_sam_uei_held_in_review_queue(tmp_path: Path) -> None:
    """P2-1 regression: target university already holding a different SAM UEI routes to review_queue."""
    base_dir = tmp_path / "base"
    base_dir.mkdir()
    orgs_path = base_dir / "organizations.parquet"
    ids_path = base_dir / "entity-identifiers.parquet"
    labels_path = base_dir / "entity-labels.parquet"

    pq.write_table(
        pa.table({
            "org_id": ["org-pacific"],
            "canonical_name": ["Pacific Tech University"],
            "org_kind": ["ipeds_institution"],
            "state": ["CA"],
            "domain": ["pacifictech.edu"],
            "status": ["active"],
            "audience": ["publishable"],
        }),
        orgs_path,
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["organization", "organization"],
            "org_id": ["org-pacific", "org-pacific"],
            "source_system": ["ipeds_unitid", "sam"],
            "source_identifier": ["190001", "EXSTNG111111"],
            "is_primary": [True, False],
            "valid_through": pa.array([None, None], type=pa.date32()),
        }),
        ids_path,
    )
    pq.write_table(
        pa.table({
            "entity_kind": pa.array([], type=pa.string()),
            "entity_id": pa.array([], type=pa.string()),
            "label_kind": pa.array([], type=pa.string()),
            "label": pa.array([], type=pa.string()),
        }),
        labels_path,
    )

    csv_text = "\n".join([
        "uei,fdp_id,legal_name,common_name,state,domain,opeid,ipeds_unitid,ror_id,status,organization_type",
        "NEWUE1222222,FDP-PAC,Pacific Tech University,Pacific Tech,CA,pacifictech.edu,,190001,,active,university",
    ]) + "\n"
    pin = _write_pin(tmp_path / "fdp.csv", csv_text.encode("utf-8"))

    out = FdpClearinghouseConnector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 23),
            base_tables={
                "linked/organizations": orgs_path,
                "linked/entity-identifiers": ids_path,
                "linked/entity-labels": labels_path,
            },
            scratch_dir=tmp_path / "scratch",
            input_pins={"fdp_roster": pin},
        )
    )
    assert out.id_claim.num_rows == 0
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["record_kind"] == "review_queue"
    assert jq[0]["category"] == "fdp-conflicting-uei-held"
    assert jq[0]["disposition"] == "held"
    assert jq[0]["ruling"] == FDP_QUEUE_RULING
