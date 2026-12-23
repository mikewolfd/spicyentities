"""Unit tests for the IRS Form 990 Schedule R 1-archive local canary connector & Wave 2D hygiene."""

from __future__ import annotations

import json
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
from spicyentities.connectors.schedule_r_canary import (
    CANARY_ARCHIVE_SHA256,
    MAX_CANARY_ARCHIVES,
    SCHEDULE_R_ASSERTER,
    SCHEDULE_R_QUEUE_RULING,
    SCHEDULE_R_VISUAL_REVIEW_REF,
    ScheduleRCanaryConnector,
    _connect_duckdb,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
STREAM_2D_FRAGMENT = REPO_ROOT / "src" / "spicyentities" / "connectors" / "fragments" / "stream_2d.json"


def _pin_parquet(path: Path, table: pa.Table, *, system: str = "ein") -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope="1-archive Schedule R 2023 canary test fixture",
    )


def _write_base_orgs(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    orgs_path = root / "organizations.parquet"
    ids_path = root / "entity-identifiers.parquet"

    pq.write_table(
        pa.table({
            "org_id": ["org-filer", "org-exempt-rel", "org-controlled-corp", "org-wrong-domicile"],
            "canonical_name": [
                "Whites Residential Services Inc",
                "Compass Rose Academy",
                "Controlled Services Corp",
                "Mismatched Domicile LLC",
            ],
            "state": ["IN", "IN", "IN", "CA"],
            "status": ["active"] * 4,
            "audience": ["publishable"] * 4,
        }),
        orgs_path,
    )

    pq.write_table(
        pa.table({
            "entity_kind": ["organization"] * 8,
            "org_id": [
                "org-filer",
                "org-filer",
                "org-exempt-rel",
                "org-exempt-rel",
                "org-controlled-corp",
                "org-controlled-corp",
                "org-wrong-domicile",
                "org-wrong-domicile",
            ],
            "source_system": ["sam", "ein", "sam", "ein", "sam", "ein", "sam", "ein"],
            "source_identifier": [
                "FILER1111111",
                "350883520",
                "EXMPT2222222",
                "843803269",
                "CTRLD3333333",
                "461234567",
                "WRONG4444444",
                "771234567",
            ],
            "is_primary": [True, False, True, False, True, False, True, False],
            "valid_through": pa.array([None] * 8, type=pa.date32()),
        }),
        ids_path,
    )
    return {"linked/organizations": orgs_path, "linked/entity-identifiers": ids_path}


def test_schedule_r_canary_visual_review_fragment_and_memory_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connector = ScheduleRCanaryConnector()
    assert isinstance(connector, ConnectorSpec)
    assert connector.raw_visual_review_ref == SCHEDULE_R_VISUAL_REVIEW_REF
    assert connector.raw_visual_review_ref.ticket_id == "ss-ff6a"
    assert connector.raw_visual_review_ref.original_sha256 == CANARY_ARCHIVE_SHA256
    assert MAX_CANARY_ARCHIVES == 1
    assert "ipeds_system" in connector.identifier_systems

    frag = json.loads(STREAM_2D_FRAGMENT.read_text(encoding="utf-8"))
    guards_frag = frag["guards_py"]
    for rel in connector.relationship_types:
        assert rel in guards_frag["RELATIONSHIP_TYPES"]
    assert SCHEDULE_R_ASSERTER in guards_frag["RELATIONSHIP_ASSERTERS"]
    assert guards_frag["RELATIONSHIP_ASSERTERS"][SCHEDULE_R_ASSERTER] == "irs990_schedule_r"
    assert SCHEDULE_R_QUEUE_RULING in frag["rulings_py"]["RULINGS"]

    # Simulate 2-INT merge of stream_2d.json -> validate_connector_registration returns []!
    import spicyentities.connector_spec as cspec

    merged_rels = dict(cspec.RELATIONSHIP_TYPES)
    for k, (subjs, objs) in guards_frag["RELATIONSHIP_TYPES"].items():
        merged_rels[k] = (tuple(subjs), tuple(objs))
    merged_asserters = {**cspec.RELATIONSHIP_ASSERTERS, **guards_frag["RELATIONSHIP_ASSERTERS"]}
    monkeypatch.setattr(cspec, "RELATIONSHIP_TYPES", merged_rels)
    monkeypatch.setattr(cspec, "RELATIONSHIP_ASSERTERS", merged_asserters)
    assert validate_connector_registration(connector) == []

    con = _connect_duckdb()
    try:
        threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
        assert int(threads) == 3
    finally:
        con.close()


def test_schedule_r_canary_ein_hygiene_scope_isolation_and_directed_predicates(tmp_path: Path) -> None:
    glob_dir = tmp_path / "sched_r[canary]_star*"
    base_tables = _write_base_orgs(glob_dir / "base")

    canary_loc = json.dumps({"archive_sha256": f"sha256:{CANARY_ARCHIVE_SHA256}"})
    in_native = '{"tag":"{http://www.irs.gov/efile}LegalDomicileStateCd","tail":"","text":"IN"}'

    filings_tbl = pa.table({
        "filing_id": ["202300109349300065"],
        "ein": ["350883520"],
        "organization_name": ["Whites Residential Services Inc"],
        "tax_year": ["2021"],  # 2021 tax year inside 2023 submission batch!
        "tax_period_begin": ["2021-01-01"],
        "tax_period_end": ["2021-12-31"],
        "submission_year": [2023],
    })

    sr_rows = [
        # 1) Part II corroborated EIN + name + domicile, controlled=False -> affiliated_exempt_org (publishable!)
        {
            "filing_id": "202300109349300065",
            "ein": "350883520",
            "part": "II",
            "source_element": "IdRelatedTaxExemptOrgGrp",
            "organization_name": "Compass Rose Academy",
            "related_ein_raw": "843803269",
            "related_ein_status": "reported",
            "exempt_code_section_raw": "501C3",
            "controlled_organization": False,
            "entry_ordinal": 1,
            "native_entry_json": in_native,
            "source_locator_json": canary_loc,
        },
        # 2) Part IV corroborated EIN + name + domicile, controlled=True -> controlled_by_exempt_org (related -> filer!)
        {
            "filing_id": "202300109349300065",
            "ein": "350883520",
            "part": "IV",
            "source_element": "IdRelatedOrgTxblCorpTrGrp",
            "organization_name": "Controlled Services Corp",
            "related_ein_raw": "461234567",
            "related_ein_status": "reported",
            "exempt_code_section_raw": None,
            "controlled_organization": True,
            "entry_ordinal": 2,
            "native_entry_json": in_native,
            "source_locator_json": canary_loc,
        },
        # 3) Part III partnership, EIN absent (5,080 bucket), controlled=None -> related_taxable_org to org_mention!
        {
            "filing_id": "202300109349300065",
            "ein": "350883520",
            "part": "III",
            "source_element": "IdRelatedOrgTxblPartnershipGrp",
            "organization_name": "Wabash Solar Partners LP",
            "related_ein_raw": None,
            "related_ein_status": "absent",
            "exempt_code_section_raw": None,
            "controlled_organization": None,
            "entry_ordinal": 3,
            "native_entry_json": in_native,
            "source_locator_json": canary_loc,
        },
        # 4) Self-filer EIN (34 bucket) -> stripped from EIN resolution, routed to org_mention + audit queue hold!
        {
            "filing_id": "202300109349300065",
            "ein": "350883520",
            "part": "II",
            "source_element": "IdRelatedTaxExemptOrgGrp",
            "organization_name": "Whites Political Action Committee",
            "related_ein_raw": "350883520",
            "related_ein_status": "same_as_filer",
            "exempt_code_section_raw": "527",
            "controlled_organization": False,
            "entry_ordinal": 4,
            "native_entry_json": in_native,
            "source_locator_json": canary_loc,
        },
        # 5) All-zero EIN 000000000 (7 bucket) -> stripped + org_mention + audit queue hold!
        {
            "filing_id": "202300109349300065",
            "ein": "350883520",
            "part": "II",
            "source_element": "IdRelatedTaxExemptOrgGrp",
            "organization_name": "Zero EIN Affiliate Org",
            "related_ein_raw": "000000000",
            "related_ein_status": "all_zero",
            "exempt_code_section_raw": "501C3",
            "controlled_organization": False,
            "entry_ordinal": 5,
            "native_entry_json": in_native,
            "source_locator_json": canary_loc,
        },
        # 6) All-nines EIN 999999999 (2 bucket) -> stripped + org_mention + audit queue hold!
        {
            "filing_id": "202300109349300065",
            "ein": "350883520",
            "part": "II",
            "source_element": "IdRelatedTaxExemptOrgGrp",
            "organization_name": "City of Rahway",
            "related_ein_raw": "999999999",
            "related_ein_status": "all_nines",
            "exempt_code_section_raw": "501C3",
            "controlled_organization": False,
            "entry_ordinal": 6,
            "native_entry_json": in_native,
            "source_locator_json": canary_loc,
        },
        # 7) EIN+name match BUT domicile state disagrees (IN vs CA) -> NEVER bare EIN resolve, routes to org_mention!
        {
            "filing_id": "202300109349300065",
            "ein": "350883520",
            "part": "IV",
            "source_element": "IdRelatedOrgTxblCorpTrGrp",
            "organization_name": "Mismatched Domicile LLC",
            "related_ein_raw": "771234567",
            "related_ein_status": "reported",
            "exempt_code_section_raw": None,
            "controlled_organization": False,
            "entry_ordinal": 7,
            "native_entry_json": in_native,
            "source_locator_json": canary_loc,
        },
        # 8) Part V dollar transaction -> STRICTLY EXCLUDED (zero dollar flows in spicyentities!)
        {
            "filing_id": "202300109349300065",
            "ein": "350883520",
            "part": "V",
            "source_element": "TransactionsRelatedOrgGrp",
            "organization_name": "Compass Rose Academy",
            "related_ein_raw": None,
            "related_ein_status": "absent",
            "exempt_code_section_raw": None,
            "controlled_organization": None,
            "entry_ordinal": 8,
            "native_entry_json": in_native,
            "source_locator_json": canary_loc,
        },
        # 9) Part VI unrelated partnership -> STRICTLY EXCLUDED!
        {
            "filing_id": "202300109349300065",
            "ein": "350883520",
            "part": "VI",
            "source_element": "UnrelatedOrgTxblPartnershipGrp",
            "organization_name": "Unrelated Ventures LP",
            "related_ein_raw": "991234567",
            "related_ein_status": "reported",
            "exempt_code_section_raw": None,
            "controlled_organization": None,
            "entry_ordinal": 9,
            "native_entry_json": in_native,
            "source_locator_json": canary_loc,
        },
    ]

    sr_tbl = pa.Table.from_pylist(
        sr_rows,
        schema=pa.schema([
            pa.field("filing_id", pa.string()),
            pa.field("ein", pa.string()),
            pa.field("part", pa.string()),
            pa.field("source_element", pa.string()),
            pa.field("organization_name", pa.string()),
            pa.field("related_ein_raw", pa.string()),
            pa.field("related_ein_status", pa.string()),
            pa.field("exempt_code_section_raw", pa.string()),
            pa.field("controlled_organization", pa.bool_()),
            pa.field("entry_ordinal", pa.int64()),
            pa.field("native_entry_json", pa.string()),
            pa.field("source_locator_json", pa.string()),
        ]),
    )

    sr_pin = _pin_parquet(glob_dir / "irs990_schedule_r.parquet", sr_tbl)
    fl_pin = _pin_parquet(glob_dir / "irs990_filings.parquet", filings_tbl)
    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"schedule_r": sr_pin, "irs990_filings": fl_pin},
    )
    output = ScheduleRCanaryConnector().extract(ctx)

    validate_arrow_table_schema(output.entity_obs, ENTITY_OBS_SCHEMA, label="sr.entity_obs")
    validate_arrow_table_schema(output.id_claim, ID_CLAIM_SCHEMA, label="sr.id_claim")
    validate_arrow_table_schema(output.rel_claim, REL_CLAIM_SCHEMA, label="sr.rel_claim")
    validate_arrow_table_schema(output.label_claim, LABEL_CLAIM_SCHEMA, label="sr.label_claim")
    validate_arrow_table_schema(output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="sr.jq")

    # Parts V & VI excluded -> exactly 7 Part II-IV org edges!
    rels = output.rel_claim.to_pylist()
    assert len(rels) == 7
    assert all(r["validity_basis"] == "tax_year" for r in rels)
    # True tax_year=2021 (NOT submission_year=2023)!
    assert all(r["valid_from"] == date(2021, 1, 1) and r["valid_through"] == date(2021, 12, 31) for r in rels)
    assert all(r["asserted_by"] == SCHEDULE_R_ASSERTER for r in rels)

    pub_rels = [r for r in rels if r["audience"] == "publishable"]
    mention_rels = [r for r in rels if r["audience"] == "internal_evidence_only"]
    assert len(pub_rels) == 2
    assert len(mention_rels) == 5

    # Verify directed predicates:
    # 1) affiliated_exempt_org: FILER1111111 -> EXMPT2222222
    aff = next(r for r in pub_rels if r["relationship_type"] == "affiliated_exempt_org")
    assert aff["subject_identifier"] == "FILER1111111"
    assert aff["object_identifier"] == "EXMPT2222222"

    # 2) controlled_by_exempt_org: CTRLD3333333 -> FILER1111111 (ONLY when controlled_organization=True!)
    ctrl = next(r for r in pub_rels if r["relationship_type"] == "controlled_by_exempt_org")
    assert ctrl["subject_identifier"] == "CTRLD3333333"
    assert ctrl["object_identifier"] == "FILER1111111"

    # 3) Stripped EINs & mismatched domicile route to org_mention (ZERO bare EIN merges!)
    assert all(r["object_system"] == "org_mention" for r in mention_rels)
    assert all(r["object_identifier"].startswith("irs990-sched-r-org:") for r in mention_rels)
    assert not any(r["object_identifier"] == "WRONG4444444" for r in rels)

    # 4) Audit holds emitted for same_as_filer, all_zero, all_nines (ZERO positive judgements!).
    jq = output.judgement_or_queue.to_pylist()
    assert len(jq) == 3
    assert all(r["record_kind"] == "review_queue" and r["disposition"] == "held" for r in jq)
    assert all(r["ruling"] == SCHEDULE_R_QUEUE_RULING for r in jq)
    assert {
        json.loads(r["locator"].split("#", 1)[1])["related_ein_status"]
        for r in jq
    } == {"same_as_filer", "all_zero", "all_nines"}


def test_schedule_r_canary_refuses_multi_archive_bulk_input(tmp_path: Path) -> None:
    base_tables = _write_base_orgs(tmp_path / "base")
    filings_tbl = pa.table({
        "filing_id": ["F1", "F2"],
        "ein": ["350883520", "350883520"],
        "organization_name": ["Whites Residential Services Inc"] * 2,
        "tax_year": ["2021", "2021"],
        "tax_period_begin": ["2021-01-01", "2021-01-01"],
        "tax_period_end": ["2021-12-31", "2021-12-31"],
        "submission_year": [2023, 2023],
    })
    sr_tbl = pa.table({
        "filing_id": ["F1", "F2"],
        "ein": ["350883520", "350883520"],
        "part": ["II", "II"],
        "source_element": ["IdRelatedTaxExemptOrgGrp", "IdRelatedTaxExemptOrgGrp"],
        "organization_name": ["Org A", "Org B"],
        "related_ein_raw": [None, None],
        "related_ein_status": ["absent", "absent"],
        "controlled_organization": [False, False],
        "entry_ordinal": [1, 2],
        "source_locator_json": [
            json.dumps({"archive_sha256": f"sha256:{CANARY_ARCHIVE_SHA256}"}),
            json.dumps({"archive_sha256": "sha256:" + "d" * 64}),
        ],
    })
    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={
            "schedule_r": _pin_parquet(tmp_path / "sr.parquet", sr_tbl),
            "irs990_filings": _pin_parquet(tmp_path / "fl.parquet", filings_tbl),
        },
    )
    with pytest.raises(ValueError, match="at most 1 local archive"):
        ScheduleRCanaryConnector().extract(ctx)


def test_schedule_r_canary_refuses_missing_source_locator_and_holds_lei_filer(tmp_path: Path) -> None:
    """P1-2 & P2-2 regressions: refuse missing source_locator_json, hold lei-anchored filer, strip placeholders."""
    base_dir = tmp_path / "base"
    base_dir.mkdir()
    orgs_path = base_dir / "organizations.parquet"
    ids_path = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.table({
            "org_id": ["org-lei-filer", "org-sam-filer", "org-placeholder-target"],
            "canonical_name": ["LEI Anchored Foundation", "Clean SAM Filer Inc", "Placeholder Test Org"],
            "state": ["NY", "IN", "IN"],
            "status": ["active"] * 3,
            "audience": ["publishable"] * 3,
        }),
        orgs_path,
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["organization"] * 6,
            "org_id": [
                "org-lei-filer",
                "org-lei-filer",
                "org-sam-filer",
                "org-sam-filer",
                "org-placeholder-target",
                "org-placeholder-target",
            ],
            "source_system": ["lei", "ein", "sam", "ein", "sam", "ein"],
            "source_identifier": [
                "5493001KJTIIGC8Y1R12",
                "131111222",
                "CLEAN1111111",
                "350883520",
                "PLCHD2222222",
                "999999902",
            ],
            "is_primary": [True, False, True, False, True, False],
            "valid_from": pa.array([None] * 6, type=pa.date32()),
            "valid_through": pa.array([None] * 6, type=pa.date32()),
        }),
        ids_path,
    )
    base_tables = {"linked/organizations": orgs_path, "linked/entity-identifiers": ids_path}

    filings_tbl = pa.table({
        "filing_id": ["F-LEI", "F-SAM"],
        "ein": ["131111222", "350883520"],
        "organization_name": ["LEI Anchored Foundation", "Clean SAM Filer Inc"],
        "tax_year": ["2021", "2021"],
        "tax_period_begin": ["2021-01-01", "2021-01-01"],
        "tax_period_end": ["2021-12-31", "2021-12-31"],
        "submission_year": [2023, 2023],
    })
    fl_pin = _pin_parquet(tmp_path / "fl.parquet", filings_tbl)

    # 1) Missing source_locator_json column MUST fail closed!
    sr_no_loc = pa.table({
        "filing_id": ["F-SAM"],
        "ein": ["350883520"],
        "part": ["II"],
        "source_element": ["IdRelatedTaxExemptOrgGrp"],
        "organization_name": ["Some Affiliate"],
        "related_ein_raw": [None],
        "related_ein_status": ["absent"],
        "controlled_organization": [False],
        "entry_ordinal": [1],
    })
    with pytest.raises(ValueError, match="source_locator_json"):
        ScheduleRCanaryConnector().extract(
            ConnectorContext(
                as_of=date(2026, 12, 23),
                base_tables=base_tables,
                scratch_dir=tmp_path / "s1",
                input_pins={
                    "schedule_r": _pin_parquet(tmp_path / "sr_noloc.parquet", sr_no_loc),
                    "irs990_filings": fl_pin,
                },
            )
        )

    # 2) lei-anchored filer is held in review_queue (NEVER emits invalid 'lei' rel_claim!) AND
    #    synthetic placeholder EIN 999999902 is stripped to org_mention!
    canary_loc = json.dumps({"archive_sha256": f"sha256:{CANARY_ARCHIVE_SHA256}"})
    sr_lei = pa.table({
        "filing_id": ["F-LEI", "F-SAM"],
        "ein": ["131111222", "350883520"],
        "part": ["II", "II"],
        "source_element": ["IdRelatedTaxExemptOrgGrp", "IdRelatedTaxExemptOrgGrp"],
        "organization_name": ["Affiliate of LEI Filer", "Placeholder Test Org"],
        "related_ein_raw": [None, "999999902"],
        "related_ein_status": ["absent", "reported"],
        "controlled_organization": [False, False],
        "entry_ordinal": [1, 2],
        "source_locator_json": [canary_loc, canary_loc],
    })
    out = ScheduleRCanaryConnector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 23),
            base_tables=base_tables,
            scratch_dir=tmp_path / "s2",
            input_pins={
                "schedule_r": _pin_parquet(tmp_path / "sr_lei.parquet", sr_lei),
                "irs990_filings": fl_pin,
            },
        )
    )
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["subject_system"] == "sam"
    # Synthetic placeholder EIN 999999902 stripped -> org_mention!
    assert rels[0]["object_system"] == "org_mention"
    assert rels[0]["audience"] == "internal_evidence_only"

    # LEI filer routed cleanly to review_queue!
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["category"] == "schedule-r-unsupported-anchor"
    assert jq[0]["left_source_system"] == "lei"
    assert jq[0]["disposition"] == "held"


def test_wave2d_zero_private_paths_in_tracked_files() -> None:
    """Verify zero hardcoded user/private filesystem paths exist in any Wave 2D file."""
    wave2d_files = [
        REPO_ROOT / "src/spicyentities/connectors/fac.py",
        REPO_ROOT / "src/spicyentities/connectors/banks.py",
        REPO_ROOT / "src/spicyentities/connectors/usaspending_raw.py",
        REPO_ROOT / "src/spicyentities/connectors/ct_disclosures.py",
        REPO_ROOT / "src/spicyentities/connectors/fdp.py",
        REPO_ROOT / "src/spicyentities/connectors/historical_eins.py",
        REPO_ROOT / "src/spicyentities/connectors/schedule_r_canary.py",
        STREAM_2D_FRAGMENT,
        REPO_ROOT / "tests/test_connector_fac.py",
        REPO_ROOT / "tests/test_connector_banks.py",
        REPO_ROOT / "tests/test_connector_usaspending_raw.py",
        REPO_ROOT / "tests/test_connector_ct_disclosures.py",
        REPO_ROOT / "tests/test_connector_fdp.py",
        REPO_ROOT / "tests/test_connector_historical_eins.py",
        REPO_ROOT / "tests/test_connector_schedule_r_canary.py",
    ]
    home_name = Path.home().name
    forbidden_tokens = ("/" + "Users/", "/" + "home/", "/" + "private/var", home_name)
    for path in wave2d_files:
        assert path.is_file(), f"Missing Wave 2D file: {path}"
        content = path.read_text(encoding="utf-8")
        for token in forbidden_tokens:
            assert token not in content, f"Forbidden private path token {token!r} found in {path}"
