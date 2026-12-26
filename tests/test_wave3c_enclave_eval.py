"""Wave 3C tests for offline read-only EnclaveBenchmarkEvaluator & export contamination auditor."""

from __future__ import annotations

import gzip
import hashlib
import json
import zipfile
from pathlib import Path

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.enclave_eval import (
    CORPFAM_EXCLUDED_PAIR_COUNT,
    CORPFAM_EXCLUDED_PAIR_SHA256S,
    CorpFamRefusedError,
    EnclaveBenchmarkEvaluator,
    PublicExportContaminationError,
    assert_not_corpfam_path,
    audit_public_export_dir,
    canonical_pair_sha256,
    filter_non_corpfam_pairs,
    is_excluded_corpfam_pair,
    load_corpfam_exclusion_hashes,
)


def _make_candidate_catalog(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    orgs_p = root / "organizations.parquet"
    ids_p = root / "entity-identifiers.parquet"
    rels_p = root / "entity-relationships.parquet"

    # Include two real public org_ids whose unordered pair hash matches one of the 276 CorpFam exclusions
    # plus clean independent orgs for PSLF, LittleSis, ICIJ, and DISCERN recall evaluation!
    pq.write_table(
        pa.table({
            "org_id": [
                "org:a5d8d0a04daef733",
                "org:b06502a53e46da1b",
                "org:1000000000000001",
                "org:1000000000000002",
                "org:2000000000000001",
                "org:3000000000000001",
            ],
            "canonical_name": [
                "CorpFam Parent Alpha Inc",
                "CorpFam Sub Beta LLC",
                "St. Anthony Hospital",
                "Walmart Inc.",
                "Tiansheng Industry And Trading Co., Ltd.",
                "Independent Parent Holdings Corp",
            ],
            "status": ["active"] * 6,
            "audience": ["publishable"] * 6,
        }),
        orgs_p,
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["organization"] * 6,
            "org_id": [
                "org:a5d8d0a04daef733",
                "org:b06502a53e46da1b",
                "org:1000000000000001",
                "org:1000000000000002",
                "org:2000000000000001",
                "org:3000000000000001",
            ],
            "source_system": ["sam", "sam", "ein", "lda_registrant", "lei", "sec"],
            "source_identifier": [
                "AAAAAAAAAAAA",
                "BBBBBBBBBBBB",
                "953797624",
                "40305",
                "5493001KJTIIGC8Y1R12",
                "0000001234",
            ],
            "audience": ["publishable"] * 6,
        }),
        ids_p,
    )
    pq.write_table(
        pa.table({
            "relationship_type": ["ultimate_parent", "gleif_direct_parent"],
            "subject_system": ["sam", "lei"],
            "subject_identifier": ["BBBBBBBBBBBB", "5493001KJTIIGC8Y1R12"],
            "object_system": ["sam", "sec"],
            "object_identifier": ["AAAAAAAAAAAA", "0000001234"],
            "asserted_by": ["usaspending:prime-transaction-parent", "gleif:rr-cdf"],
            "evidence_locator": [
                "usaspending:prime_transaction@sha256:" + "a" * 64 + "#k1",
                "gleif:gleif_relationships@sha256:" + "b" * 64 + "#k2",
            ],
            "audience": ["publishable", "publishable"],
        }),
        rels_p,
    )
    return {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
        "linked/entity-relationships": rels_p,
    }


def test_corpfam_276_exclusion_set_path_and_symlink_refusal(tmp_path: Path) -> None:
    # Exact 276 built-in opaque SHA-256 exclusion digests!
    assert len(CORPFAM_EXCLUDED_PAIR_SHA256S) == 276 == CORPFAM_EXCLUDED_PAIR_COUNT

    # Known CorpFam pair (both forward & reversed order!) is unconditionally excluded!
    assert is_excluded_corpfam_pair("org:a5d8d0a04daef733", "org:b06502a53e46da1b") is True
    assert is_excluded_corpfam_pair("org:b06502a53e46da1b", "org:a5d8d0a04daef733") is True
    assert canonical_pair_sha256("org:a5d8d0a04daef733", "org:b06502a53e46da1b") in CORPFAM_EXCLUDED_PAIR_SHA256S

    # Circular USAspending origin also excluded regardless of IDs!
    assert is_excluded_corpfam_pair(
        "org:9999999999999991", "org:9999999999999992", origin="usaspending:prime-transaction-parent"
    ) is True
    assert is_excluded_corpfam_pair("org:9999999999999991", "org:9999999999999992") is False

    # filter_non_corpfam_pairs drops CorpFam + dynamic exclusion CSV pairs cleanly
    excl_csv = tmp_path / "supplier_excl.csv"
    excl_csv.write_text(
        "profile_a_v66,profile_b_v66\norg:cccccccccccccccc,org:dddddddddddddddd\n",
        encoding="utf-8",
    )
    extra = load_corpfam_exclusion_hashes(excl_csv)
    kept, dropped = filter_non_corpfam_pairs(
        [
            ("org:a5d8d0a04daef733", "org:b06502a53e46da1b"),
            ("org:dddddddddddddddd", "org:cccccccccccccccc"),
            ("org:1000000000000001", "org:3000000000000001"),
        ],
        extra_excluded_hashes=extra,
    )
    assert dropped == 2
    assert kept == [("org:1000000000000001", "org:3000000000000001")]

    # Direct CorpFam path, corp-fam variant, and symlink to CorpFam path ALL REFUSED!
    real_cf = tmp_path / "secret_corpfam_dir"
    real_cf.mkdir()
    real_file = real_cf / "pairs.csv"
    real_file.write_text("a,b\n", encoding="utf-8")

    with pytest.raises(CorpFamRefusedError):
        assert_not_corpfam_path(real_file)
    with pytest.raises(CorpFamRefusedError):
        assert_not_corpfam_path(tmp_path / "corp-fam-benchmark.tar.gz")

    benign_sym = tmp_path / "innocent_benchmark.csv"
    benign_sym.symlink_to(real_file)
    with pytest.raises(CorpFamRefusedError):
        assert_not_corpfam_path(benign_sym)

    # Remote URI refused via _io
    with pytest.raises(ValueError, match="remote URI"):
        assert_not_corpfam_path("s3://enclave/pslf.xlsx")


def test_enclave_benchmark_evaluator_readonly_across_pslf_littlesis_icij_discern(tmp_path: Path) -> None:
    catalog = _make_candidate_catalog(tmp_path / "catalog")
    # Record exact SHA-256 of every candidate catalog table BEFORE running enclave evaluator!
    before_shas = {k: hashlib.sha256(p.read_bytes()).hexdigest() for k, p in catalog.items()}

    # 1. PSLF xlsx fixture with NBSP headers matching real ED FOIA file
    pslf_xlsx = tmp_path / "pslf_part_a.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Review id\xa0", "Organization ", "Organization EIN\xa0", "Organization State\xa0"])
    ws.append(["70", "ST. ANTHONY HOSPITAL", "953797624", "OK"])
    ws.append(["71", "UNMATCHED PUBLIC SCHOOL", "123456789", "TX"])
    wb.save(pslf_xlsx)
    wb.close()

    # 2. LittleSis JSON.GZ fixture
    ls_gz = tmp_path / "littlesis_entities.json.gz"
    with gzip.open(ls_gz, "wt", encoding="utf-8") as fh:
        json.dump(
            [
                {"type": "entities", "id": 1, "attributes": {"name": "Walmart Inc.", "primary_ext": "Org", "extensions": {"Org": {"lda_registrant_id": "40305"}}}},
                {"type": "entities", "id": 2, "attributes": {"name": "Unknown Non-Matched Org", "primary_ext": "Org", "extensions": {"Org": {}}}},
            ],
            fh,
        )

    # 3. ICIJ ZIP fixture
    icij_zip = tmp_path / "full-oldb.LATEST.zip"
    with zipfile.ZipFile(icij_zip, "w") as zf:
        zf.writestr(
            "nodes-entities.csv",
            'node_id,name,jurisdiction\n'
            '10000001,"TIANSHENG INDUSTRY AND TRADING CO., LTD.",SAM\n'
            '10000002,"OFFSHORE UNMATCHED LTD",BVI\n',
        )

    # 4. DISCERN 2.0.1 ZIP fixture: 1 CorpFam pair (MUST BE EXCLUDED!) + 1 valid GLEIF-linked pair!
    discern_zip = tmp_path / "DISCERN_2_0_1.zip"
    with zipfile.ZipFile(discern_zip, "w") as zf:
        zf.writestr(
            "output_files/csv_files/discern_sub_names.csv",
            "id_name,sample,name_std,name_acq1\n"
            "1,S,CorpFam Sub Beta LLC,CorpFam Parent Alpha Inc\n"
            "2,S,Tiansheng Industry And Trading Co. Ltd.,Independent Parent Holdings Corp\n",
        )

    # Clean public export directory
    clean_export = tmp_path / "clean_public_export"
    clean_export.mkdir()
    pq.write_table(
        pa.table({
            "org_id": ["org:1000000000000001"],
            "canonical_name": ["St. Anthony Hospital"],
            "audience": ["publishable"],
            "evidence_locator": ["agency-enforcement:agency_enforcement_actions@sha256:" + "1" * 64 + "#row=1"],
        }),
        clean_export / "organizations.parquet",
    )

    evaluator = EnclaveBenchmarkEvaluator()
    report = evaluator.evaluate_all(
        catalog_tables=catalog,
        pslf_paths=[pslf_xlsx],
        littlesis_entities=ls_gz,
        icij_path=icij_zip,
        discern_path=discern_zip,
        public_export_dir=clean_export,
    )

    assert report.built_in_corpfam_excluded_count == 276
    assert report.export_audit is not None and report.export_audit.clean is True
    by_src = {m.source_name: m for m in report.source_metrics}
    assert by_src["pslf_foia_a_f"].matched_records == 1
    assert by_src["pslf_foia_a_f"].concordant_records == 1
    assert by_src["littlesis_enclave"].matched_records == 1
    assert by_src["icij_offshore_leaks"].matched_records == 1
    # DISCERN MUST exclude the CorpFam pair (denominator = 1 independent pair, NOT 2!) and match the independent GLEIF edge!
    assert by_src["duke_discern_2_0_1"].records_evaluated == 1
    assert by_src["duke_discern_2_0_1"].matched_records == 1
    assert by_src["duke_discern_2_0_1"].excluded_corpfam_pairs >= 2  # catalog USAspending edge + DISCERN CorpFam pair!

    # Strictly READ-ONLY invariant: zero bytes modified in candidate catalog!
    after_shas = {k: hashlib.sha256(p.read_bytes()).hexdigest() for k, p in catalog.items()}
    assert after_shas == before_shas


def test_audit_public_export_dir_catches_planted_statutory_enclave_internal_and_symlink_leaks(tmp_path: Path) -> None:
    # 1. Planted 52 U.S.C. 30111(a)(4) leak in Parquet
    d1 = tmp_path / "exp_52usc"
    d1.mkdir()
    pq.write_table(
        pa.table({"evidence_locator": ["spicy-regs:fec_receipts@sha256:" + "a" * 64 + "#1"], "audience": ["publishable"]}),
        d1 / "rels.parquet",
    )
    with pytest.raises(PublicExportContaminationError, match="statutory_52_usc_30111_a_4"):
        audit_public_export_dir(d1)

    # 2. Planted 5 U.S.C. 13107 financial disclosure leak in Parquet
    d2 = tmp_path / "exp_5usc"
    d2.mkdir()
    pq.write_table(
        pa.table({"evidence_locator": ["spicy-regs:court_financial_disclosure@sha256:" + "b" * 64 + "#2"], "audience": ["publishable"]}),
        d2 / "rels.parquet",
    )
    with pytest.raises(PublicExportContaminationError, match="statutory_5_usc_13107"):
        audit_public_export_dir(d2)

    # 3. Planted enclave leak (LittleSis / PSLF / ICIJ / DISCERN / CorpFam) in JSON / Parquet
    for marker in ("littlesis", "pslf_foia", "icij", "discern_2_0_1", "corpfam"):
        d_enc = tmp_path / f"exp_enc_{marker}"
        d_enc.mkdir()
        pq.write_table(
            pa.table({"evidence_locator": [f"enclave:{marker}@sha256:" + "c" * 64 + "#1"], "audience": ["publishable"]}),
            d_enc / "obs.parquet",
        )
        rep = audit_public_export_dir(d_enc, raise_on_violation=False)
        assert not rep.clean
        assert rep.enclave_contamination_violations >= 1
        with pytest.raises(PublicExportContaminationError, match="enclave_contamination"):
            audit_public_export_dir(d_enc)

    # 4. Planted internal_evidence_only row inside public export
    d4 = tmp_path / "exp_internal_aud"
    d4.mkdir()
    pq.write_table(
        pa.table({"org_id": ["org:1111111111111111"], "audience": ["internal_evidence_only"]}),
        d4 / "orgs.parquet",
    )
    with pytest.raises(PublicExportContaminationError, match="internal_audience_leak"):
        audit_public_export_dir(d4)

    # 5. Symlink inside export dir & remote URI refused fail-closed
    d5 = tmp_path / "exp_sym"
    d5.mkdir()
    outside = tmp_path / "outside.json"
    outside.write_text('{"ok": true}', encoding="utf-8")
    (d5 / "leak.json").symlink_to(outside)
    with pytest.raises(ValueError, match="symlink"):
        audit_public_export_dir(d5)

    with pytest.raises(ValueError, match="remote URI"):
        audit_public_export_dir("https://data.spicygov.ai/spicyentities/")

    # 6. BLOCKER 4: VARCHAR[] list column (search_entities.identifiers) scans cleanly without BinderException & catches leaks!
    d6_clean = tmp_path / "exp_list_clean"
    d6_clean.mkdir()
    pq.write_table(
        pa.table({
            "org_id": ["org:1111111111111111"],
            "identifiers": pa.array([["sam:ABC123456789", "lei:5493001KJTIIGC8Y1R12"]], type=pa.list_(pa.string())),
            "audience": ["publishable"],
        }),
        d6_clean / "search_entities.parquet",
    )
    rep6 = audit_public_export_dir(d6_clean)
    assert rep6.clean

    d6_dirty = tmp_path / "exp_list_dirty"
    d6_dirty.mkdir()
    pq.write_table(
        pa.table({
            "org_id": ["org:1111111111111111"],
            "identifiers": pa.array([["littlesis:12345"]], type=pa.list_(pa.string())),
            "audience": ["publishable"],
        }),
        d6_dirty / "search_entities.parquet",
    )
    with pytest.raises(PublicExportContaminationError, match="enclave_contamination"):
        audit_public_export_dir(d6_dirty)

    # 7. BLOCKER 4: non-publishable audience ('enclave_only' and NULL) caught fail-closed!
    for bad_aud in ("enclave_only", None):
        d7 = tmp_path / f"exp_bad_aud_{bad_aud}"
        d7.mkdir()
        pq.write_table(
            pa.table({"org_id": ["org:1111111111111111"], "audience": pa.array([bad_aud], type=pa.string())}),
            d7 / "orgs.parquet",
        )
        with pytest.raises(PublicExportContaminationError, match="internal_audience_leak"):
            audit_public_export_dir(d7)

    # 8. BLOCKER 4 + NIT 4: compressed .jsonl.gz leak (including 'marquette') AND >50,000-line tail leak CAUGHT!
    d8_gz = tmp_path / "exp_gz_leak"
    d8_gz.mkdir()
    with gzip.open(d8_gz / "manifest.jsonl.gz", "wt", encoding="utf-8") as fh:
        fh.write('{"source": "marquette_donor_table"}\n')
    with pytest.raises(PublicExportContaminationError, match="enclave_contamination"):
        audit_public_export_dir(d8_gz)

    d8_long = tmp_path / "exp_long_tail"
    d8_long.mkdir()
    with (d8_long / "big.jsonl").open("wt", encoding="utf-8") as fh:
        for _ in range(50_005):
            fh.write('{"ok":1}\n')
        fh.write('{"source":"littlesis_enclave_tail"}\n')
    with pytest.raises(PublicExportContaminationError, match="enclave_contamination"):
        audit_public_export_dir(d8_long)


def test_audit_public_export_dir_zero_false_positives_on_legit_names_and_leis(tmp_path: Path) -> None:
    """ADVISORY #3 regression: legit org names & ISO LEIs pass cleanly while provenance leaks fail closed."""
    clean_dir = tmp_path / "clean_legit_pub"
    clean_dir.mkdir()
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:1000000000000001", "org:1000000000000002"],
                "canonical_name": ["MARQUETTE UNIVERSITY", "ITContingency, LLC"],
                "org_kind": ["university", "sam_registrant"],
                "status": ["active", "active"],
                "audience": ["publishable", "publishable"],
            }
        ),
        clean_dir / "organizations.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "entity_id": ["org:1000000000000001", "org:1000000000000002"],
                "label_kind": ["canonical", "canonical"],
                "label": ["MARQUETTE UNIVERSITY", "ITContingency, LLC"],
                "entity_kind": ["organization", "organization"],
            }
        ),
        clean_dir / "entity_labels.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization", "organization"],
                "org_id": ["org:1000000000000001", "org:1000000000000002"],
                "source_system": ["lei", "lei"],
                "source_identifier": ["549300T0RPKKICIJCJ96", "5493004PJICIJEFVY428"],
                "is_primary": [True, True],
                "audience": ["publishable", "publishable"],
            }
        ),
        clean_dir / "entity_identifiers.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "source_id": ["organizations", "organizations"],
                "title": ["MARQUETTE UNIVERSITY", "ITContingency, LLC"],
                "summary": ["MARQUETTE UNIVERSITY (university)", "ITContingency, LLC (sam_registrant)"],
                "body": ["MARQUETTE UNIVERSITY university active", "ITContingency LLC active"],
                "canonical_name": ["MARQUETTE UNIVERSITY", "ITContingency, LLC"],
                "identifier_schemes": pa.array([["lei"], ["lei"]], type=pa.list_(pa.string())),
                "identifiers": pa.array(
                    [
                        ["org:1000000000000001", "lei:549300T0RPKKICIJCJ96", "549300T0RPKKICIJCJ96"],
                        ["org:1000000000000002", "lei:5493004PJICIJEFVY428", "5493004PJICIJEFVY428"],
                    ],
                    type=pa.list_(pa.string()),
                ),
            }
        ),
        clean_dir / "search_entities.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "relationship_key": ["lei:549300T0RPKKICIJCJ96|gleif_direct_parent|lei:5493004PJICIJEFVY428"],
                "subject_system": ["lei"],
                "subject_identifier": ["549300T0RPKKICIJCJ96"],
                "object_system": ["lei"],
                "object_identifier": ["5493004PJICIJEFVY428"],
                "role_detail": ["affiliation=Marquette University"],
                "asserted_by": ["gleif:rr-cdf"],
                "audience": ["publishable"],
            }
        ),
        clean_dir / "projected_relationships.parquet",
    )

    rep_clean = audit_public_export_dir(clean_dir)
    assert rep_clean.clean is True
    assert rep_clean.findings == ()

    # Every provenance / audience leak MUST still fail closed!
    planted_cases = [
        ("ev_icij", {"evidence_locator": ["icij:offshore-leaks#1"], "audience": ["publishable"]}, "enclave_contamination"),
        ("sys_littlesis", {"source_system": ["littlesis"], "source_identifier": ["12345"], "audience": ["publishable"]}, "enclave_contamination"),
        ("asserter_marquette", {"asserter": ["marquette:pe"], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fec", {"evidence_locator": ["fec_receipts#1"], "audience": ["publishable"]}, "statutory_52_usc_30111_a_4"),
        (
            "list_scheme",
            {"identifier_schemes": pa.array([["littlesis"]], type=pa.list_(pa.string())), "audience": ["publishable"]},
            "enclave_contamination",
        ),
        (
            "list_ident_prefix",
            {"identifiers": pa.array([["icij:10000001"]], type=pa.list_(pa.string())), "audience": ["publishable"]},
            "enclave_contamination",
        ),
        ("aud_internal", {"org_id": ["org:1000000000000001"], "audience": ["internal_evidence_only"]}, "internal_audience_leak"),
    ]
    for case_name, cols_dict, expected_cat in planted_cases:
        d_bad = tmp_path / f"bad_{case_name}"
        d_bad.mkdir()
        pq.write_table(pa.table(cols_dict), d_bad / "table.parquet")
        with pytest.raises(PublicExportContaminationError, match=expected_cat):
            audit_public_export_dir(d_bad)

    # Seed-v73 regression: legitimate Marquette / Croatian investicijski / ISO-LEI ICIJ / LittleSisters
    # inside evidence_locator `#` JSON fragments, entity_judgements.rationale, and site-shards/*.json.gz
    # pass cleanly, while every fail-closed bypass vector is caught!
    from spicyentities.enclave_eval import _parquet_audit_column_expr

    # Backward compatibility & case-insensitivity of _parquet_audit_column_expr
    ev_expr = _parquet_audit_column_expr("evidence_locator", "varchar")
    assert ev_expr is not None and "split_part" not in ev_expr

    clean_v73 = tmp_path / "clean_v73_payloads"
    ss_dir = clean_v73 / "releases/seed-v73-test/site-shards/entity-connections/00"
    ss_names_dir = clean_v73 / "releases/seed-v73-test/site-shards/entity-names"
    ss_dir.mkdir(parents=True)
    ss_names_dir.mkdir(parents=True)
    pq.write_table(
        pa.table(
            {
                "asserted_by": ["irs990:pf-grants", "gleif:rr-cdf"],
                "evidence_locator": [
                    'spicy-regs:irs990_pf_grants@sha256:0110#{"grantee":"marquette university","tax_year":2025}',
                    'gleif:gleif_relationships@sha256:ec66#{"child_lei":"549300T0RPKKICIJCJ96","kind":"IS_FUND-MANAGED_BY"}',
                ],
                "audience": ["publishable", "publishable"],
            }
        ),
        clean_v73 / "relationship_episodes.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "actor": ["gleif:lei2-exact"],
                "rationale": ["GLEIF LEI record 549300IL0IHBRVBZKO13 (Marquette Savings Bank) registeredAs 30544"],
                "audience": ["publishable"],
            }
        ),
        clean_v73 / "entity_judgements.parquet",
    )
    with gzip.open(ss_names_dir / "examples.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(
            {
                "ids": ["org:1000000000000001", "org:1000000000000002", "org:1000000000000003"],
                "names": [
                    "Marquette University",
                    "THE HOME FOR THE AGED OF THE LITTLESISTERS OF THE POOR",
                    "ICIJ INC",
                ],
                "connections": [5, 2, 1],
            },
            fh,
        )
    with gzip.open(ss_dir / "000b.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(
            {
                "releaseId": "urn:spicyentities:release:seed-v73:test",
                "ids": ["org:1000000000000001", "org:1000000000000002", "org:1000000000000003"],
                "names": [
                    "Marquette University",
                    "PDA otvoreni alternativni investicijski fond",
                    "THE HOME FOR THE AGED OF THE LITTLESISTERS OF THE POOR",
                ],
                "groupsPerName": [1, 1, 1],
                "groupKinds": [0, 0, 0],
                "groupRows": [1, 1, 1],
                "groupCounts": [0, 0, 0],
                "otherNames": [
                    "Marquette Bank",
                    "MARQUETTE-ALGER REGIONAL EDUCATIONAL SERVICE AGENCY",
                    "Inland Coalition for Immigrant Justice(ICIJ)",
                    "Raiffeisen investicijski fond",
                ],
                "others": [0, "org:2000000000000001", 2],
                "places": [0, 1, 2],
                "kinds": [["granted_to", "outgoing"]],
                "texts": ["2025-01-01", "Marquette University grant", "irs990:pf-grants"],
                "packed": {
                    "states": [0],
                    "froms": [0],
                    "throughs": [-1],
                    "episodes": [1],
                    "precisions": [-1],
                    "details": [1],
                    "sources": [2],
                },
                "controllers": {
                    "org:1000000000000001": {
                        "ultimateControllerEntityId": "org:1000000000000002",
                        "ultimateControllerName": "MARQUETTE HOLDINGS INC",
                        "assertionBasis": "derived",
                        "methodVersion": "alpha-icon@v1",
                        "alphaThreshold": 0.5,
                        "integratedOwnershipShare": 1.0,
                        "controlStatus": "sole_majority",
                        "hopCount": 1,
                        "crossedCycleScc": False,
                        "weightsNormalized": True,
                        "conduitEntityIds": ["org:3000000000000001"],
                        "conduitNames": {"org:3000000000000001": "Marquette Conduit LLC"},
                        "supportingRelationshipKeys": [
                            "lei:549300T0RPKKICIJCJ96|gleif_direct_parent|lei:5493004PJICIJEFVY428"
                        ],
                        "asOf": "2026-12-26",
                        "audience": "publishable",
                    }
                },
            },
            fh,
        )
    assert audit_public_export_dir(clean_v73).clean is True

    # Negative controls: every real leak in Parquet surfaces MUST fail closed!
    neg_v73_cases = [
        ("ev_header_marquette", {"evidence_locator": ['marquette:pe@sha256:aaaa#{"row":1}'], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_leading_hash_marquette", {"evidence_locator": ["#marquette"], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_leading_ws_hash_marquette", {"evidence_locator": [" #marquette"], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_leading_hash_littlesis", {"evidence_locator": ["#littlesis"], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_provenance_marquette", {"evidence_locator": ['spicy-regs:x@sha256:aa#{"provenance":"marquette"}'], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_littlesis_prefix", {"evidence_locator": ['spicy-regs:foo@sha256:aaaa#{"src":"littlesis:12345"}'], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_json_littlesis", {"evidence_locator": ['spicy-regs:foo@sha256:aaaa#{"source":"littlesis"}'], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_json_icij", {"evidence_locator": ['spicy-regs:foo@sha256:aaaa#{"source":"icij"}'], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_json_marquette", {"evidence_locator": ['spicy-regs:foo@sha256:aaaa#{"source":"marquette"}'], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_marquette_pe", {"evidence_locator": ['spicy-regs:foo@sha256:aaaa#{"dataset":"marquette-pe"}'], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_kv_marquette", {"evidence_locator": ["spicy-regs:foo@sha256:aaaa#source=marquette&row=1"], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_url_icij", {"evidence_locator": ['spicy-regs:foo@sha256:aaaa#{"url":"https://offshoreleaks.icij.org/nodes/1"}'], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_url_littlesis", {"evidence_locator": ['spicy-regs:foo@sha256:aaaa#{"url":"https://littlesis.org/org/1"}'], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_file_marquette", {"evidence_locator": ['spicy-regs:foo@sha256:aaaa#{"file":"marquette.xlsx"}'], "audience": ["publishable"]}, "enclave_contamination"),
        ("ev_fragment_52usc", {"evidence_locator": ['spicy-regs:foo@sha256:aaaa#{"table":"fec_receipts"}'], "audience": ["publishable"]}, "statutory_52_usc_30111_a_4"),
        ("rationale_structured_marquette", {"actor": ["er:test"], "rationale": ["Imported from marquette_donor_table"], "audience": ["publishable"]}, "enclave_contamination"),
        ("rationale_prose_littlesis", {"actor": ["er:test"], "rationale": ["Confirmed by LittleSis precheck"], "audience": ["publishable"]}, "enclave_contamination"),
        ("rationale_prose_icij", {"actor": ["er:test"], "rationale": ["Derived from ICIJ Offshore database"], "audience": ["publishable"]}, "enclave_contamination"),
        ("rationale_prose_marquette_pe", {"actor": ["er:test"], "rationale": ["Imported from Marquette PE dataset"], "audience": ["publishable"]}, "enclave_contamination"),
        ("rationale_source_marquette", {"actor": ["er:test"], "rationale": ["Source: Marquette"], "audience": ["publishable"]}, "enclave_contamination"),
        (
            "struct_locator_hash_bypass",
            {
                "evidence_locator": pa.array([{"a": "spicy-regs:x#1", "b": "marquette"}], type=pa.struct([("a", pa.string()), ("b", pa.string())])),
                "audience": ["publishable"],
            },
            "enclave_contamination",
        ),
        (
            "fixed_array_locator_hash_bypass",
            {
                "evidence_locator": pa.array([["spicy-regs:x#1", "marquette"]], type=pa.list_(pa.string(), 2)),
                "audience": ["publishable"],
            },
            "enclave_contamination",
        ),
        (
            "struct_rationale_bare_marquette",
            {
                "rationale": pa.array([{"note": "marquette"}], type=pa.struct([("note", pa.string())])),
                "audience": ["publishable"],
            },
            "enclave_contamination",
        ),
    ]
    for name, cols_dict, expected_cat in neg_v73_cases:
        d_neg = tmp_path / f"neg_v73_{name}"
        d_neg.mkdir()
        pq.write_table(pa.table(cols_dict), d_neg / "table.parquet")
        with pytest.raises(PublicExportContaminationError, match=expected_cat):
            audit_public_export_dir(d_neg)

    # Site-shard negative controls (every Helium + Neon bypass vector MUST fail closed!)
    ss_neg_cases: list[tuple[str, str, str, str]] = [
        ("ids_leak", "entity-names/a00.json.gz", json.dumps({"ids": ["littlesis:99999"], "names": ["Acme"], "connections": [1]}), "enclave_contamination"),
        ("unexpected_top_key", "entity-names/a00.json.gz", json.dumps({"ids": ["org:1"], "names": ["Marquette University"], "unexpected_debug": "marquette"}), "enclave_contamination"),
        ("others_entity_id_leak", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "others": ["fec_receipts:1", "littlesis:99999"]}), "statutory_52_usc_30111_a_4"),
        ("places_non_int_leak", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "places": ["financial_disclosure"]}), "statutory_5_usc_13107"),
        ("connections_non_int_leak", "entity-names/a00.json.gz", json.dumps({"ids": ["org:1"], "names": ["Acme"], "connections": ["oge_278"]}), "statutory_5_usc_13107"),
        ("packed_extra_subkey_leak", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "packed": {"sources": [], "extra": "pslf_foia"}}), "enclave_contamination"),
        ("packed_non_dict_leak", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "packed": "fec_receipts"}), "statutory_52_usc_30111_a_4"),
        ("packed_sources_leak", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "names": ["Acme"], "texts": ["icij"], "packed": {"sources": [0]}}), "enclave_contamination"),
        ("unreferenced_texts_bare_icij", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "names": ["Acme"], "texts": ["marquette"], "packed": {"sources": [], "details": []}}), "enclave_contamination"),
        ("controller_aud_leak", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "names": ["Acme"], "controllers": {"org:1": {"audience": "internal_evidence_only"}}}), "internal_audience_leak"),
        ("controller_extra_key_leak", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "controllers": {"org:1": {"audience": "publishable", "source": "fec_receipts"}}}), "statutory_52_usc_30111_a_4"),
        ("controller_asof_leak", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "controllers": {"org:1": {"audience": "publishable", "asOf": "oge_278"}}}), "statutory_5_usc_13107"),
        ("controller_non_mapping_internal", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "controllers": [{"audience": "internal_evidence_only"}]}), "internal_audience_leak"),
        ("controller_relkey_non_list", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "controllers": {"org:1": {"audience": "publishable", "supportingRelationshipKeys": "littlesis:1"}}}), "enclave_contamination"),
        ("controller_relkey_middle_type", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "controllers": {"org:1": {"audience": "publishable", "supportingRelationshipKeys": ["lei:1|custom:marquette|lei:2"]}}}), "enclave_contamination"),
        ("controller_relkey_empty_prefix", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "controllers": {"org:1": {"audience": "publishable", "supportingRelationshipKeys": [":marquette|rel|sam:1"]}}}), "enclave_contamination"),
        ("controller_conduit_key_leak", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "controllers": {"org:1": {"audience": "publishable", "conduitNames": {"marquette:1": "Acme"}}}}), "enclave_contamination"),
        ("dup_json_key_ids", "entity-names/a00.json.gz", '{"ids":["fec_receipts"],"ids":["org:1"],"names":["Acme"],"connections":[1]}', "statutory_52_usc_30111_a_4"),
        ("dup_json_key_controllers", "entity-connections/00/0001.json.gz", '{"releaseId":"r","ids":["org:1"],"controllers":{"org:1":{"audience":"internal_evidence_only"}},"controllers":{}}', "internal_audience_leak"),
        ("nested_recursion_fallback", "entity-connections/00/0001.json.gz", "[" * 1500 + '"fec_receipts"' + "]" * 1500, "statutory_52_usc_30111_a_4"),
        ("display_icij_url_leak", "entity-names/a00.json.gz", json.dumps({"ids": ["org:1"], "names": ["https://offshoreleaks.icij.org/node/1"], "connections": [1]}), "enclave_contamination"),
        ("display_littlesis_word_leak", "entity-names/a00.json.gz", json.dumps({"ids": ["org:1"], "names": ["Matched via LittleSis"], "connections": [1]}), "enclave_contamination"),
        ("display_json_source_icij", "entity-names/a00.json.gz", json.dumps({"ids": ["org:1"], "names": ['{"source":"icij"}'], "connections": [1]}), "enclave_contamination"),
        ("display_json_source_marquette", "entity-names/a00.json.gz", json.dumps({"ids": ["org:1"], "names": ['{"source":"marquette"}'], "connections": [1]}), "enclave_contamination"),
        ("packed_details_word_icij", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "texts": ["ICIJ Offshore database"], "packed": {"details": [0]}}), "enclave_contamination"),
        ("controller_relkey_id_icij", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "controllers": {"org:1": {"audience": "publishable", "supportingRelationshipKeys": ["lei:icij|gleif_direct_parent|lei:54930012345678901234"]}}}), "enclave_contamination"),
        ("controller_enclave_only_extra_key", "entity-connections/00/0001.json.gz", json.dumps({"releaseId": "r", "ids": ["org:1"], "controllers": {"org:1": {"audience": "enclave_only", "extra": 1}}}), "internal_audience_leak"),
        ("controller_dup_key_enclave_only", "entity-connections/00/0001.json.gz", '{"releaseId":"r","ids":["org:1"],"controllers":{"org:1":{"audience":"enclave_only","audience":"publishable"}}}', "internal_audience_leak"),
        ("unicode_escape_extra_key_fallback", "entity-names/a00.json.gz", '{"ids":["\\u0066ec_receipts"],"extra":1}', "statutory_52_usc_30111_a_4"),
    ]
    for case_name, rel_sub, raw_payload, expected_cat in ss_neg_cases:
        d_ss = tmp_path / f"neg_ss_{case_name}"
        target = d_ss / "releases/seed-v73-test/site-shards" / rel_sub
        target.parent.mkdir(parents=True, exist_ok=True)
        with gzip.open(target, "wt", encoding="utf-8") as fh:
            fh.write(raw_payload)
        with pytest.raises(PublicExportContaminationError, match=expected_cat):
            audit_public_export_dir(d_ss)
