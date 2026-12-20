"""Tests for version-controlled upstream acquisition & bundle-builder pipelines (ss-6q8w)."""

from __future__ import annotations

import csv
import datetime as dt
import importlib
import io
import json
import re
import subprocess
import sys
import urllib.request
import zipfile
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.acquisitions import (
    BUNDLES_ROOT_ENV,
    REGISTRY,
    USER_AGENT,
    CaptureReceipt,
    HashingReader,
    cc_eval,
    default_bundles_root,
    describe_source,
    estimators,
    families,
    get_source,
    gov_bodies,
    land3_unitid,
    list_sources,
    p1_legislators,
    p2_voteview_dime,
    p3_wikidata,
    p4_registrants,
    p5_schools,
    read_receipts_jsonl,
    rl4_sec_insiders,
    rl5_usaspending,
    sha256_bytes,
    verify_receipt_digests,
    witness_audit,
    write_receipts_jsonl,
)
from spicyentities.acquisitions.__main__ import main as cli_main
from spicyentities.bundles import BUNDLE_FILES
from spicyentities.paths import REPO_ROOT
from spicyentities.sources import load_registry as load_source_health_registry
from spicyentities.sources import retired_hits

ACQ_PACKAGE_DIR = REPO_ROOT / "src" / "spicyentities" / "acquisitions"


# --- Static hygiene, registry completeness, and import safety -------------------------------------


def test_zero_hardcoded_developer_paths_in_acquisitions_package() -> None:
    forbidden = (
        re.compile(r"/Use" + r"rs/"),
        re.compile(r"/home/"),
        re.compile(r"/private/tmp/"),
        re.compile(r"\.\./artifacts/"),
    )
    py_files = sorted(ACQ_PACKAGE_DIR.rglob("*.py"))
    assert len(py_files) >= 12
    hits: list[str] = []
    for path in py_files:
        text = path.read_text(encoding="utf-8")
        for line_no, line in enumerate(text.splitlines(), 1):
            for pat in forbidden:
                if pat.search(line):
                    hits.append(f"{path.name}:{line_no}: matches {pat.pattern!r}: {line.strip()}")
    assert not hits, "Hardcoded developer paths found:\n" + "\n".join(hits)


def test_zero_retired_hosts_in_acquisitions_package() -> None:
    health_reg = load_source_health_registry()
    texts = [
        (str(p.relative_to(REPO_ROOT)), p.read_text(encoding="utf-8"))
        for p in sorted(ACQ_PACKAGE_DIR.rglob("*.py"))
    ]
    hits = retired_hits(texts, health_reg)
    assert not hits, f"Retired hosts referenced in acquisitions package: {hits}"


def test_every_registered_module_imports_without_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_args, **_kwargs):
        raise AssertionError("Network call attempted during module import!")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    seen_modules = set()
    for spec in list_sources():
        mod = importlib.import_module(spec.module)
        seen_modules.add(spec.module)
        assert hasattr(mod, "run_cli") or hasattr(mod, "main"), spec.module
    assert len(seen_modules) >= 10


def test_registry_covers_all_bundle_families_and_valid_pin_keys() -> None:
    fams = set(families())
    for required in ("P1", "P2", "P3", "P4", "P5", "GOV", "RL", "VOTEVIEW", "LAND-3", "WIT", "CC", "EST"):
        assert required in fams, f"Missing family {required} in registry"
    for spec in REGISTRY.values():
        for pin_key in spec.pinned_bundle_keys:
            assert pin_key in BUNDLE_FILES, f"{spec.source_id} references unknown pin key {pin_key!r}"
    assert USER_AGENT == "spicyentities-acquire/1.0"


# --- Unified CLI smoke tests ----------------------------------------------------------------------


def test_cli_list_describe_and_run_help(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli_main(["list"]) == 0
    out = capsys.readouterr().out
    for token in ("p1", "p4", "p5", "rl5", "gov-a", "voteview-r2", "wit-s1", "est"):
        assert token in out

    assert cli_main(["list", "--family", "RL", "--json"]) == 0
    rl_items = json.loads(capsys.readouterr().out)
    assert {item["source_id"] for item in rl_items} == {"rl0", "rl4", "rl5", "official-tenures"}

    assert cli_main(["describe", "rl5", "--json"]) == 0
    desc = json.loads(capsys.readouterr().out)
    assert desc["bundle"] == "ACQ-RL5"
    assert desc["source_id"] == "rl5"
    assert describe_source("rl5") == desc

    assert cli_main(["describe", "no-such-source"]) == 2
    assert "Unknown acquisition source" in capsys.readouterr().err

    # Subprocess smoke test of `python -m spicyentities.acquisitions run <source> --help`
    for source_id in ("p1", "p4", "p5", "rl4", "rl5", "official-tenures", "land3", "wit-s1", "est"):
        proc = subprocess.run(
            [sys.executable, "-m", "spicyentities.acquisitions", "run", source_id, "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"{source_id} --help failed: {proc.stderr}"
        assert "usage:" in proc.stdout.lower()


def test_get_source_case_insensitive_and_unknown() -> None:
    assert get_source("RL5").bundle == "ACQ-RL5"
    with pytest.raises(KeyError):
        get_source("does-not-exist")


# --- Manifest & receipt helpers -------------------------------------------------------------------


def test_manifest_receipts_hashing_and_bundles_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(BUNDLES_ROOT_ENV, raising=False)
    with pytest.raises(ValueError, match=BUNDLES_ROOT_ENV):
        default_bundles_root()
    monkeypatch.setenv(BUNDLES_ROOT_ENV, str(tmp_path))
    assert default_bundles_root() == tmp_path.resolve()
    assert default_bundles_root(tmp_path / "custom") == (tmp_path / "custom").resolve()

    payload = b"hello spicyentities"
    reader = HashingReader(io.BytesIO(payload))
    assert reader.read() == payload
    assert reader.byte_count == len(payload)
    assert reader.hexdigest == sha256_bytes(payload)

    sample = tmp_path / "sample.bin"
    sample.write_bytes(payload)
    rec_path = tmp_path / "receipts.jsonl"
    write_receipts_jsonl(
        rec_path,
        [CaptureReceipt(path="sample.bin", sha256=sha256_bytes(payload), bytes=len(payload), url="https://example.org/x")],
    )
    loaded = read_receipts_jsonl(rec_path)
    assert len(loaded) == 1
    assert verify_receipt_digests(tmp_path, loaded) == []

    sample.write_bytes(b"tampered")
    errs = verify_receipt_digests(tmp_path, loaded)
    assert len(errs) == 1 and "mismatch" in errs[0]


# --- P1, P2, P3 pure logic tests ------------------------------------------------------------------


def test_p1_parse_legislator_yaml_holds_bioguide_previous() -> None:
    sample_yaml = """- id:
    bioguide: G000408
    bioguide_previous:
      - W000790
    fec:
      - H4UT02067
    govtrack: 400001
  name:
    first: Enid
    last: Greene
  bio:
    birthday: '1958-06-05'
    gender: F
  terms:
    - type: rep
      start: '1995-01-04'
      end: '1997-01-03'
      state: UT
      district: 2
      party: Republican
"""
    receipt = {"url": "https://example.org/hist.yaml", "sha256": "a" * 64, "fetched_at": "2026-12-04T00:00:00Z"}
    parsed = p1_legislators.parse_legislator_yaml(
        sample_yaml, filename="legislators-historical.yaml", receipt=receipt, upstream_commit="feb08e19f01fbdb2"
    )
    assert len(parsed["people"]) == 1
    assert parsed["people"][0]["source_identifier"] == "G000408"
    systems = {r["source_system"] for r in parsed["entity_identifiers"]}
    assert systems == {"bioguide", "bioguide_previous", "fec_candidate", "govtrack"}
    assert len(parsed["crosswalk_judgements_held"]) == 1
    assert parsed["crosswalk_judgements_held"][0]["right_source_system"] == "bioguide_previous"
    assert len(parsed["crosswalk_judgements"]) == 2


def test_p2_build_and_voteview_diff(tmp_path: Path) -> None:
    vv_old = tmp_path / "vv_old.csv"
    vv_new = tmp_path / "vv_new.csv"
    dime = tmp_path / "dime.csv"

    header = ["congress", "chamber", "icpsr", "state_abbrev", "bioguide_id", "bioname", "party_code", "nominate_dim1"]
    with vv_old.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerow(["119", "House", "22336", "CA", "K000401", "KILEY, Kevin", "200", "0.45"])
    with vv_new.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerow(["119", "House", "22336", "CA", "K000401", "KILEY, Kevin", "200", "0.46"])
        w.writerow(["119", "House", "92336", "CA", "K000401", "KILEY, Kevin", "328", "0.40"])

    diff = p2_voteview_dime.diff_voteview_members(vv_old, vv_new)
    assert diff["added_count"] == 1
    assert diff["identity_field_changes_count"] == 0  # nominate_dim1 is a score field, not an identity field
    assert diff["bioguide_icpsr_remaps"] == {"K000401": [["22336"], ["22336", "92336"]]}

    with dime.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow([
            "bonica.rid", "cycle", "seat", "state", "name", "recipient.type",
            "Cand.ID", "FEC.ID", "ICPSR", "ICPSR2", "before.switch.ICPSR", "after.switch.ICPSR", "NID",
        ])
        w.writerow(["cand100", "2024", "federal:house", "CA", "KILEY, KEVIN", "cand", "H2CA03152", "", "", "22336", "", "", ""])
        w.writerow(["comm999", "2024", "federal:committee", "CA", "SOME PAC", "comm", "H2CA03152", "C00111111", "", "22336", "", "", ""])

    counts = p2_voteview_dime.build_p2_bundle(vv_old, dime, tmp_path / "p2_out", voteview_version="voteview@2026-12-06")
    assert counts["dime_person_rids.parquet"] == 1  # committee row excluded!
    assert counts["judgement_candidates.parquet"] == 3


def test_p3_build_holds_deprecated_and_misfits(tmp_path: Path) -> None:
    pull_a = tmp_path / "raw" / "pullA"
    pull_b = tmp_path / "raw" / "pullB"
    pull_a.mkdir(parents=True)
    pull_b.mkdir(parents=True)

    p1157_json = pull_a / "p1157.json"
    p1157_json.write_text(json.dumps({
        "results": {
            "bindings": [
                {
                    "item": {"value": "http://www.wikidata.org/entity/Q100"},
                    "st": {"value": "http://www.wikidata.org/entity/statement/Q100-1"},
                    "value": {"value": "A000001"},
                    "rank": {"value": "http://wikiba.se/ontology#NormalRank"},
                    "label_en": {"value": "Example Member"},
                },
                {
                    "item": {"value": "http://www.wikidata.org/entity/Q100"},
                    "st": {"value": "http://www.wikidata.org/entity/statement/Q100-2"},
                    "value": {"value": "S000605"},
                    "rank": {"value": "http://wikiba.se/ontology#DeprecatedRank"},
                    "label_en": {"value": "Example Member"},
                },
            ]
        }
    }), encoding="utf-8")
    Path(f"{p1157_json}.receipt.json").write_text(json.dumps({
        "url": "https://query.wikidata.org/sparql",
        "query": "SELECT ?item ?st ?value ?rank WHERE { ?item p:P1157 ?st . ?st ps:P1157 ?value }",
        "query_sha256": "b" * 64,
        "sha256": "c" * 64,
        "fetched_at": "2026-12-04T19:35:00Z",
    }), encoding="utf-8")

    stats = p3_wikidata.build_p3_bundle(tmp_path / "raw", tmp_path / "bundle")
    assert stats["rows"]["entity_identifiers"] == 2
    assert stats["rows"]["crosswalk_judgements"] == 1
    assert stats["anomaly_kinds"]["deprecated_claim"] == 1


# --- P4, P5, GOV, LAND-3 tests --------------------------------------------------------------------


def test_p4_gleif_checksum_classification_and_flags() -> None:
    # Real ISO 17442 LEI check digit validation
    assert p4_registrants.lei_checksum_valid("54930084UKLVMY22DS16") is True
    assert p4_registrants.lei_checksum_valid("54930084UKLVMY22DS99") is False
    assert p4_registrants.lei_checksum_valid("SHORT") is False

    assert p4_registrants.classify_gleif_registered_as("320193", "RA000665") == ("cik", "0000320193")
    assert p4_registrants.classify_gleif_registered_as("S000012345", "RA000665") == ("sec_series", "S000012345")
    assert p4_registrants.classify_gleif_registered_as("003511", "RA000744") == ("fdic_cert", "3511")
    assert p4_registrants.classify_gleif_registered_as("805-1234567890", "RA000665") == ("sec_private_fund_id", "805-1234567890")

    flags = p4_registrants.gleif_record_flags(
        {
            "lei": "54930084UKLVMY22DS16",
            "subset": "RA000665-edgar",
            "registered_as_kind": "cik",
            "registered_as_raw": "320193",
            "registered_as_norm": "0000320193",
            "registration_status": "ISSUED",
            "entity_status": "ACTIVE",
            "category": "SOLE_PROPRIETOR",
            "validated_as": "320193",
        },
        dup_ids={},
        lei_counts={"54930084UKLVMY22DS16": 1},
    )
    assert "cik_unpadded_in_source" in flags
    assert "sole_proprietor_natural_person" in flags


def test_p5_helpers_and_land3_unitid_locations(tmp_path: Path) -> None:
    assert p5_schools.clean_ipeds_value("-2") == ""
    assert p5_schools.normalize_opeid8("123400") == "00123400"
    assert p5_schools.normalize_ein("12-3456789") == "123456789"
    assert p5_schools.split_ialias("MIT | Mass Inst of Tech; Tech") == ["MIT", "Mass Inst of Tech", "Tech"]
    assert p5_schools.classify_wikidata_subunit(["university building"]) == "other"
    assert p5_schools.classify_wikidata_subunit(["law school"]) == "school_level"

    # End-to-end P5 + LAND-3 fixture
    p5_dir = tmp_path / "P5"
    hd_dir = p5_dir / "raw" / "ipeds_hd"
    hd_dir.mkdir(parents=True)
    for yr, city, st, opeid in ((2021, "Oakland", "CA", "00123800"), (2022, "Boston", "MA", "00219900")):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr(
                f"hd{yr}.csv",
                f"UNITID,INSTNM,CITY,STABBR,OPEID,EIN,ACT,IALIAS,F1SYSCOD,F1SYSNAM,NEWID,CLOSEDAT,DEATHYR,SECTOR,INSTCAT,WEBADDR\n"
                f"118888,School {yr},{city},{st},{opeid},123456789,A,Alias {yr},-2,-2,-2,-2,-2,2,2,example.edu\n",
            )
        (hd_dir / f"HD{yr}.zip").write_bytes(buf.getvalue())

    assert p5_schools.write_p5_receipts(p5_dir) == 2
    counts = p5_schools.build_p5_bundle(p5_dir)
    assert counts["institutions"] == 1
    assert counts["ipeds_unitid_reuse_candidates"] == 1

    loc_out = tmp_path / "unitid_locations.parquet"
    loc_summary = land3_unitid.extract_unitid_locations(p5_dir, loc_out)
    assert loc_summary == {"rows": 2, "unitids": 1}
    rows = pq.read_table(loc_out).to_pylist()
    assert [(r["year"], r["city"], r["state"]) for r in rows] == [(2021, "Oakland", "CA"), (2022, "Boston", "MA")]

    # Tampered HD zip MUST be refused against receipts.jsonl
    (hd_dir / "HD2022.zip").write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="differs from its receipt"):
        land3_unitid.extract_unitid_locations(p5_dir, loc_out)


def test_gov_bodies_fiscal_urns_and_court_seat_prefixes() -> None:
    assert gov_bodies.fiscal_urn("cgac", "020") == "urn:ref:cgac:020"
    gov_bodies.validate_no_bare_fiscal_values([{"cgac_urn": "urn:ref:cgac:020"}], ("cgac_urn",))
    with pytest.raises(ValueError, match="Bare non-URN"):
        gov_bodies.validate_no_bare_fiscal_values([{"cgac_urn": "020"}], ("cgac_urn",))

    hits = [
        {"fhorgid": 1, "fhorgtype": "Department/Ind. Agency"},
        {"fhorgid": 2, "fhorgtype": "Sub-Tier"},
    ]
    picked, rule = gov_bodies.disambiguate_fh_holder(hits, "TRUE")
    assert picked is not None and picked["fhorgid"] == 1 and rule == "levelDisambiguated"

    assert gov_bodies.extract_fjc_seat_prefix("SCT0001") == "SCT"
    assert gov_bodies.seat_prefix_to_courtlistener_id("SCT", {"scotus", "ca9"}) == ("scotus", "exception-table")
    assert gov_bodies.seat_prefix_to_courtlistener_id("CA9", {"scotus", "ca9"}) == ("ca9", "lowercase-prefix")


# --- RL4 & RL5 tests ------------------------------------------------------------------------------


def test_rl4_sec_insiders_builder(tmp_path: Path) -> None:
    assert rl4_sec_insiders.map_insider_role("Director", "Director") == ("director_of", None)
    assert rl4_sec_insiders.map_insider_role("Officer", "Chief Financial Officer") == ("officer_of", "Chief Financial Officer")
    assert rl4_sec_insiders.is_period_usable(dt.date(2026, 1, 15), dt.date(2026, 1, 17)) is True
    assert rl4_sec_insiders.is_period_usable(dt.date(1987, 10, 15), dt.date(2026, 1, 17)) is False

    qdir = tmp_path / "extracted" / "2026q1"
    qdir.mkdir(parents=True)
    (qdir / "SUBMISSION.tsv").write_text(
        "ACCESSION_NUMBER\tFILING_DATE\tPERIOD_OF_REPORT\tDOCUMENT_TYPE\tISSUERCIK\tISSUERNAME\n"
        "0001-26-000001\t15-JAN-2026\t10-JAN-2026\t3\t0000320193\tAPPLE INC\n",
        encoding="utf-8",
    )
    (qdir / "REPORTINGOWNER.tsv").write_text(
        "ACCESSION_NUMBER\tRPTOWNERCIK\tRPTOWNERNAME\tRPTOWNER_RELATIONSHIP\tRPTOWNER_TITLE\tRPTOWNER_TXT\tRPTOWNER_STREET1\n"
        "0001-26-000001\t0001214156\tCOOK TIMOTHY D\tDirector,Officer\tCEO\t\t123 PRIVATE ST\n",
        encoding="utf-8",
    )
    out = tmp_path / "out"
    counts = rl4_sec_insiders.build_rl4_bundle(tmp_path / "extracted", out)
    assert counts["rl4_standing_role_edges"] == 2
    standing = pq.read_table(out / "rl4_standing_role_edges.parquet")
    assert "RPTOWNER_STREET1" not in standing.column_names
    assert all(r["validity_basis"] == "stated" for r in standing.to_pylist())
    issuers = pq.read_table(out / "rl4_issuer_ciks.parquet")
    assert "source_identifier" in issuers.column_names
    assert issuers.to_pylist()[0]["source_identifier"] == "0000320193"


def test_rl5_usaspending_statutory_wall_and_bundle_build(tmp_path: Path) -> None:
    child_uei = "AAA111BBB222"
    parent_uei = "CCC333DDD444"
    indiv_uei = "EEE555FFF666"
    child_rid = rl5_usaspending.recipient_id_for_uei(child_uei)
    indiv_rid = rl5_usaspending.recipient_id_for_uei(indiv_uei)

    assert rl5_usaspending.classify_recipient_kind(["sole_proprietorship"]) == "individual"
    assert rl5_usaspending.classify_parent_outcome("individual", "business", "Jane", "Corp") == "excluded-individual-child"
    assert rl5_usaspending.classify_parent_outcome("business", "business", "Acme LLC", "Acme LLC") == "held-same-name"
    assert rl5_usaspending.classify_parent_outcome("business", "business", "Acme Sub LLC", "Acme Holdings Inc") == "landed"

    # Build minimal end-to-end RL5 fixture
    seed_path = tmp_path / "usaspending_recipients.parquet"
    pq.write_table(
        pa.Table.from_pylist([
            {"recipient_id": child_rid, "uei": child_uei, "recipient_level": "C"},
            {"recipient_id": indiv_rid, "uei": indiv_uei, "recipient_level": "C"},
        ]),
        seed_path,
    )
    seed_bytes = seed_path.read_bytes()
    index_path = tmp_path / "publication.v2.json"
    index_path.write_text(json.dumps({
        "families": {
            "usaspending-recipients": {
                "prefix": "generations/usaspending-recipients/abc",
                "artifactDigest": "sha256:" + "1" * 64,
                "publishedAt": "2026-12-04T00:00:00Z",
                "tables": {
                    seed_path.name: {
                        "sha256": "sha256:" + sha256_bytes(seed_bytes),
                        "byteSize": len(seed_bytes),
                        "rows": 2,
                    }
                },
            }
        }
    }), encoding="utf-8")

    profiles_path = tmp_path / "profiles.jsonl"
    profiles_path.write_text(
        "\n".join([
            json.dumps({
                "recipient_id": child_rid,
                "url": f"https://api.usaspending.gov/api/v2/recipient/{child_rid}/",
                "status": 200,
                "fetched_at": "2026-12-05T00:00:00Z",
                "body": json.dumps({
                    "recipient_id": child_rid, "recipient_level": "C",
                    "uei": child_uei, "name": "ACME SUB LLC",
                    "parent_uei": parent_uei, "parent_name": "ACME HOLDINGS INC",
                    "business_types": ["category_business"], "parents": [],
                }),
            }),
            json.dumps({
                "recipient_id": indiv_rid,
                "url": f"https://api.usaspending.gov/api/v2/recipient/{indiv_rid}/",
                "status": 200,
                "fetched_at": "2026-12-05T00:00:00Z",
                "body": json.dumps({
                    "recipient_id": indiv_rid, "recipient_level": "C",
                    "uei": indiv_uei, "name": "PRIVATE PERSON",
                    "parent_uei": parent_uei, "parent_name": "ACME HOLDINGS INC",
                    "business_types": ["sole_proprietorship"], "parents": [],
                }),
            }),
        ]) + "\n",
        encoding="utf-8",
    )

    bulk_zip = tmp_path / "All_PrimeTransactions_2026-12-05.zip"
    with zipfile.ZipFile(bulk_zip, "w") as zf:
        zf.writestr(
            "All_Contracts_PrimeTransactions_1.csv",
            "recipient_uei,recipient_name,recipient_parent_uei,recipient_parent_name,action_date\n"
            f"{child_uei},ACME SUB LLC,{parent_uei},ACME HOLDINGS INC,2026-06-01\n"
            f"{indiv_uei},PRIVATE PERSON,{parent_uei},ACME HOLDINGS INC,2026-06-01\n",
        )

    out_dir = tmp_path / "out"
    summary = rl5_usaspending.build_rl5_bundle(
        profiles=[profiles_path],
        bulk_zip=bulk_zip,
        seed_parquet=seed_path,
        publication_index=index_path,
        output_dir=out_dir,
        bundles_root=tmp_path,
    )
    assert summary["edges"] == 2  # A (recipient-profile) + B (prime-transaction-parent) for child_uei
    edges = pq.read_table(out_dir / "rl5_ultimate_parent_edges.parquet").to_pylist()
    assert all(e["subject_identifier"] == child_uei for e in edges)
    # Statutory wall: sole_proprietorship individual UEI must NEVER appear in any output file
    endpoints = pq.read_table(out_dir / "rl5_endpoint_ueis.parquet").to_pylist()
    assert indiv_uei not in {r["source_identifier"] for r in endpoints}
    assert (out_dir / "RECEIPTS.json").is_file()


# --- Witness audit, CC, and EST tests -------------------------------------------------------------


def test_witness_audit_chain_draw_and_replay(tmp_path: Path) -> None:
    e1_body = {"event_ordinal": 1, "witness_key": "wk1", "decision": "accepted"}
    e1_id = "sha256:" + sha256(json.dumps(e1_body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    e2_body = {"event_ordinal": 2, "witness_key": "wk2", "decision": "accepted"}
    e2_id = "sha256:" + sha256(json.dumps(e2_body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    dec_path = tmp_path / "decisions.parquet"
    pq.write_table(
        pa.Table.from_pylist([
            {"event_ordinal": 1, "event_id": e1_id, "previous_event_id": None, "event_json": json.dumps({**e1_body, "event_id": e1_id})},
            {"event_ordinal": 2, "event_id": e2_id, "previous_event_id": e1_id, "event_json": json.dumps({**e2_body, "event_id": e2_id})},
        ]),
        dec_path,
    )
    check = witness_audit.verify_decision_hash_chain(dec_path)
    assert check == {"rows": 2, "chain_breaks": 0, "event_id_mismatch": 0, "head": e2_id}

    picks = witness_audit.draw_stratified_audit_picks(
        [
            {"candidate_id": "c1", "witness_key": "wk1", "external_native_id": "lda:1", "wk_lobbyists": 2, "lda_same_name_ids": 1, "lda_role": "registrant", "org_raw_differs": False, "gap": 1, "tbound": "hearing_date"},
            {"candidate_id": "c2", "witness_key": "wk1", "external_native_id": "lda:2", "wk_lobbyists": 2, "lda_same_name_ids": 1, "lda_role": "registrant", "org_raw_differs": False, "gap": 1, "tbound": "hearing_date"},
            {"candidate_id": "c3", "witness_key": "wk3", "external_native_id": "lda:3", "wk_lobbyists": 1, "lda_same_name_ids": 1, "lda_role": "registrant", "org_raw_differs": False, "gap": 1, "tbound": "hearing_date"},
        ],
        seed=20261205,
    )
    assert len({p["witness_key"] for p in picks}) == len(picks)
    assert len({p["external_native_id"] for p in picks}) == len(picks)

    text_str = "Witness Jane Doe testified on behalf of Civic Alliance."
    text_bytes = text_str.encode("utf-8")
    span_start = text_bytes.index(b"Civic Alliance")
    span_end = span_start + len(b"Civic Alliance")
    texts_pq = tmp_path / "texts.parquet"
    pq.write_table(
        pa.Table.from_pylist([{
            "body_sha": "sha1",
            "text": text_str,
            "text_sha256": sha256_bytes(text_bytes),
            "page_offsets": [0],
            "ocr_pages": [],
        }]),
        texts_pq,
    )
    sheet = tmp_path / "read-sheet.jsonl"
    sheet.write_text(json.dumps({
        "claim_id": "clm-1",
        "body_sha": "sha1",
        "text_sha256": sha256_bytes(text_bytes),
        "span": [span_start, span_end],
        "evidence": "Civic Alliance",
        "on_ocr_page": False,
        "type": "affiliation",
        "subject": "Jane Doe",
    }) + "\n", encoding="utf-8")
    replay = witness_audit.replay_read_sheet(texts_pq, sheet)
    assert replay["rows"] == 1 and replay["replay_failures"] == 0


def test_cc_and_estimators_pure_python_clopper_pearson() -> None:
    item = cc_eval.make_challenge_item(
        "reissued-bioguide",
        "person",
        ("bioguide", "W000790"),
        ("bioguide_previous", "W000790"),
        "different",
        "Bioguide re-issued W000790.",
        {"file": "P1/BUNDLE.md"},
        added="2026-12-04",
    )
    assert item["item_id"].startswith("ch-")
    assert item["left"]["system"] == "bioguide"
    assert item["right"]["system"] == "bioguide_previous"

    # Pure-Python Clopper-Pearson must match every published reference value in CP_REFERENCE
    for k, n, field, expected in estimators.CP_REFERENCE:
        got = estimators.clopper_pearson(k, n)
        assert got is not None
        assert abs(got[field] - expected) <= 5e-5, (k, n, field, got[field], expected)

    est = estimators.stratified_estimate([
        {"stratum": "s1", "N": 1000, "n": 100, "k": 100, "census": False},
        {"stratum": "s2", "N": 500, "n": 50, "k": 50, "census": False},
    ])
    assert est["point"] == 1.0
    assert est["one_sided_lower"] > 0.97

    assert estimators.compact_ranges([115, 116, 117, 119]) == "115-117,119"
    vv_side = estimators.format_voteview_blind_side(
        "22336",
        [{"chamber": "House", "state_abbrev": "CA", "district_code": "3", "congress": "119", "party_code": "200", "bioname": "KILEY, Kevin", "born": "1985.0", "died": ""}],
    )
    assert vv_side["right_name"] == "KILEY, Kevin"
    assert "bioguide" not in vv_side["right_other_identifiers"].lower()
