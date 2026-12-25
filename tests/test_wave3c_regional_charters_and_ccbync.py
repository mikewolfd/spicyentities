"""Wave 3C tests for RegionalStateChartersConnector (Ring-1/Ring-2 + phase_cache) & CcByNcPublicConnector (ss-k7uc)."""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import tarfile
import zipfile
from datetime import date
from pathlib import Path

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine
from spicyentities.connector_engine import (
    PhaseCacheCorruptionError,
    StatutoryWallViolationError,
)
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    validate_arrow_table_schema,
    validate_connector_registration,
)
from spicyentities.connectors.cc_by_nc_sources import (
    CC_BY_NC_ATTRIBUTION_FILENAME,
    NON_COMMERCIAL_LICENSE_NOTICE,
    CcByNcPublicConnector,
    EnclaveOrUnverifiedSourceRefusedError,
)
from spicyentities.connectors.il_ia_la_ri_charters import (
    RING2_REGIONAL_CHARTERS_MANIFEST_FILENAME,
    RING2_REGIONAL_CHARTERS_REF_FILENAME,
    RegionalStateChartersConnector,
)
from spicyentities.connectors.state_charters import (
    RING2_STATE_CHARTERS_REF_SCHEMA,
    RULING_MANAGER_CYCLE,
)

AS_OF = date(2026, 12, 25)


def _pin(path: Path, *, system: str = "state_charter", scope: str = "test:wave3c") -> ConnectorInputPin:
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-25T00:00:00Z",
        scope=scope,
    )


def _make_base_tables(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    orgs_p = root / "organizations.parquet"
    ids_p = root / "entity-identifiers.parquet"

    pq.write_table(
        pa.table({
            "org_id": ["org:1111111111111111", "org:2222222222222222", "org:3333333333333333"],
            "canonical_name": ["Prairie Holding LLC", "ACME TRACKER CORP", "Eliza Coffee Memorial Hospital"],
            "status": ["active", "active", "active"],
            "audience": ["publishable", "publishable", "publishable"],
        }),
        orgs_p,
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["organization"] * 5,
            "org_id": [
                "org:1111111111111111",
                "org:1111111111111111",
                "org:2222222222222222",
                "org:3333333333333333",
                "org:3333333333333333",
            ],
            "source_system": ["sam", "gleif_ra_entity", "sam", "cms_pac_id", "cms_ccn"],
            "source_identifier": [
                "YLQMY5SGNE55",
                "RA000608|US-IL|00000019",
                "ZZZZ12345678",
                "1234567890",
                "010006",
            ],
            "is_primary": [True, False, True, True, False],
            "valid_from": pa.array([date(2020, 1, 1)] * 5, type=pa.date32()),
            "valid_through": pa.array([None] * 5, type=pa.date32()),
            "audience": ["publishable"] * 5,
        }),
        ids_p,
    )
    return {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
    }


# ---------------------------------------------------------------------------
# 1. RegionalStateChartersConnector: IL/IA/LA/RI/CT + Ring-1/Ring-2 + sidecars
# ---------------------------------------------------------------------------


def test_regional_state_charters_ring1_ring2_disjoint_and_privacy_wall(tmp_path: Path) -> None:
    base_tables = _make_base_tables(tmp_path / "base")

    # IL 2026 COBOL ZIPs: 00000019 matches base GLEIF RA000608; 00000027 manages 00000035; 00000041/42 form a cycle!
    il_mst = tmp_path / "llcallmst_20260712.zip"
    with zipfile.ZipFile(il_mst, "w") as zf:
        lines = [
            "RUN DATE=20260623   FILE:LLC MASTER DATA",
            "00000019006748002020010120150101000000001IL123 SECRET RESIDENTIAL ST                     CHICAGO                       606140000IL0000000",
            "00000027006748002020010120160101000000001IL456 PRIVATE AVE                               CHICAGO                       606140000IL0000000",
            "00000035006748002020010120170101000000001IL789 HOME RD                                   CHICAGO                       606140000IL0000000",
            "00000041006748002020010120180101000000001IL111 LOOP ST                                   CHICAGO                       606140000IL0000000",
            "00000042006748002020010120180101000000001IL222 LOOP ST                                   CHICAGO                       606140000IL0000000",
            "00000099006748002020010120190101000000001IL999 UNLINKED LN                               CHICAGO                       606140000IL0000000",
            "END OF FILE RECORD COUNT=0000006",
        ]
        zf.writestr("llcallmst.txt", "\n".join(lines) + "\n")

    il_nam = tmp_path / "llcallnam_20260907.zip"
    with zipfile.ZipFile(il_nam, "w") as zf:
        lines = [
            "RUN DATE=20260822   FILE:LLC MASTER NAME DATA",
            "00000019PRAIRIE HOLDING LLC",
            "00000027MIDWEST MANAGER CORP",
            "00000035HEARTLAND OPERATING LLC",
            "00000041CYCLE ALPHA LLC",
            "00000042CYCLE BETA LLC",
            "00000099ISOLATED RING TWO LLC",
        ]
        zf.writestr("llcallnam.txt", "\n".join(lines) + "\n")

    il_mgr = tmp_path / "llcallmgr_20261223.zip"
    with zipfile.ZipFile(il_mgr, "w") as zf:
        def _mgr_line(fnum: str, name: str) -> str:
            return f"{fnum}{name:<60}{'999 PERSONAL HOME ST':<45}{'CHICAGO':<30}{'IL'}{'606140000'}202501011"
        lines = [
            "RUN DATE=20261222   FILE:LLC MANAGER DATA",
            _mgr_line("00000035", "MIDWEST MANAGER CORP"),       # Corporate manager -> Ring-1 edge!
            _mgr_line("00000035", "JOHN PRIVATE CITIZEN"),        # Natural person -> MUST BE DROPPED!
            _mgr_line("00000041", "CYCLE BETA LLC"),              # Tarjan SCC cycle -> QUARANTINED!
            _mgr_line("00000042", "CYCLE ALPHA LLC"),             # Tarjan SCC cycle -> QUARANTINED!
        ]
        zf.writestr("llcallmgr.txt", "\n".join(lines) + "\n")

    # IA active CSV ZIP with triple-quote quirk
    ia_zip = tmp_path / "ia_active_554.zip"
    with zipfile.ZipFile(ia_zip, "w") as zf:
        zf.writestr(
            "active_iowa.csv",
            'corp_number,legal_name,corporation_type,effective_date,registered_agent,ra_address_1\n'
            '463356,""" THE WOOD DOCTOR, L. C. """,34 - DOMESTIC LLC,2013-08-31,TRACY NERISON,1745 20TH ST NW\n',
        )

    # LA weekly NewCorp tar.gz with agent/address PII
    la_tgz = tmp_path / "la_newcorp.tar.gz"
    la_txt = (
        "New Domestic Filings: 12/13/2026 to 12/20/2026\n\n"
        "\t47303015K   12/14/2026   BAYOU LOGISTICS LLC   223 SYLVESTER AVE RACELAND, LA 70394\n"
        "\tAgent: BARRY INGRAM  223 SYLVESTER AVE RACELAND, LA 70394\n"
        "\tMember/Manager: BARRY INGRAM  223 SYLVESTER AVE RACELAND, LA 70394\n"
    ).encode("utf-8")
    with tarfile.open(la_tgz, "w:gz") as tf:
        ti = tarfile.TarInfo("la_newcorp/2026-12-22_NewCorp.txt")
        ti.size = len(la_txt)
        tf.addfile(ti, io.BytesIO(la_txt))

    # RI weekly TSV tar.gz with duplicate corp_id row
    ri_tgz = tmp_path / "ri_weekly.tar.gz"
    ri_txt = (
        "corp_id\tcorp_name\tincorp_dt\tcharter\tagent\tagent_street\n"
        "1819970\tExeter Food Pantry Inc\t2026-12-07 00:00:00\tNon-Profit\tJOSHUA TRESTON\t37 CEDAR POND\n"
        "1819970\tExeter Food Pantry Inc\t2026-12-07 00:00:00\tNon-Profit\tJOSHUA TRESTON\t37 CEDAR POND\n"
    ).encode("utf-8")
    with tarfile.open(ri_tgz, "w:gz") as tf:
        ti = tarfile.TarInfo("ri_weekly/2026-12-13.txt")
        ti.size = len(ri_txt)
        tf.addfile(ti, io.BytesIO(ri_txt))

    # Pre-stripped CT corporate managers Parquet (with planted natural-person row to verify re-filtering!)
    ct_mgr_pq = tmp_path / "ct_managers.parquet"
    pq.write_table(
        pa.table({
            "charter_id": ["US-CT|0006468", "US-CT|0006468"],
            "manager_name_raw": ["BREWER YACHT YARD GROUP, INC.", "JANE NATURAL PERSON"],
            "manager_name_norm": ["BREWER YACHT YARD GROUP INC", "JANE NATURAL PERSON"],
            "manager_role_raw": ["PRINCIPAL", "PRINCIPAL"],
            "manager_charter_id_optional": ["US-CT|0008766", None],
            "source_locator_json": ["{}", "{}"],
        }),
        ct_mgr_pq,
    )

    pins = {
        "il_llc_master": _pin(il_mst),
        "il_llc_names": _pin(il_nam),
        "il_llc_managers": _pin(il_mgr),
        "ia_charters": _pin(ia_zip),
        "la_charters": _pin(la_tgz),
        "ri_charters": _pin(ri_tgz),
        "ct_corporate_managers": _pin(ct_mgr_pq),
    }

    ring2_dir = tmp_path / "ring2_out"
    conn = RegionalStateChartersConnector(linked_only_ring1=True, ring2_export_dir=ring2_dir)
    assert validate_connector_registration(conn, allow_tier2_mint=True) == []
    assert RegionalStateChartersConnector.CACHE_KEY_EXCLUDED_CONFIG_FIELDS == ("ring2_export_dir",)
    assert conn.external_sidecar_targets() == (
        ring2_dir / RING2_REGIONAL_CHARTERS_REF_FILENAME,
        ring2_dir / RING2_REGIONAL_CHARTERS_MANIFEST_FILENAME,
    )
    assert RegionalStateChartersConnector().external_sidecar_targets() == ()

    out = conn.extract(
        ConnectorContext(as_of=AS_OF, base_tables=base_tables, scratch_dir=tmp_path / "scratch", input_pins=pins)
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )

    # 1. GLEIF RA exact corroboration on US-IL|00000019 -> sam:YLQMY5SGNE55
    assert out.id_claim.num_rows == 1
    assert out.id_claim.to_pylist()[0]["source_identifier"] == "US-IL|00000019"
    assert out.id_claim.to_pylist()[0]["anchor_identifier"] == "YLQMY5SGNE55"

    # 2. Corporate-only manager edges (acyclic IL + CT kept; cycle IL 41<->42 quarantined; natural persons dropped!)
    rels = out.rel_claim.to_pylist()
    edge_pairs = {(r["subject_identifier"], r["object_identifier"]) for r in rels}
    assert edge_pairs == {
        ("US-IL|00000027", "US-IL|00000035"),
        ("US-CT|0008766", "US-CT|0006468"),
    }
    cycle_holds = [r for r in out.judgement_or_queue.to_pylist() if r["ruling"] == RULING_MANAGER_CYCLE]
    assert len(cycle_holds) == 2

    # 3. Ring-1 vs Ring-2 strict disjointness + ZERO org_id / person_id / PII in Ring-2 Parquet!
    ring1_obs_cids = {r["anchor_identifier"] for r in out.entity_obs.to_pylist()}
    assert ring1_obs_cids == {"US-IL|00000027", "US-IL|00000035"}

    ring2_pq = ring2_dir / RING2_REGIONAL_CHARTERS_REF_FILENAME
    ring2_mf = ring2_dir / RING2_REGIONAL_CHARTERS_MANIFEST_FILENAME
    assert ring2_pq.is_file() and ring2_mf.is_file()
    ring2_tbl = pq.read_table(ring2_pq)
    validate_arrow_table_schema(ring2_tbl, RING2_STATE_CHARTERS_REF_SCHEMA, label="ring2_regional")
    assert "org_id" not in ring2_tbl.schema.names
    assert "person_id" not in ring2_tbl.schema.names

    ring2_cids = {r["state_charter_id"] for r in ring2_tbl.to_pylist()}
    assert ring2_cids == {
        "US-IL|00000041",
        "US-IL|00000042",
        "US-IL|00000099",
        "US-IA|463356",
        "US-LA|47303015K",
        "US-RI|1819970",
    }
    assert ring2_cids.isdisjoint(ring1_obs_cids | {"US-IL|00000019"})

    # IA triple-quote stripped cleanly & ZERO residential/agent PII anywhere!
    ia_row = next(r for r in ring2_tbl.to_pylist() if r["state_charter_id"] == "US-IA|463356")
    assert ia_row["legal_name"] == "THE WOOD DOCTOR, L. C."

    all_blob = json.dumps(out.entity_obs.to_pylist() + rels + ring2_tbl.to_pylist(), default=str)
    for pii in ("JOHN PRIVATE CITIZEN", "JANE NATURAL PERSON", "BARRY INGRAM", "TRACY NERISON", "JOSHUA TRESTON", "SECRET RESIDENTIAL", "SYLVESTER AVE"):
        assert pii not in all_blob

    # 4. Verify connector_engine external_sidecar_targets hashing & phase-cache tamper detection!
    recorded = connector_engine._hash_external_sidecars([conn], label="test_ring2")
    assert "regional_state_charters" in recorded
    assert {e["filename"] for e in recorded["regional_state_charters"]} == {
        RING2_REGIONAL_CHARTERS_REF_FILENAME,
        RING2_REGIONAL_CHARTERS_MANIFEST_FILENAME,
    }
    # Symlink sidecar refusal via connector_engine
    sym_ring2 = tmp_path / "sym_ring2"
    sym_ring2.symlink_to(ring2_dir)
    with pytest.raises(ValueError, match="symlink"):
        RegionalStateChartersConnector(linked_only_ring1=True, ring2_export_dir=sym_ring2)

    with pytest.raises(ValueError, match="remote URI"):
        RegionalStateChartersConnector(linked_only_ring1=True, ring2_export_dir=Path("s3://bucket/ring2"))

    # Tampered sidecar SHA-256 detected cleanly by phase_cache verification helper
    recorded_map = {e["filename"]: e["sha256"] for e in recorded["regional_state_charters"]}
    ring2_pq.write_bytes(b"corrupted")
    rehashed = connector_engine._hash_external_sidecars([conn], label="test_ring2_after_tamper")
    rehashed_map = {e["filename"]: e["sha256"] for e in rehashed["regional_state_charters"]}
    assert rehashed_map[RING2_REGIONAL_CHARTERS_REF_FILENAME] != recorded_map[RING2_REGIONAL_CHARTERS_REF_FILENAME]
    # Also ensure PhaseCacheCorruptionError triggers when sidecar target is a symlink
    ring2_pq.unlink()
    dummy = tmp_path / "dummy.parquet"
    dummy.write_bytes(b"x")
    ring2_pq.symlink_to(dummy)
    with pytest.raises(PhaseCacheCorruptionError):
        connector_engine._collect_connector_external_sidecars(conn)


# ---------------------------------------------------------------------------
# 2. CcByNcPublicConnector (ss-k7uc): attribution + PII strip + enclave refusal
# ---------------------------------------------------------------------------


def test_cc_by_nc_connector_attribution_pii_strip_and_enclave_refusal(tmp_path: Path) -> None:
    base_tables = _make_base_tables(tmp_path / "base")

    # 1. OpenSanctions: 1 Company (w/ LEI + OC ID + sanctions) + 1 Person + 1 LegalEntity human bleed!
    os_gz = tmp_path / "opensanctions_targets.simple.csv.gz"
    with gzip.open(os_gz, "wt", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["id", "schema", "name", "aliases", "birth_date", "countries", "addresses", "identifiers", "sanctions", "phones", "emails", "program_ids", "dataset", "first_seen", "last_seen", "last_change"])
        w.writerow(["NK-1", "Company", "Shadow Holdings Ltd.", "", "", "ru", "123 Secret St", "5493001KJTIIGC8Y1R12;gb/12345678", "GLOMAG EO 13818", "+1-202-555-0144", "leak@shadow.org", "US-GLOMAG", "US OFAC", "2025-09-08T00:00:00", "2026-12-24", "2026-12-24"])
        w.writerow(["NK-2", "Person", "Sanavbari Nikitenko", "", "1992-06-28", "ru", "Home Apt 4", "", "INTERPOL", "", "person@mail.com", "INTERPOL-RN", "INTERPOL", "2024-03-04", "2026-12-24", "2026-12-24"])
        w.writerow(["NK-3", "LegalEntity", "Michael David Mummert", "", "", "us", "INMATE NUMBER: 38011-509, U.S. PENITENTIARY", "", "BIS DPL", "", "", "US-BIS-DPL", "US BIS", "2024-03-27", "2026-12-24", "2026-12-24"])
        w.writerow(["NK-4", "LegalEntity", "Paul Roles", "", "", "us", "", "", "FINRA Barred", "", "", "US-FINRA", "US FINRA", "2024-05-01", "2026-12-24", "2026-12-24"])

    # 2. DuckDuckGo Tracker Radar JSONL.GZ (1 matching base corp + 1 non-corp hobby site dropped)
    ddg_gz = tmp_path / "ddg_tracker_radar_entities.jsonl.gz"
    with gzip.open(ddg_gz, "wt", encoding="utf-8") as fh:
        fh.write(json.dumps({"name": "Acme Tracker Corp", "displayName": "AcmeTrack", "properties": ["acmetrack.com", "cdn.acmetrack.net"]}) + "\n")
        fh.write(json.dumps({"name": "#1 Chat Avenue", "displayName": "#1 Chat Avenue", "properties": ["chat-avenue.com"]}) + "\n")

    # 3. UVA/Duke corp-crime.csv
    uva_csv = tmp_path / "corp-crime.csv"
    with uva_csv.open("wt", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["COMPANY", "DISPOSITION_TYPE", "PRIMARY_CRIME_CODE", "DATE", "CASE_ID"])
        w.writerow(["Commonwealth Edison Co.", "DP", "Bribery", "2020-07-17", "1:20-cr-00368"])

    # 4. Philly Fed HMDA xlsx (LEI + hyphenated EIN + RSSD — NEVER anchor on EIN!)
    hmda_xlsx = tmp_path / "philly_fed_hmda.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["YEAR", "LEI", "TAXID", "NAMET", "RSSD", "NAMER"])
    ws.append([2025, "01ERPZV3DOLNXY2MLB90", "36-4040565", "LIBERTYVILLE BANK & TRUST CO", 2339795, "LIBERTYVILLE B&TC"])
    wb.save(hmda_xlsx)
    wb.close()

    # 5. Kim 2026 PE Hospital Deals xlsx (6-char CCN matching base hospital org!)
    kim_xlsx = tmp_path / "kim_2026_pe_hospitals.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["hospital_id", "hospital_cms_id", "deal_id", "deal_year", "hospital_name", "system_name", "deal_type"])
    ws.append(["H-001", "010006", "D-096", 2015, "Eliza Coffee Memorial Hospital", "RCCH HealthCare Partners", "LBO"])
    wb.save(kim_xlsx)
    wb.close()

    attr_dir = tmp_path / "attribution_out"
    conn = CcByNcPublicConnector(attribution_export_dir=attr_dir)
    assert validate_connector_registration(conn, allow_tier2_mint=True) == []
    assert conn.external_sidecar_targets() == (attr_dir / CC_BY_NC_ATTRIBUTION_FILENAME,)

    pins = {
        "opensanctions_targets": _pin(os_gz, system="lei"),
        "ddg_tracker_radar": _pin(ddg_gz, system="sam"),
        "uva_duke_prosecutions": _pin(uva_csv, system="federal_agencies"),
        "philly_fed_hmda": _pin(hmda_xlsx, system="lei"),
        "kim_2026_pe_hospitals": _pin(kim_xlsx, system="cms_ccn"),
    }
    out = conn.extract(
        ConnectorContext(as_of=AS_OF, base_tables=base_tables, scratch_dir=tmp_path / "s_nc", input_pins=pins)
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )

    # Verify mandatory license & attribution metadata on EVERY emitted obs / id / rel row!
    for tbl in (out.entity_obs, out.id_claim, out.rel_claim):
        for row in tbl.to_pylist():
            loc = row["evidence_locator"]
            assert '"license":' in loc and '"attribution":' in loc and '"non_commercial":true' in loc

    # Verify cc_by_nc_attribution.json written with NON_COMMERCIAL_LICENSE_NOTICE + all 5 sources
    attr_doc = json.loads((attr_dir / CC_BY_NC_ATTRIBUTION_FILENAME).read_text(encoding="utf-8"))
    assert attr_doc["non_commercial_license_notice"] == NON_COMMERCIAL_LICENSE_NOTICE
    assert {s["source_key"] for s in attr_doc["sources"]} == set(pins.keys())
    assert {s["license"] for s in attr_doc["sources"]} == {"CC-BY-NC 4.0", "CC-BY-NC-SA 4.0"}

    # Verify ZERO OpenSanctions Person / LegalEntity human bleed or contact PII leaked!
    all_blob = json.dumps(
        out.entity_obs.to_pylist() + out.id_claim.to_pylist() + out.rel_claim.to_pylist() + out.label_claim.to_pylist(),
        default=str,
    ).lower()
    for bad in ("nikitenko", "mummert", "paul roles", "1992-06-28", "leak@shadow.org", "555-0144", "inmate number"):
        assert bad not in all_blob, f"Unexpected PII or human leak in CC-BY-NC output: {bad}"

    # Verify HMDA EIN is strictly secondary (is_primary=False) & never an anchor_system!
    ein_claims = [r for r in out.id_claim.to_pylist() if r["source_system"] == "ein"]
    assert len(ein_claims) == 1
    assert ein_claims[0]["is_primary"] is False
    assert ein_claims[0]["anchor_system"] == "lei"
    assert all(r["anchor_system"] != "ein" for r in out.entity_obs.to_pylist())
    assert all(r["anchor_system"] != "cms_ccn" for r in out.label_claim.to_pylist())

    # Verify DDG Tracker Radar corroborated base org got domain matching_alias + displayName alias
    ddg_labels = {(r["anchor_identifier"], r["label_kind"], r["label"]) for r in out.label_claim.to_pylist()}
    assert ("ZZZZ12345678", "alias", "AcmeTrack") in ddg_labels
    assert ("ZZZZ12345678", "matching_alias", "acmetrack.com") in ddg_labels
    # Verify Kim 2026 resolved base hospital via cms_ccn onto its cms_pac_id primary anchor!
    assert ("1234567890", "alias", "Eliza Coffee Memorial Hospital (RCCH HealthCare Partners)") in ddg_labels

    # Planted negative controls: REFUSE local_validation enclave, CorpFam, PSLF, LittleSis, ICIJ, DISCERN, mirrors, statutory walls!
    for bad_name in ("corpfam_pairs.csv", "pslf_part_a.csv", "littlesis_entities.json", "icij_nodes.csv", "discern_2_0_1.csv", "bunkum_mirror.csv"):
        bad_f = tmp_path / bad_name
        bad_f.write_text("col1\nval1\n", encoding="utf-8")
        with pytest.raises(EnclaveOrUnverifiedSourceRefusedError):
            conn.extract(
                ConnectorContext(
                    as_of=AS_OF,
                    base_tables={},
                    scratch_dir=tmp_path / f"bad_{bad_name}",
                    input_pins={"opensanctions_targets": _pin(bad_f, system="lei")},
                )
            )

    donor_f = tmp_path / "fec_receipts_donors.csv"
    donor_f.write_text("contributor_name,contribution_receipt_amount\nJane,100\n", encoding="utf-8")
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "bad_donor",
                input_pins={"uva_duke_prosecutions": _pin(donor_f, system="federal_agencies")},
            )
        )
