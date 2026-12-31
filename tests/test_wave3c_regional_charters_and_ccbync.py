"""Wave 3C tests for RegionalStateChartersConnector (Ring-1/Ring-2 + phase_cache) & CcByNcPublicConnector (ss-k7uc)."""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import tarfile
import zipfile
from dataclasses import replace
from datetime import date
from pathlib import Path

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    EngineOptions,
    PhaseCacheCorruptionError,
    StatutoryWallViolationError,
    run_connectors,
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
from spicyentities.connectors.enforcement_tracker import EnforcementTrackerConnector
from spicyentities.connectors.il_ia_la_ri_charters import (
    RING2_REGIONAL_CHARTERS_MANIFEST_FILENAME,
    RING2_REGIONAL_CHARTERS_REF_FILENAME,
    RegionalStateChartersConnector,
)
from spicyentities.connectors.state_charters import (
    RING2_STATE_CHARTERS_REF_SCHEMA,
    RULING_AGENT_COLLISION,
    RULING_MANAGER_AMBIGUOUS,
    RULING_MANAGER_CYCLE,
)
from spicyentities.connectors.state_lobbying_40 import StateLobbying40Connector
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.statutory_agent_stoplist import (
    StoplistEntry,
    StoplistLookup,
    write_stoplist_parquet,
)
from tests.test_connector_gleif_rr import _OfflineDdkBackend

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
            "org_id": [
                "org:1111111111111111",
                "org:2222222222222222",
                "org:3333333333333333",
                "ref_org:4444444444444444",
                "ref_org:5555555555555555",
            ],
            "canonical_name": [
                "Prairie Holding LLC",
                "ACME TRACKER CORP",
                "Eliza Coffee Memorial Hospital",
                "Brewer Yacht Yard Group Inc",
                "Brewer Operating Marina LLC",
            ],
            "status": ["active"] * 5,
            "audience": ["publishable"] * 5,
        }),
        orgs_p,
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["organization"] * 7,
            "org_id": [
                "org:1111111111111111",
                "org:1111111111111111",
                "org:2222222222222222",
                "org:3333333333333333",
                "org:3333333333333333",
                "ref_org:4444444444444444",
                "ref_org:5555555555555555",
            ],
            "source_system": [
                "sam",
                "gleif_ra_entity",
                "sam",
                "cms_pac_id",
                "cms_ccn",
                "state_charter",
                "state_charter",
            ],
            "source_identifier": [
                "YLQMY5SGNE55",
                "RA000608|US-IL|00000019",
                "ZZZZ12345678",
                "1234567890",
                "010006",
                "US-CT|0008766",
                "US-CT|0006468",
            ],
            "is_primary": [True, False, True, True, False, True, True],
            "valid_from": pa.array([date(2020, 1, 1)] * 7, type=pa.date32()),
            "valid_through": pa.array([None] * 7, type=pa.date32()),
            "audience": ["publishable"] * 7,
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

    # Pre-stripped CT corporate managers Parquet:
    # - Row 1: valid admitted CT edge (US-CT|0008766 -> US-CT|0006468)
    # - Row 2: natural person -> dropped by privacy wall!
    # - Row 3: dangling unadmitted US-CT|9999999 -> dropped by admitted_cids gate (WARNING 10)!
    ct_mgr_pq = tmp_path / "ct_managers.parquet"
    pq.write_table(
        pa.table({
            "charter_id": ["US-CT|0006468", "US-CT|0006468", "US-CT|9999999"],
            "manager_name_raw": ["BREWER YACHT YARD GROUP, INC.", "JANE NATURAL PERSON", "DANGLING CORP INC"],
            "manager_name_norm": ["BREWER YACHT YARD GROUP INC", "JANE NATURAL PERSON", "DANGLING CORP INC"],
            "manager_role_raw": ["PRINCIPAL", "PRINCIPAL", "PRINCIPAL"],
            "manager_charter_id_optional": ["US-CT|0008766", None, "US-CT|0008766"],
            "source_locator_json": ["{}", "{}", "{}"],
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

    # 1. GLEIF RA exact corroboration on US-IL|00000019 -> sam:YLQMY5SGNE55 (E2 + positive judgement!)
    assert out.id_claim.num_rows == 1
    assert out.id_claim.to_pylist()[0]["source_identifier"] == "US-IL|00000019"
    assert out.id_claim.to_pylist()[0]["anchor_identifier"] == "YLQMY5SGNE55"
    assert out.id_claim.to_pylist()[0]["evidence_grade"] == "E2"
    pos_jdgs = [r for r in out.judgement_or_queue.to_pylist() if r["record_kind"] == "judgement"]
    assert len(pos_jdgs) == 1
    assert pos_jdgs[0]["verdict_or_proposed"] == "positive"
    assert pos_jdgs[0]["evidence_grade"] == "E2"

    # 2. Corporate-only manager edges (acyclic IL + admitted CT kept; dangling CT dropped; cycle quarantined with org_mention!)
    rels = out.rel_claim.to_pylist()
    edge_pairs = {(r["subject_identifier"], r["object_identifier"]) for r in rels}
    assert edge_pairs == {
        ("US-IL|00000027", "US-IL|00000035"),
        ("US-CT|0008766", "US-CT|0006468"),
    }
    cycle_holds = [r for r in out.judgement_or_queue.to_pylist() if r["ruling"] == RULING_MANAGER_CYCLE]
    assert len(cycle_holds) == 2
    assert all(
        h["left_source_system"] == "org_mention"
        and h["right_source_system"] is None
        and h["verdict_or_proposed"] == "unsure"
        for h in cycle_holds
    )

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


def test_licensed_enforcement_checks_utc_capture_dates_and_caps_observations(tmp_path):
    conn = CcByNcPublicConnector()
    captured = date(2026, 12, 24)

    def extract(day, as_of=AS_OF):
        uva = tmp_path / "prosecutions.csv"
        uva.write_text("COMPANY,DATE\n" + "".join(f"Example {i} Corp,{day}\n" for i in range(5)))
        sanctions = tmp_path / "sanctions.csv"
        sanctions.write_text("schema,name,sanctions,program_ids,first_seen\nCompany,Example Ltd,SDN,US-OFAC,2068-01-01\n")
        pins = {
            key: replace(_pin(path, system=system), observed_at="2026-12-23T22:00:00-04:00")
            for key, path, system in (
                ("uva_duke_prosecutions", uva, "federal_agencies"),
                ("opensanctions_targets", sanctions, "lei"),
            )
        }
        ctx = ConnectorContext(as_of, {}, tmp_path / "stage", input_pins=pins)
        return conn.extract(ctx).rel_claim.to_pylist()

    with pytest.raises(ValueError, match="source=uva_duke.*5/5.*2026-12-24"):
        extract("2026-12-24")
    cutoff = date(2026, 12, 23)
    rows = extract("2068-01-01", cutoff)
    assert len(rows) == 6
    for row in rows:
        assert row["validity_basis"] == "snapshot" and row["valid_from"] == captured
        assert row["first_observed_on"] == row["last_observed_on"] == cutoff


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

    # WARNING 11 + NIT 3 + WARNING 8: no dead 'permid' system; disposition='corrected'; bare 'John Smith' dropped!
    assert "permid" not in conn.identifier_systems
    assert conn.raw_visual_review_ref.disposition == "corrected"

    uva_edge_csv = tmp_path / "uva_edge.csv"
    with uva_edge_csv.open("wt", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["COMPANY", "DISPOSITION_TYPE", "PRIMARY_CRIME_CODE", "DATE", "CASE_ID", "JUDGMENT_DATE", "PLEA_DATE"])
        w.writerow(["John Smith", "DP", "Fraud", "2024-01-01", "C-1"])  # Bare 2-word human -> MUST DROP!
        w.writerow(["Midwest Logistics LLC", "NP", "Fraud", "", "C-2", "", ""])
        w.writerow(["Test Logistics Corp", "NP", "", "unknown", "C-3", "9999-12-31", "05/02/2024"])
    out_uva = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 30),
            base_tables={},
            scratch_dir=tmp_path / "s_uva_edge",
            input_pins={"uva_duke_prosecutions": _pin(uva_edge_csv, system="federal_agencies")},
        )
    )
    uva_rels = out_uva.rel_claim.to_pylist()
    assert len(uva_rels) == 2
    by_name = {r["object_mention_text"]: r for r in uva_rels}
    listing = by_name["Midwest Logistics LLC"]
    assert listing["validity_basis"] == "snapshot"
    assert listing["valid_from"] == date(2026, 12, 25)
    assert "date_basis=listed_as_of" in listing["role_detail"]
    plea = by_name["Test Logistics Corp"]
    assert plea["valid_from"] == date(2024, 5, 2)
    assert json.loads(plea["evidence_locator"].split("#")[1])["date_field"] == "plea_date"

    # WARNING 9: JSONL forbidden column on record #2 caught fail-closed!
    ddg_late = tmp_path / "ddg_late.jsonl"
    ddg_late.write_text(
        json.dumps({"name": "Acme Tracker Corp", "displayName": "Acme", "properties": ["acme.com"]}) + "\n"
        + json.dumps({"name": "Bad Corp", "contributor_name": "Jane Donor", "properties": ["bad.com"]}) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_ddg_late",
                input_pins={"ddg_tracker_radar": _pin(ddg_late, system="sam")},
            )
        )


# ---------------------------------------------------------------------------
# 3. BLOCKER 1 (StoplistLookup), WARNING 7 (IL COBOL dates), WARNING 10 (redirects/configs)
# ---------------------------------------------------------------------------


def test_regional_charters_stoplist_il_cobol_dates_and_config_guards(tmp_path: Path) -> None:
    """Covers BLOCKER 1 (seed + pinned stoplist), WARNING 7 (IL LLC/Corp COBOL dates), and WARNING 10."""
    # Contradictory config & non-bool guards
    with pytest.raises(ValueError, match="linked_only_ring1 must be a bool"):
        RegionalStateChartersConnector(linked_only_ring1=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="requires linked_only_ring1=True"):
        RegionalStateChartersConnector(linked_only_ring1=False, ring2_export_dir=tmp_path / "r2")

    # Real-format IL LLC dissolved row: LL-STATUS-DATE (20151217) is dissolution_date, NOT 50-yr duration (20431231)!
    il_mst = tmp_path / "llcallmst.zip"
    with zipfile.ZipFile(il_mst, "w") as zf:
        zf.writestr(
            "llcallmst.txt",
            "RUN DATE=20260623   FILE:LLC MASTER DATA\n"
            "00000019006748082015121719940101204312311IL2064 N LINCOLN AVENUE                        CHICAGO                       606140000IL0000000\n"
            "00000027006748002020010120160101000000001IL100 OFFICE ST                                CHICAGO                       606140000IL0000000\n"
            "00000028006748002020010120170101000000001IL200 OFFICE ST                                CHICAGO                       606140000IL0000000\n"
            "00000029006748002020010120180101000000001IL300 OFFICE ST                                CHICAGO                       606140000IL0000000\n"
            "00000030006748002020010120190101000000001IL400 OFFICE ST                                CHICAGO                       606140000IL0000000\n",
        )
    il_nam = tmp_path / "llcallnam.zip"
    with zipfile.ZipFile(il_nam, "w") as zf:
        zf.writestr(
            "llcallnam.txt",
            "RUN DATE=20260822   FILE:LLC MASTER NAME DATA\n"
            "00000019DISSOLVED PRAIRIE LLC\n"
            "00000027C T CORPORATION SYSTEM\n"
            "00000028PRAIRIE STATUTORY AGENT INC\n"
            "00000029TARGET OPERATING LLC\n"
            "00000030CLEAN HOLDING CORP\n",
        )
    il_mgr = tmp_path / "llcallmgr.zip"
    with zipfile.ZipFile(il_mgr, "w") as zf:
        def _ml(fnum: str, name: str) -> str:
            return f"{fnum}{name:<60}{'999 HOME ST':<45}{'CHICAGO':<30}{'IL'}{'606140000'}202501011"
        zf.writestr(
            "llcallmgr.txt",
            "RUN DATE=20261222   FILE:LLC MANAGER DATA\n"
            + _ml("00000029", "C T CORPORATION SYSTEM") + "\n"          # Blocked by DEFAULT seed stoplist!
            + _ml("00000029", "PRAIRIE STATUTORY AGENT INC") + "\n"     # Blocked ONLY when pinned stoplist is passed!
            + _ml("00000029", "CLEAN HOLDING CORP") + "\n",             # Legitimate corporate manager!
        )

    # Real-format IL Corp master (status 07 revoked with 00000000 trans date & '01 13 23' in CORP-SEC-NAME-ADDR!)
    cdx_mst = tmp_path / "cdxallmst.zip"
    with zipfile.ZipFile(cdx_mst, "w") as zf:
        pres_field = "GERRARD B SCHMID 5995 MAYFAIR RD NORTH CANTON OH 44720".ljust(60)
        sec_field = ("       REVOKED          01 13 23").ljust(60)
        revoked_line = f"0003126718970828000000003904507600000000{pres_field}{sec_field}"
        zf.writestr("cdxallmst.txt", f"RUN DATE=20260518   FILE:CORP MASTER DATA\n{revoked_line}\n")
    cdx_nam = tmp_path / "cdxallnam.zip"
    with zipfile.ZipFile(cdx_nam, "w") as zf:
        zf.writestr("cdxallnam.txt", "RUN DATE=20260518   FILE:CORP NAME DATA\n00031267HISTORIC STEEL CORP\n")

    pins_base = {
        "il_llc_master": _pin(il_mst),
        "il_llc_names": _pin(il_nam),
        "il_llc_managers": _pin(il_mgr),
        "il_corp_master": _pin(cdx_mst),
        "il_corp_names": _pin(cdx_nam),
    }

    # Run 1: Default seed-only stoplist blocks "C T CORPORATION SYSTEM", keeps "PRAIRIE STATUTORY AGENT INC" & "CLEAN HOLDING CORP"
    ring2_a = tmp_path / "ring2_a"
    conn_a = RegionalStateChartersConnector(linked_only_ring1=True, ring2_export_dir=ring2_a)
    assert conn_a.raw_visual_review_ref.disposition == "corrected"
    out_a = conn_a.extract(
        ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "s_a", input_pins=pins_base)
    )
    edges_a = {(r["subject_identifier"], r["object_identifier"]) for r in out_a.rel_claim.to_pylist()}
    assert ("US-IL|00000027", "US-IL|00000029") not in edges_a  # Default seed stoplist blocked CT Corp!
    assert ("US-IL|00000028", "US-IL|00000029") in edges_a
    assert ("US-IL|00000030", "US-IL|00000029") in edges_a

    # Verify WARNING 7 exact COBOL formation & dissolution dates in Ring-2 Parquet (and 0 President/Secretary PII!)
    r2_rows = {r["state_charter_id"]: r for r in pq.read_table(ring2_a / RING2_REGIONAL_CHARTERS_REF_FILENAME).to_pylist()}
    assert r2_rows["US-IL|00000019"]["formation_date"] == date(1994, 1, 1)
    assert r2_rows["US-IL|00000019"]["dissolution_date"] == date(2015, 12, 17)  # NOT 2043-12-31!
    assert r2_rows["US-IL|00031267"]["formation_date"] == date(1897, 8, 28)
    assert r2_rows["US-IL|00031267"]["dissolution_date"] == date(2023, 1, 13)
    assert "GERRARD" not in json.dumps(r2_rows, default=str)

    # Run 2: Pinned stoplist Parquet blocks "PRAIRIE STATUTORY AGENT INC" cleanly without crashing!
    stoplist_pq = tmp_path / "stoplist.parquet"
    write_stoplist_parquet(
        StoplistLookup(
            dynamic_agent_names=frozenset({"PRAIRIE STATUTORY AGENT"}),
            entries=(
                StoplistEntry(
                    entry_kind="agent_name",
                    normalized_key="PRAIRIE STATUTORY AGENT",
                    distinct_charter_count=99,
                    jurisdictions=("US-IL",),
                    source_basis="dynamic_fanout_gt_20",
                ),
            ),
        ),
        stoplist_pq,
    )
    pins_with_stop = dict(pins_base)
    pins_with_stop["state_statutory_agent_stoplist"] = _pin(stoplist_pq, system="state_charter")
    out_b = RegionalStateChartersConnector(linked_only_ring1=True, ring2_export_dir=tmp_path / "ring2_b").extract(
        ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "s_b", input_pins=pins_with_stop)
    )
    edges_b = {(r["subject_identifier"], r["object_identifier"]) for r in out_b.rel_claim.to_pylist()}
    assert edges_b == {("US-IL|00000030", "US-IL|00000029")}

    # Run 3: allow_tier2_mint=False intersects ring1_kept_cids with admitted_cids and emits 0 unminted edges/obs
    out_nomint = RegionalStateChartersConnector(linked_only_ring1=True, ring2_export_dir=tmp_path / "ring2_c").extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "s_c",
            allow_tier2_mint=False,
            input_pins=pins_base,
        )
    )
    assert out_nomint.entity_obs.num_rows == 0
    assert out_nomint.rel_claim.num_rows == 0


# ---------------------------------------------------------------------------
# 4. E2E Stage 1-4 connector_engine.run_connectors() + phase_cache_dir HIT/MISS
# ---------------------------------------------------------------------------


def test_wave3c_e2e_run_connectors_and_phase_cache_sidecars(tmp_path: Path) -> None:
    """Full Stage 1-4 run_connectors() proves zero open_held_keys poisoning on SCC bridges & warm phase-cache HIT/MISS."""
    env = tmp_path / "env"
    project = write_catalog_declarations(env / "datamap")
    ledger_tail = write_fixture_ledger(env / "ledger")
    fake_docspec = env / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    seed = build_seed_release(
        env / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = env / "base_snap"
    manifest = freeze_base_snapshot(
        catalog_dir=seed.catalog_dir,
        data_dir=seed.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # Plant IL LLC cycle (41 <-> 42) PLUS an acyclic inter-SCC bridge (27 -> 41)!
    # BLOCKER 2 invariant: 41 & 42 MUST remain publishable and acyclic bridge 27 -> 41 MUST NOT be downgraded!
    il_mst = tmp_path / "e2e_llcallmst.zip"
    with zipfile.ZipFile(il_mst, "w") as zf:
        zf.writestr(
            "llcallmst.txt",
            "RUN DATE=20260623   FILE:LLC MASTER DATA\n"
            "00000027006748002020010120160101000000001IL100 LOOP ST                                  CHICAGO                       606140000IL0000000\n"
            "00000041006748002020010120180101000000001IL111 LOOP ST                                  CHICAGO                       606140000IL0000000\n"
            "00000042006748002020010120180101000000001IL222 LOOP ST                                  CHICAGO                       606140000IL0000000\n"
            "00000099006748002020010120190101000000001IL999 ISOLATED LN                              CHICAGO                       606140000IL0000000\n",
        )
    il_nam = tmp_path / "e2e_llcallnam.zip"
    with zipfile.ZipFile(il_nam, "w") as zf:
        zf.writestr(
            "llcallnam.txt",
            "RUN DATE=20260822   FILE:LLC MASTER NAME DATA\n"
            "00000027BRIDGE PARENT HOLDING CORP\n"
            "00000041CYCLE ALPHA LLC\n"
            "00000042CYCLE BETA LLC\n"
            "00000099ISOLATED RING TWO LLC\n",
        )
    il_mgr = tmp_path / "e2e_llcallmgr.zip"
    with zipfile.ZipFile(il_mgr, "w") as zf:
        def _ml(fnum: str, name: str) -> str:
            return f"{fnum}{name:<60}{'999 HOME ST':<45}{'CHICAGO':<30}{'IL'}{'606140000'}202501011"
        zf.writestr(
            "llcallmgr.txt",
            "RUN DATE=20261222   FILE:LLC MANAGER DATA\n"
            + _ml("00000041", "BRIDGE PARENT HOLDING CORP") + "\n"  # Acyclic inter-SCC bridge -> MUST STAY PUBLISHABLE!
            + _ml("00000041", "CYCLE BETA LLC") + "\n"              # Intra-SCC cycle -> QUARANTINED!
            + _ml("00000042", "CYCLE ALPHA LLC") + "\n",            # Intra-SCC cycle -> QUARANTINED!
        )

    # CC-BY-NC UVA/Duke pin
    uva_csv = tmp_path / "e2e_uva.csv"
    uva_csv.write_text("COMPANY,DISPOSITION_TYPE,PRIMARY_CRIME_CODE,DATE,CASE_ID\nCommonwealth Edison Co.,DP,Bribery,2020-07-17,1:20-cr-00368\n", encoding="utf-8")

    # Direct .gov CFPB pin
    cfpb_csv = tmp_path / "e2e_cfpb.csv"
    cfpb_csv.write_text("title,url,date\nSynapse Financial Technologies Inc.,https://www.consumerfinance.gov/x,2025-08-21\n", encoding="utf-8")

    # State lobbying pin
    lob_csv = tmp_path / "e2e_md_lob.csv"
    lob_csv.write_text("State,FirmName,ClientName,LobbyistName\nMD,Chesapeake Strategies LLC,Maryland Hospital Association,Elena Rivera\n", encoding="utf-8")

    ring2_dir = tmp_path / "e2e_ring2"
    attr_dir = tmp_path / "e2e_attr"
    cache_dir = tmp_path / "e2e_phase_cache"

    connectors = [
        EnforcementTrackerConnector(),
        StateLobbying40Connector(),
        RegionalStateChartersConnector(linked_only_ring1=True, ring2_export_dir=ring2_dir),
        CcByNcPublicConnector(attribution_export_dir=attr_dir),
    ]
    conn_pins = {
        "enforcement_tracker": {"cfpb_enforcement": _pin(cfpb_csv, system="federal_agencies")},
        "state_lobbying_40": {"state_lobbying:md": _pin(lob_csv, system="state_lobbying_firm")},
        "regional_state_charters": {
            "il_llc_master": _pin(il_mst),
            "il_llc_names": _pin(il_nam),
            "il_llc_managers": _pin(il_mgr),
        },
        "cc_by_nc_sources": {"uva_duke_prosecutions": _pin(uva_csv, system="federal_agencies")},
    }

    # Pass 1: Cold cache -> MISS, lands all tables + sidecars cleanly!
    res1 = run_connectors(
        base,
        connectors,
        output_dir=tmp_path / "e2e_out1",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, allow_tier2_mint=True),
        connector_input_pins=conn_pins,
        phase_cache_dir=cache_dir,
    )
    assert all(ev["status"] == "miss" for ev in res1.phase_cache_events)
    assert (ring2_dir / RING2_REGIONAL_CHARTERS_REF_FILENAME).is_file()
    assert (attr_dir / CC_BY_NC_ATTRIBUTION_FILENAME).is_file()

    # Verify BLOCKER 2 fix: acyclic bridge 00000027 -> 00000041 stayed PUBLISHABLE (not poisoned by cycle holds on 41<->42!)
    out_rels = pq.read_table(res1.tables_dir / "linked/entity-relationships.parquet").to_pylist()
    mgr_rels = [r for r in out_rels if r["relationship_type"] == "state_corporate_manager_of"]
    assert len(mgr_rels) == 1
    assert mgr_rels[0]["subject_identifier"] == "US-IL|00000027"
    assert mgr_rels[0]["object_identifier"] == "US-IL|00000041"
    assert mgr_rels[0]["audience"] == "publishable"

    out_orgs = pq.read_table(res1.tables_dir / "linked/organizations.parquet").to_pylist()
    by_name = {o["canonical_name"]: o for o in out_orgs}
    assert by_name["CYCLE ALPHA LLC"]["audience"] == "publishable"
    assert by_name["BRIDGE PARENT HOLDING CORP"]["audience"] == "publishable"

    # Pass 2: Warm cache -> HIT (exact sidecar hashes verified!)
    res2 = run_connectors(
        base,
        connectors,
        output_dir=tmp_path / "e2e_out2",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, allow_tier2_mint=True),
        connector_input_pins=conn_pins,
        phase_cache_dir=cache_dir,
    )
    assert all(ev["status"] == "hit" for ev in res2.phase_cache_events)

    # Pass 3: Tampering with CC-BY-NC attribution sidecar triggers fail-closed cache miss/rebuild (never silent stale hit!)
    (attr_dir / CC_BY_NC_ATTRIBUTION_FILENAME).write_text('{"tampered": true}', encoding="utf-8")
    res3 = run_connectors(
        base,
        connectors,
        output_dir=tmp_path / "e2e_out3",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, allow_tier2_mint=True),
        connector_input_pins=conn_pins,
        phase_cache_dir=cache_dir,
    )
    assert any(ev["status"] == "miss" for ev in res3.phase_cache_events)
    rebuilt_attr = json.loads((attr_dir / CC_BY_NC_ATTRIBUTION_FILENAME).read_text(encoding="utf-8"))
    assert rebuilt_attr["non_commercial_license_notice"] == NON_COMMERCIAL_LICENSE_NOTICE

    # Ensure review-queue hold category constants remain wired
    assert RULING_AGENT_COLLISION and RULING_MANAGER_AMBIGUOUS
