"""Regression tests for Wave 3A & Wave 3B Helium XHigh adversarial audit hardening.

Covers every audit finding:
- BLOCKER 1 & 2 (`fac_sam_sbir.py`): O(1) SNF trust downgrade index + `cms_ccn`
  secondary `id_claim` audience downgrade (`guard:identifier-audience`).
- BLOCKER 5 (`nrc_reactors.py`, `fcc_broadcast_323.py`, `faa_aircraft.py`,
  `dol_olms_persuaders.py`): within-batch cross-anchor deduplication AND
  `base_identifiers` (through `entity-redirects`) owner collision suppression
  while preserving valid `rel_claim` edges.
- WARNING 9 (`epa_tri.py`): `1900 <= reporting_year <= 2100` bounds check
  (skip `0`, `-1`, `10000`, `None`, `bool` cleanly instead of `date()` crash).
- WARNING 11: safe `csv.field_size_limit(min(sys.maxsize, 10 * 1024 * 1024))`
  so >128 KB quoted CSV fields parse cleanly across Wave 3A/3B CSV connectors.
- WARNING 12 (`dol_olms_persuaders.py`): accept numeric string `yrCovered`
  (e.g. `"2024"`) while rejecting `bool` and out-of-bounds years.
- NIT 13 (`gleif_crosswalk.py`): `clean_text()` control-char scrubbing before
  validating `opencorporates_id` (`"us_de/123\\x0145"` rejected).
- NIT 14 (`canada_lobbying.py`): clean `reg_id` / `comlog_id` via
  `clean_ocl_text` before embedding in `evidence_locator` (zero `\\x1e`/`\\x1f`).
- NIT 15: bounded dates (`1900-01-01`..`2100-12-31`) dropping `9999-12-31` and
  `0001-01-01` sentinels across Wave 3A/3B date parsers.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import re
import time
import zipfile
from datetime import date
from pathlib import Path
from typing import Any

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import guards
from spicyentities.connector_engine import _validate_connector_output_duckdb
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    validate_connector_registration,
)
from spicyentities.connectors._io import open_bounded_duckdb, register_parquet_view
from spicyentities.connectors.canada_lobbying import CanadaLobbyingConnector
from spicyentities.connectors.dol_form5500 import DolForm5500Connector
from spicyentities.connectors.dol_olms_persuaders import (
    DolOlmsPersuadersConnector,
    _build_olms_label_probe_sql,
)
from spicyentities.connectors.epa_tri import EpaTriConnector
from spicyentities.connectors.faa_aircraft import (
    FaaAircraftConnector,
    _build_faa_label_probe_sql,
)
from spicyentities.connectors.fac_sam_sbir import FacSamSbirConnector
from spicyentities.connectors.fcc_broadcast_323 import (
    FccBroadcast323Connector,
    _build_fcc_label_probe_sql,
)
from spicyentities.connectors.ferc_561_fed_boards import (
    Ferc561FedBoardsConnector,
    parse_fvra_date,
)
from spicyentities.connectors.gleif_crosswalk import (
    GleifCrosswalkConnector,
    _normalize_target_value,
)
from spicyentities.connectors.gsa_faca import GsaFacaConnector
from spicyentities.connectors.nrc_reactors import (
    NrcReactorsConnector,
    _build_nrc_label_probe_sql,
)
from spicyentities.connectors.pcaob_form_ap import PcaobFormApConnector

AS_OF = date(2026, 12, 26)


def _pin_file(path: Path, system: str) -> ConnectorInputPin:
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=digest,
        observed_at="2026-12-26T00:00:00Z",
        scope=f"hardening-test:{system}",
    )


def _write_base_orgs_with_redirects(
    base_dir: Path,
    *,
    orgs: list[tuple[str, str, str, str, str]],
    extra_ids: list[tuple[str, str, str, bool]] | None = None,
    redirects: list[tuple[str, str]] | None = None,
) -> dict[str, Path]:
    """Write base organizations, entity-identifiers, and optional entity-redirects Parquets.

    ``orgs`` tuples: ``(org_id, canonical_name, state, primary_sys, primary_id)``.
    ``extra_ids`` tuples: ``(org_id, source_system, source_identifier, is_primary)``.
    ``redirects`` tuples: ``(superseded_id, current_id)``.
    """
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_path = base_dir / "organizations.parquet"
    ids_path = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.table(
            {
                "org_id": [o[0] for o in orgs],
                "canonical_name": [o[1] for o in orgs],
                "state": [o[2] for o in orgs],
                "status": ["active"] * len(orgs),
                "audience": ["publishable"] * len(orgs),
            }
        ),
        orgs_path,
    )
    id_rows: list[dict[str, Any]] = [
        {
            "entity_kind": "organization",
            "org_id": o[0],
            "person_id": None,
            "source_system": o[3],
            "source_identifier": o[4],
            "is_primary": True,
            "audience": "publishable",
            "valid_from": None,
            "valid_through": None,
        }
        for o in orgs
    ]
    for oid, ssys, sid, is_prim in extra_ids or []:
        id_rows.append(
            {
                "entity_kind": "organization",
                "org_id": oid,
                "person_id": None,
                "source_system": ssys,
                "source_identifier": sid,
                "is_primary": is_prim,
                "audience": "publishable",
                "valid_from": None,
                "valid_through": None,
            }
        )
    pq.write_table(
        pa.table(
            {
                "entity_kind": [r["entity_kind"] for r in id_rows],
                "org_id": [r["org_id"] for r in id_rows],
                "person_id": pa.array([None] * len(id_rows), type=pa.string()),
                "source_system": [r["source_system"] for r in id_rows],
                "source_identifier": [r["source_identifier"] for r in id_rows],
                "is_primary": [r["is_primary"] for r in id_rows],
                "audience": [r["audience"] for r in id_rows],
                "valid_from": pa.array([None] * len(id_rows), type=pa.date32()),
                "valid_through": pa.array([None] * len(id_rows), type=pa.date32()),
            }
        ),
        ids_path,
    )
    out: dict[str, Path] = {
        "linked/organizations": orgs_path,
        "linked/entity-identifiers": ids_path,
    }
    if redirects:
        redir_path = base_dir / "entity-redirects.parquet"
        pq.write_table(
            pa.table(
                {
                    "superseded_id": [r[0] for r in redirects],
                    "current_id": [r[1] for r in redirects],
                }
            ),
            redir_path,
        )
        out["linked/entity-redirects"] = redir_path
    return out


# ---------------------------------------------------------------------------
# BLOCKER 1 & BLOCKER 2: fac_sam_sbir SNF trust cms_ccn downgrade + O(1) perf
# ---------------------------------------------------------------------------


def test_fac_sam_sbir_snf_trust_downgrades_cms_ccn_and_primary_id_claim(tmp_path: Path) -> None:
    enr_csv = tmp_path / "cms_enrollments.csv"
    enr_csv.write_text(
        "ASSOCIATE ID,ORGANIZATION NAME,CCN,STATE\n"
        "0000001234,OAKRIDGE SNF TRUST HOLDINGS,015001,FL\n"
        "0000005678,SUNSHINE CARE PROVIDER INC,015002,FL\n",
        encoding="utf-8",
    )
    own_csv = tmp_path / "cms_owners.csv"
    own_csv.write_text(
        "ASSOCIATE ID,ORGANIZATION NAME,ASSOCIATE ID - OWNER,TYPE - OWNER,"
        "ROLE CODE - OWNER,ROLE TEXT - OWNER,ASSOCIATION DATE - OWNER,"
        "ORGANIZATION NAME - OWNER,STATE - OWNER,PERCENTAGE OWNERSHIP,"
        "TRUST OR TRUSTEE - OWNER\n"
        "0000005678,SUNSHINE CARE PROVIDER INC,0000001234,O,34,"
        "5% OR GREATER DIRECT OWNERSHIP INTEREST,01/15/2023,"
        "OAKRIDGE SNF TRUST HOLDINGS,FL,100,Y\n"
        "0000005678,SUNSHINE CARE PROVIDER INC,0000001234,O,34,"
        "5% OR GREATER DIRECT OWNERSHIP INTEREST,01/15/2023,"
        "OAKRIDGE SNF TRUST HOLDINGS,FL,100,Y\n",
        encoding="utf-8",
    )

    conn = FacSamSbirConnector()
    pins = {
        "cms_pecos_enrollments": _pin_file(enr_csv, "cms_pecos_enrollments"),
        "cms_pecos_owners": _pin_file(own_csv, "cms_pecos_owners"),
    }
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins=pins,
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in pins.values()),
        allow_tier2_mint=True,
    )

    obs_by_pac = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert obs_by_pac["0000001234"]["audience"] == "internal_evidence_only"
    assert obs_by_pac["0000005678"]["audience"] == "publishable"

    # ZERO publishable id_claims (neither primary cms_pac_id nor secondary cms_ccn!) on SNF trust!
    claims = out.id_claim.to_pylist()
    trust_claims = [c for c in claims if c["anchor_identifier"] == "0000001234"]
    assert {(c["source_system"], c["source_identifier"]) for c in trust_claims} == {
        ("cms_pac_id", "0000001234"),
        ("cms_ccn", "015001"),
    }
    assert all(c["audience"] == "internal_evidence_only" for c in trust_claims)

    # Healthy provider keeps publishable primary + secondary cms_ccn.
    healthy_claims = [c for c in claims if c["anchor_identifier"] == "0000005678"]
    assert {(c["source_system"], c["source_identifier"]) for c in healthy_claims} == {
        ("cms_pac_id", "0000005678"),
        ("cms_ccn", "015002"),
    }
    assert all(c["audience"] == "publishable" for c in healthy_claims)

    # Ownership edge involving SNF trust stays internal_evidence_only.
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["audience"] == "internal_evidence_only"


def test_fac_sam_sbir_base_sam_anchored_snf_trust_downgrades_cms_ccn(tmp_path: Path) -> None:
    """Base-anchored non-cms_pac_id org (e.g. sam) flagged SNF trust downgrades its cms_ccn claim."""
    base_tables = _write_base_orgs_with_redirects(
        tmp_path / "base",
        orgs=[("org:trust_sam", "OAKRIDGE TRUST HOLDINGS LLC", "FL", "sam", "TRUSTUEI0001")],
        extra_ids=[("org:trust_sam", "cms_pac_id", "0000007777", False)],
    )
    enr_csv = tmp_path / "cms_enrollments_base_sam.csv"
    enr_csv.write_text(
        "ASSOCIATE ID,ORGANIZATION NAME,CCN,STATE\n"
        "0000007777,OAKRIDGE TRUST HOLDINGS LLC,015777,FL\n"
        "0000008888,SUNSHINE PROVIDER INC,015888,FL\n",
        encoding="utf-8",
    )
    own_csv = tmp_path / "cms_owners_base_sam.csv"
    own_csv.write_text(
        "ASSOCIATE ID,ORGANIZATION NAME,ASSOCIATE ID - OWNER,TYPE - OWNER,"
        "ROLE CODE - OWNER,ROLE TEXT - OWNER,ASSOCIATION DATE - OWNER,"
        "ORGANIZATION NAME - OWNER,STATE - OWNER,PERCENTAGE OWNERSHIP,"
        "TRUST OR TRUSTEE - OWNER\n"
        "0000008888,SUNSHINE PROVIDER INC,0000007777,O,34,"
        "5% OR GREATER DIRECT OWNERSHIP INTEREST,02/01/2024,"
        "OAKRIDGE TRUST HOLDINGS LLC,FL,100,Y\n",
        encoding="utf-8",
    )

    conn = FacSamSbirConnector()
    pins = {
        "cms_pecos_enrollments": _pin_file(enr_csv, "cms_pecos_enrollments"),
        "cms_pecos_owners": _pin_file(own_csv, "cms_pecos_owners"),
    }
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins=pins,
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in pins.values()),
        allow_tier2_mint=True,
    )

    claims = out.id_claim.to_pylist()
    sam_ccn = [
        c
        for c in claims
        if c["anchor_system"] == "sam"
        and c["anchor_identifier"] == "TRUSTUEI0001"
        and c["source_system"] == "cms_ccn"
    ]
    assert len(sam_ccn) == 1
    assert sam_ccn[0]["source_identifier"] == "015777"
    assert sam_ccn[0]["audience"] == "internal_evidence_only"

    # Healthy sibling CCN stays publishable.
    healthy_ccn = [
        c
        for c in claims
        if c["source_system"] == "cms_ccn" and c["source_identifier"] == "015888"
    ]
    assert len(healthy_ccn) == 1
    assert healthy_ccn[0]["audience"] == "publishable"


def test_fac_sam_sbir_snf_trust_downgrade_o1_performance(tmp_path: Path) -> None:
    """Verify O(1) index prevents quadratic slowdown when thousands of enrolled PACs are downgraded."""
    n_trusts = 2_500
    enr_lines = ["ASSOCIATE ID,ORGANIZATION NAME,CCN,STATE"]
    own_lines = [
        "ASSOCIATE ID,ORGANIZATION NAME,ASSOCIATE ID - OWNER,TYPE - OWNER,"
        "ROLE CODE - OWNER,ROLE TEXT - OWNER,ASSOCIATION DATE - OWNER,"
        "ORGANIZATION NAME - OWNER,STATE - OWNER,PERCENTAGE OWNERSHIP,"
        "TRUST OR TRUSTEE - OWNER"
    ]
    prov_pac = "9999999999"
    enr_lines.append(f"{prov_pac},TARGET PROVIDER CORP,999999,TX")
    for i in range(1, n_trusts + 1):
        pac = f"{i:010d}"
        ccn = f"{i:06d}"
        enr_lines.append(f"{pac},SNF TRUST {i}, {ccn},TX")
        # Two trust owner rows per PAC to exercise repeated-downgrade fast path too.
        for _ in range(2):
            own_lines.append(
                f"{prov_pac},TARGET PROVIDER CORP,{pac},O,34,"
                f"5% OR GREATER DIRECT OWNERSHIP INTEREST,2024-01-01,SNF TRUST {i},TX,50,Y"
            )

    enr_csv = tmp_path / "enr_perf.csv"
    own_csv = tmp_path / "own_perf.csv"
    enr_csv.write_text("\n".join(enr_lines) + "\n", encoding="utf-8")
    own_csv.write_text("\n".join(own_lines) + "\n", encoding="utf-8")

    conn = FacSamSbirConnector()
    pins = {
        "cms_pecos_enrollments": _pin_file(enr_csv, "cms_pecos_enrollments"),
        "cms_pecos_owners": _pin_file(own_csv, "cms_pecos_owners"),
    }
    t0 = time.monotonic()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins=pins,
        )
    )
    elapsed = time.monotonic() - t0
    assert elapsed < 5.0, f"SNF trust downgrade regressed to O(N^2): took {elapsed:.2f}s"

    claims = out.id_claim.to_pylist()
    trust_claims = [c for c in claims if c["anchor_identifier"] != prov_pac]
    assert len(trust_claims) == n_trusts * 2  # primary cms_pac_id + secondary cms_ccn
    assert all(c["audience"] == "internal_evidence_only" for c in trust_claims)


# ---------------------------------------------------------------------------
# BLOCKER 5: Within-batch cross-anchor & base-owner redirect dedupe
# ---------------------------------------------------------------------------


def test_nrc_reactors_cross_anchor_colicensee_and_base_owner_redirect_dedupe(
    tmp_path: Path,
) -> None:
    base_tables = _write_base_orgs_with_redirects(
        tmp_path / "base",
        orgs=[
            ("org:ehgen", "Energy Harbor Nuclear Generation LLC", "OH", "ferc_cid", "C000101"),
            ("org:ehcorp", "Energy Harbor Nuclear Corp.", "OH", "ferc_cid", "C000102"),
            ("org:aps", "Arizona Public Service Co.", "AZ", "ferc_cid", "C000103"),
            ("org:other_cur", "Other Utility Corp.", "PA", "ferc_cid", "C000104"),
            ("org:clean", "Clean Nuclear LLC", "IL", "ferc_cid", "C000105"),
        ],
        extra_ids=[
            # Owned by superseded org:other_old -> redirected to org:other_cur!
            ("org:other_old", "nrc_docket", "05000277", False),
            # Already owned by org:aps (same canonical entity).
            ("org:aps", "nrc_docket", "05000530", False),
        ],
        redirects=[("org:other_old", "org:other_cur")],
    )

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(
        [
            "Plant Name, Unit Number",
            "Docket Number",
            "License Number",
            "Licensee",
            "Location",
            "Operating License Issued",
            "Operating License Expires",
            "Year of Update",
        ]
    )
    # 1. Split co-licensees resolving to TWO distinct canonical anchors -> skip id_claim, keep BOTH rel_claims!
    ws.append(
        [
            "Davis-Besse, Unit 1",
            "05000346",
            "NPF-3",
            "Energy Harbor Nuclear Generation LLC and Energy Harbor Nuclear Corp.",
            "Oak Harbor, OH",
            "04/22/1977",
            "04/22/2037",
            2025,
        ]
    )
    # 2. Docket already owned by DIFFERENT base org via redirect -> skip id_claim, keep rel_claim!
    ws.append(
        [
            "Transferred Unit",
            "05000277",
            "DPR-44",
            "Arizona Public Service Co.",
            "Wintersburg, AZ",
            "01/01/1986",
            "01/01/2046",
            2025,
        ]
    )
    # 3. Docket already owned by SAME base org -> skip redundant id_claim, keep rel_claim!
    ws.append(
        [
            "Palo Verde, Unit 3",
            "05000530",
            "NPF-74",
            "Arizona Public Service Co.",
            "Wintersburg, AZ",
            "11/25/1987",
            "11/25/2047",
            2025,
        ]
    )
    # 4. Clean unique unowned docket -> emit BOTH rel_claim and id_claim!
    ws.append(
        [
            "Clean Plant, Unit 1",
            "0'5000529",
            "NPF-51",
            "Clean Nuclear LLC",
            "Byron, IL",
            "04/24/1986",
            "04/24/2046",
            2025,
        ]
    )
    xlsx_path = tmp_path / "reactors-operating.xlsx"
    wb.save(xlsx_path)

    conn = NrcReactorsConnector()
    pin = _pin_file(xlsx_path, "nrc_operating_reactors")
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"nrc_operating_reactors": pin},
        )
    )
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({pin.sha256}), allow_tier2_mint=True
    )

    rels = out.rel_claim.to_pylist()
    assert {(r["subject_identifier"], r["object_identifier"]) for r in rels} == {
        ("C000101", "05000346"),
        ("C000102", "05000346"),
        ("C000103", "05000277"),
        ("C000103", "05000530"),
        ("C000105", "05000529"),
    }
    claims = out.id_claim.to_pylist()
    assert [(c["anchor_identifier"], c["source_identifier"]) for c in claims] == [
        ("C000105", "05000529")
    ]


def test_fcc_broadcast_323_cross_anchor_and_base_owner_redirect_dedupe(tmp_path: Path) -> None:
    base_tables = _write_base_orgs_with_redirects(
        tmp_path / "base",
        orgs=[
            ("org:a", "ALPHA RADIO CORP.", "MO", "fcc_frn", "0001111111"),
            ("org:b", "BETA MEDIA INC.", "MO", "fcc_frn", "0002222222"),
            ("org:c_cur", "GAMMA HOLDINGS INC.", "TX", "fcc_frn", "0003333333"),
        ],
        extra_ids=[("org:c_old", "fcc_facility_id", "200", False)],
        redirects=[("org:c_old", "org:c_cur")],
    )

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Tables 1 and 2"
    ws.append([None] * 10)
    ws.append(
        [
            "Call Sign (as of December 2024)",
            "10/1/2023 Call Sign (if different)",
            "FCC ID",
            "City",
            "State",
            "Metro 1-100",
            "Metro 101+",
            "Outside Metro",
            "Licensee (as of December 2024)",
            "10/1/2023 Licensee",
        ]
    )
    # Cross-anchor collision in batch on fac 100
    ws.append(["KAAA", "", 100, "ST LOUIS", "MO", 1, 0, 0, "ALPHA RADIO CORP.", "ALPHA RADIO CORP."])
    ws.append(["KBBB", "", 100, "ST LOUIS", "MO", 1, 0, 0, "BETA MEDIA INC.", "BETA MEDIA INC."])
    # Base-owner redirect collision on fac 200 (owned by org:c_old -> org:c_cur)
    ws.append(["KCCC", "", 200, "ST LOUIS", "MO", 1, 0, 0, "ALPHA RADIO CORP.", "ALPHA RADIO CORP."])
    # Clean unique fac 300
    ws.append(["KDDD", "", 300, "ST LOUIS", "MO", 1, 0, 0, "BETA MEDIA INC.", "BETA MEDIA INC."])
    bio = io.BytesIO()
    wb.save(bio)

    zpath = tmp_path / "323-spreadsheets.zip"
    with zipfile.ZipFile(zpath, "w") as zf:
        zf.writestr("323 Spreadsheets/AM Commercial.xlsx", bio.getvalue())

    conn = FccBroadcast323Connector()
    pin = _pin_file(zpath, "fcc_323_commercial")
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"fcc_323_commercial": pin},
        )
    )
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({pin.sha256}), allow_tier2_mint=True
    )

    # All 4 valid broadcast_licensee_of edges kept!
    rels = out.rel_claim.to_pylist()
    assert {(r["subject_identifier"], r["object_identifier"]) for r in rels} == {
        ("0001111111", "100"),
        ("0002222222", "100"),
        ("0001111111", "200"),
        ("0002222222", "300"),
    }
    # Only fac 300 emits an id_claim; fac 100 and 200 skipped!
    claims = out.id_claim.to_pylist()
    assert [(c["anchor_identifier"], c["source_identifier"]) for c in claims] == [
        ("0002222222", "300")
    ]


def test_faa_aircraft_cross_anchor_and_base_owner_redirect_dedupe(tmp_path: Path) -> None:
    base_tables = _write_base_orgs_with_redirects(
        tmp_path / "base",
        orgs=[
            ("org:a", "ACME AVIATION CORP", "IL", "sam", "ACMEUEI00001"),
            ("org:b", "BETA FLIGHT INC", "TX", "sec", "0001111111"),
            ("org:c_cur", "GAMMA JET CORP", "FL", "sam", "GAMMAUEI0001"),
            ("org:usda", "Department of Agriculture", "DC", "federal_agencies", "agriculture-department"),
        ],
        extra_ids=[
            ("org:c_old", "faa_n_number", "N20002", False),
            ("org:c_old", "faa_n_number", "N20005", False),
        ],
        redirects=[("org:c_old", "org:c_cur")],
    )

    master = tmp_path / "MASTER.txt"
    master.write_text(
        "N-NUMBER,TYPE REGISTRANT,NAME,CITY,STATE,COUNTRY,CERT ISSUE DATE,EXPIRATION DATE,UNIQUE ID\n"
        "10001,3,ACME AVIATION CORP,CHICAGO,IL,US,20200101,20290101,U1\n"
        "10001,3,BETA FLIGHT INC,AUSTIN,TX,US,20200101,20290101,U2\n"
        "20002,3,ACME AVIATION CORP,CHICAGO,IL,US,20200101,20290101,U3\n"
        "30003,3,BETA FLIGHT INC,AUSTIN,TX,US,20200101,20290101,U4\n"
        "40004,5,U.S. Department of Agriculture,WASHINGTON,DC,US,20200101,20290101,U5\n"
        "20005,5,U.S. Department of Agriculture,WASHINGTON,DC,US,20200101,20290101,U6\n",
        encoding="utf-8",
    )

    conn = FaaAircraftConnector()
    pin = _pin_file(master, "faa_releasable_aircraft")
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"faa_releasable_aircraft": pin},
        )
    )
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({pin.sha256}), allow_tier2_mint=True
    )

    claims = out.id_claim.to_pylist()
    assert {(c["anchor_system"], c["anchor_identifier"], c["source_identifier"]) for c in claims} == {
        ("sec", "0001111111", "N30003"),
        ("federal_agencies", "agriculture-department", "N40004"),
    }


def test_dol_olms_cross_anchor_and_base_owner_redirect_dedupe(tmp_path: Path) -> None:
    base_tables = _write_base_orgs_with_redirects(
        tmp_path / "base",
        orgs=[
            ("org:a", "ALPHA CONSULTING INC.", "ME", "sec", "0001000001"),
            ("org:b", "BETA ADVISORY LLC", "NY", "sec", "0002000002"),
            ("org:emp", "PPG INDUSTRIES, INC.", "PA", "sec", "0000079879"),
            ("org:other_cur", "OTHER CORP INC.", "DE", "sec", "0003000003"),
        ],
        extra_ids=[("org:other_old", "olms_file_num", "C-00300", False)],
        redirects=[("org:other_old", "org:other_cur")],
    )

    lm20 = tmp_path / "olms_lm2021_engagements.jsonl"
    records = [
        # Cross-anchor collision on C-00100 (Alpha and Beta both claim srNum=100)
        {
            "formFiled": "LM-20",
            "rptId": 1,
            "srNum": 100,
            "yrCovered": 2024,
            "empLabOrg": "ALPHA CONSULTING INC.",
            "subLabOrg": "PPG INDUSTRIES, INC.",
            "state": "ME",
        },
        {
            "formFiled": "LM-20",
            "rptId": 2,
            "srNum": 100,
            "yrCovered": 2024,
            "empLabOrg": "BETA ADVISORY LLC",
            "subLabOrg": "PPG INDUSTRIES, INC.",
            "state": "NY",
        },
        # Base-owner redirect collision on C-00300 (owned by org:other_old -> org:other_cur)
        {
            "formFiled": "LM-20",
            "rptId": 3,
            "srNum": 300,
            "yrCovered": 2024,
            "empLabOrg": "ALPHA CONSULTING INC.",
            "subLabOrg": "PPG INDUSTRIES, INC.",
            "state": "ME",
        },
        # Clean unique C-00400
        {
            "formFiled": "LM-20",
            "rptId": 4,
            "srNum": 400,
            "yrCovered": 2024,
            "empLabOrg": "BETA ADVISORY LLC",
            "subLabOrg": "PPG INDUSTRIES, INC.",
            "state": "NY",
        },
    ]
    lm20.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")

    conn = DolOlmsPersuadersConnector()
    pin = _pin_file(lm20, "olms_lm2021_engagements")
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"olms_lm2021_engagements": pin},
        )
    )
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({pin.sha256}), allow_tier2_mint=True
    )

    # All union_persuader_for edges kept!
    rels = out.rel_claim.to_pylist()
    assert {(r["subject_identifier"], r["object_identifier"]) for r in rels} == {
        ("0001000001", "0000079879"),
        ("0002000002", "0000079879"),
    }
    # Only C-00400 emits an id_claim; C-00100 and C-00300 are suppressed!
    claims = out.id_claim.to_pylist()
    assert [(c["anchor_identifier"], c["source_identifier"]) for c in claims] == [
        ("0002000002", "C-00400")
    ]


def test_same_entity_multi_anchor_resolution_emits_single_deterministic_id_claim(
    tmp_path: Path,
) -> None:
    """Same canonical org resolved via 2 primary anchors emits 1 deterministic id_claim (never 0 or 2)."""
    # 1. FAA: federal_agencies (E2) + redirected sam (E3) on the SAME canonical org:usda!
    # Also verify ambiguous duplicate federal_agencies primary key across 2 orgs is dropped fail-closed.
    base_faa = _write_base_orgs_with_redirects(
        tmp_path / "base_faa_multi",
        orgs=[
            ("org:usda", "Department of Agriculture", "DC", "federal_agencies", "agriculture-department"),
            ("org:dup1", "Department of Energy", "DC", "federal_agencies", "energy-department"),
            ("org:dup2", "Department of Energy Duplicate", "DC", "federal_agencies", "energy-department"),
        ],
        extra_ids=[("org:usda_old", "sam", "USDAUEI00001", True)],
        redirects=[("org:usda_old", "org:usda")],
    )
    faa_master = tmp_path / "MASTER.txt"
    faa_master.write_text(
        "N-NUMBER,TYPE REGISTRANT,NAME,CITY,STATE,COUNTRY,CERT ISSUE DATE,EXPIRATION DATE,UNIQUE ID\n"
        # Put TYPE 3 (sam E3) BEFORE TYPE 5 (federal_agencies E2) to prove deterministic E2 preference!
        "50005,3,Department of Agriculture,WASHINGTON,DC,US,20200101,20290101,U1\n"
        "50005,5,U.S. Department of Agriculture,WASHINGTON,DC,US,20200101,20290101,U2\n"
        # Ambiguous duplicate federal_agencies primary key (org:dup1 & org:dup2) -> dropped!
        "60006,5,U.S. Department of Energy,WASHINGTON,DC,US,20200101,20290101,U3\n",
        encoding="utf-8",
    )
    faa_conn = FaaAircraftConnector()
    faa_pin = _pin_file(faa_master, "faa_releasable_aircraft")
    faa_out = faa_conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_faa,
            scratch_dir=tmp_path / "s_faa",
            input_pins={"faa_releasable_aircraft": faa_pin},
        )
    )
    _validate_connector_output_duckdb(
        faa_conn, faa_out, allowed_source_shas=frozenset({faa_pin.sha256}), allow_tier2_mint=True
    )
    faa_claims = faa_out.id_claim.to_pylist()
    assert len(faa_claims) == 1
    assert faa_claims[0]["anchor_system"] == "federal_agencies"
    assert faa_claims[0]["anchor_identifier"] == "agriculture-department"
    assert faa_claims[0]["source_identifier"] == "N50005"
    assert faa_claims[0]["evidence_grade"] == "E2"

    # 2. NRC: redirected multi-primary (sec on org:old -> org:cur, ferc_cid on org:cur)
    # Place redirected sec row BEFORE ferc_cid row so state match hits sec while cross-state hits ferc_cid.
    base_nrc_dir = tmp_path / "base_nrc_multi"
    base_nrc_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:cur"],
                "canonical_name": ["Unified Nuclear LLC"],
                "state": ["IL"],
                "status": ["active"],
                "audience": ["publishable"],
            }
        ),
        base_nrc_dir / "organizations.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization", "organization"],
                "org_id": ["org:old", "org:cur"],
                "person_id": pa.array([None, None], type=pa.string()),
                "source_system": ["sec", "ferc_cid"],
                "source_identifier": ["0009999999", "C000900"],
                "is_primary": [True, True],
                "audience": ["publishable", "publishable"],
                "valid_from": pa.array([None, None], type=pa.date32()),
                "valid_through": pa.array([None, None], type=pa.date32()),
            }
        ),
        base_nrc_dir / "entity-identifiers.parquet",
    )
    pq.write_table(
        pa.table({"superseded_id": ["org:old"], "current_id": ["org:cur"]}),
        base_nrc_dir / "entity-redirects.parquet",
    )
    base_nrc = {
        "linked/organizations": base_nrc_dir / "organizations.parquet",
        "linked/entity-identifiers": base_nrc_dir / "entity-identifiers.parquet",
        "linked/entity-redirects": base_nrc_dir / "entity-redirects.parquet",
    }
    wb_nrc = openpyxl.Workbook()
    ws_nrc = wb_nrc.active
    ws_nrc.append(
        [
            "Plant Name, Unit Number",
            "Docket Number",
            "License Number",
            "Licensee",
            "Location",
            "Operating License Issued",
            "Operating License Expires",
            "Year of Update",
        ]
    )
    ws_nrc.append(["Unified Unit 1", "05000900", "NPF-90", "Unified Nuclear LLC", "Byron, IL", "01/01/2020", "01/01/2050", 2025])
    ws_nrc.append(["Unified Unit 1", "05000900", "NPF-90", "Unified Nuclear LLC", "", "01/01/2020", "01/01/2050", 2025])
    nrc_xlsx = tmp_path / "nrc_multi_anchor.xlsx"
    wb_nrc.save(nrc_xlsx)
    nrc_conn = NrcReactorsConnector()
    nrc_pin = _pin_file(nrc_xlsx, "nrc_operating_reactors")
    nrc_out = nrc_conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_nrc,
            scratch_dir=tmp_path / "s_nrc",
            input_pins={"nrc_operating_reactors": nrc_pin},
        )
    )
    _validate_connector_output_duckdb(
        nrc_conn, nrc_out, allowed_source_shas=frozenset({nrc_pin.sha256}), allow_tier2_mint=True
    )
    nrc_rels = nrc_out.rel_claim.to_pylist()
    assert {(r["subject_system"], r["subject_identifier"]) for r in nrc_rels} == {
        ("sec", "0009999999"),
        ("ferc_cid", "C000900"),
    }
    nrc_claims = nrc_out.id_claim.to_pylist()
    assert len(nrc_claims) == 1
    assert nrc_claims[0]["anchor_system"] == "ferc_cid"
    assert nrc_claims[0]["anchor_identifier"] == "C000900"
    assert nrc_claims[0]["source_identifier"] == "05000900"

    # 3. FCC 323: redirected multi-primary (state_charter on org:old -> org:cur, fcc_frn on org:cur)
    base_fcc_dir = tmp_path / "base_fcc_multi"
    base_fcc_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:cur"],
                "canonical_name": ["UNIFIED RADIO CORP."],
                "state": ["MO"],
                "status": ["active"],
                "audience": ["publishable"],
            }
        ),
        base_fcc_dir / "organizations.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization", "organization"],
                "org_id": ["org:old", "org:cur"],
                "person_id": pa.array([None, None], type=pa.string()),
                "source_system": ["state_charter", "fcc_frn"],
                "source_identifier": ["US-MO|999999", "0009999999"],
                "is_primary": [True, True],
                "audience": ["publishable", "publishable"],
                "valid_from": pa.array([None, None], type=pa.date32()),
                "valid_through": pa.array([None, None], type=pa.date32()),
            }
        ),
        base_fcc_dir / "entity-identifiers.parquet",
    )
    pq.write_table(
        pa.table({"superseded_id": ["org:old"], "current_id": ["org:cur"]}),
        base_fcc_dir / "entity-redirects.parquet",
    )
    base_fcc = {
        "linked/organizations": base_fcc_dir / "organizations.parquet",
        "linked/entity-identifiers": base_fcc_dir / "entity-identifiers.parquet",
        "linked/entity-redirects": base_fcc_dir / "entity-redirects.parquet",
    }
    wb_fcc = openpyxl.Workbook()
    ws_fcc = wb_fcc.active
    ws_fcc.title = "Tables 1 and 2"
    ws_fcc.append([None] * 10)
    ws_fcc.append(
        [
            "Call Sign (as of December 2024)",
            "10/1/2023 Call Sign (if different)",
            "FCC ID",
            "City",
            "State",
            "Metro 1-100",
            "Metro 101+",
            "Outside Metro",
            "Licensee (as of December 2024)",
            "10/1/2023 Licensee",
        ]
    )
    ws_fcc.append(["KUNI", "", 900, "ST LOUIS", "MO", 1, 0, 0, "UNIFIED RADIO CORP.", "UNIFIED RADIO CORP."])
    ws_fcc.append(["KUNI", "", 900, "ST LOUIS", "", 1, 0, 0, "UNIFIED RADIO CORP.", ""])
    bio_fcc = io.BytesIO()
    wb_fcc.save(bio_fcc)
    fcc_zip = tmp_path / "fcc_multi_anchor.zip"
    with zipfile.ZipFile(fcc_zip, "w") as zf:
        zf.writestr("323 Spreadsheets/AM Commercial.xlsx", bio_fcc.getvalue())
    fcc_conn = FccBroadcast323Connector()
    fcc_pin = _pin_file(fcc_zip, "fcc_323_commercial")
    fcc_out = fcc_conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_fcc,
            scratch_dir=tmp_path / "s_fcc",
            input_pins={"fcc_323_commercial": fcc_pin},
        )
    )
    _validate_connector_output_duckdb(
        fcc_conn, fcc_out, allowed_source_shas=frozenset({fcc_pin.sha256}), allow_tier2_mint=True
    )
    fcc_rels = fcc_out.rel_claim.to_pylist()
    assert {(r["subject_system"], r["subject_identifier"]) for r in fcc_rels} == {
        ("state_charter", "US-MO|999999"),
        ("fcc_frn", "0009999999"),
    }
    fcc_claims = fcc_out.id_claim.to_pylist()
    assert len(fcc_claims) == 1
    assert fcc_claims[0]["anchor_system"] == "fcc_frn"
    assert fcc_claims[0]["anchor_identifier"] == "0009999999"
    assert fcc_claims[0]["source_identifier"] == "900"

    # 4. DOL OLMS: redirected multi-primary (state_charter on org:old -> org:cur, sec on org:cur)
    base_olms_dir = tmp_path / "base_olms_multi"
    base_olms_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:cur"],
                "canonical_name": ["UNIFIED PERSUADERS INC."],
                "state": ["PA"],
                "status": ["active"],
                "audience": ["publishable"],
            }
        ),
        base_olms_dir / "organizations.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization", "organization"],
                "org_id": ["org:old", "org:cur"],
                "person_id": pa.array([None, None], type=pa.string()),
                "source_system": ["state_charter", "sec"],
                "source_identifier": ["US-PA|999999", "0007777777"],
                "is_primary": [True, True],
                "audience": ["publishable", "publishable"],
                "valid_from": pa.array([None, None], type=pa.date32()),
                "valid_through": pa.array([None, None], type=pa.date32()),
            }
        ),
        base_olms_dir / "entity-identifiers.parquet",
    )
    pq.write_table(
        pa.table({"superseded_id": ["org:old"], "current_id": ["org:cur"]}),
        base_olms_dir / "entity-redirects.parquet",
    )
    base_olms = {
        "linked/organizations": base_olms_dir / "organizations.parquet",
        "linked/entity-identifiers": base_olms_dir / "entity-identifiers.parquet",
        "linked/entity-redirects": base_olms_dir / "entity-redirects.parquet",
    }
    olms_jsonl = tmp_path / "olms_multi_anchor.jsonl"
    olms_jsonl.write_text(
        "\n".join(
            json.dumps(r)
            for r in (
                {
                    "formFiled": "LM-20",
                    "rptId": 901,
                    "srNum": 900,
                    "yrCovered": 2024,
                    "empLabOrg": "UNIFIED PERSUADERS INC.",
                    "subLabOrg": "CLIENT ONE CORP.",
                    "state": "PA",
                },
                {
                    "formFiled": "LM-20",
                    "rptId": 902,
                    "srNum": 900,
                    "yrCovered": 2024,
                    "empLabOrg": "UNIFIED PERSUADERS INC.",
                    "subLabOrg": "CLIENT TWO CORP.",
                    "state": "",
                },
            )
        )
        + "\n",
        encoding="utf-8",
    )
    olms_conn = DolOlmsPersuadersConnector()
    olms_pin = _pin_file(olms_jsonl, "olms_lm2021_engagements")
    olms_out = olms_conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_olms,
            scratch_dir=tmp_path / "s_olms",
            input_pins={"olms_lm2021_engagements": olms_pin},
        )
    )
    _validate_connector_output_duckdb(
        olms_conn, olms_out, allowed_source_shas=frozenset({olms_pin.sha256}), allow_tier2_mint=True
    )
    olms_rels = olms_out.rel_claim.to_pylist()
    assert {(r["subject_system"], r["subject_identifier"]) for r in olms_rels} == {
        ("state_charter", "US-PA|999999"),
        ("sec", "0007777777"),
    }
    olms_claims = olms_out.id_claim.to_pylist()
    assert len(olms_claims) == 1
    assert olms_claims[0]["anchor_system"] == "sec"
    assert olms_claims[0]["anchor_identifier"] == "0007777777"
    assert olms_claims[0]["source_identifier"] == "C-00900"


# ---------------------------------------------------------------------------
# WARNING 9: epa_tri invalid reporting_year bounds
# ---------------------------------------------------------------------------


def test_epa_tri_invalid_reporting_years_skipped_cleanly(tmp_path: Path) -> None:
    base_tables = _write_base_orgs_with_redirects(
        tmp_path / "base",
        orgs=[("org:acme", "Acme Chemical Corporation", "TX", "sec", "0000012345")],
    )
    fac_path = tmp_path / "epa_tri_facilities.parquet"
    pq.write_table(
        pa.table(
            {
                "reporting_year": pa.array([0, -1, 1899, 2101, 10000, None, 2023], type=pa.int64()),
                "tri_facility_id": [
                    "77507CMCHM1000A",
                    "77507CMCHM1000B",
                    "77507CMCHM1000C",
                    "77507CMCHM1000D",
                    "77507CMCHM1000E",
                    "77507CMCHM1000F",
                    "77507CMCHM1000G",
                ],
                "frs_id": ["110000000001"] * 7,
                "facility_name": [f"Acme Plant {i}" for i in range(7)],
                "city": ["PASADENA"] * 7,
                "state": ["TX"] * 7,
                "naics_primary": ["325199"] * 7,
                "standardized_parent_company_name": ["ACME CHEMICAL CORPORATION"] * 7,
                "parent_company_db_num": [None] * 7,
            }
        ),
        fac_path,
    )

    conn = EpaTriConnector()
    pin = _pin_file(fac_path, "epa_tri_facilities")
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"epa_tri_facilities": pin},
        )
    )
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({pin.sha256}), allow_tier2_mint=True
    )

    assert out.entity_obs.num_rows == 1
    assert out.entity_obs.to_pylist()[0]["anchor_identifier"] == "tri-fac:77507CMCHM1000G"
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["valid_from"] == date(2023, 1, 1)
    assert rels[0]["valid_through"] == date(2023, 12, 31)

    # String reporting_year column: reject "2_023", "+2023", non-ASCII digits, double ".0", OOB; admit clean strings!
    str_vals = ["2_023", "+2023", "٢٠٢٣", "2023.0.0", "bad", "0", "10000", None, "2022.0", " 2023 "]
    str_fac = tmp_path / "epa_tri_str_years.parquet"
    pq.write_table(
        pa.table(
            {
                "reporting_year": pa.array(str_vals, type=pa.string()),
                "tri_facility_id": [f"77507CMCHM2000{chr(65 + i)}" for i in range(len(str_vals))],
                "frs_id": ["110000000001"] * len(str_vals),
                "facility_name": [f"Acme Str Plant {i}" for i in range(len(str_vals))],
                "city": ["PASADENA"] * len(str_vals),
                "state": ["TX"] * len(str_vals),
                "naics_primary": ["325199"] * len(str_vals),
                "standardized_parent_company_name": ["ACME CHEMICAL CORPORATION"] * len(str_vals),
                "parent_company_db_num": [None] * len(str_vals),
            }
        ),
        str_fac,
    )
    str_pin = _pin_file(str_fac, "epa_tri_facilities")
    str_out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_str",
            input_pins={"epa_tri_facilities": str_pin},
        )
    )
    _validate_connector_output_duckdb(
        conn, str_out, allowed_source_shas=frozenset({str_pin.sha256}), allow_tier2_mint=True
    )
    assert {r["anchor_identifier"] for r in str_out.entity_obs.to_pylist()} == {
        "tri-fac:77507CMCHM2000I",
        "tri-fac:77507CMCHM2000J",
    }

    # Float reporting_year column: reject NaN, Inf, fractional 2023.5, OOB; admit exact integer 2024.0!
    flt_vals = [float("nan"), float("inf"), 2023.5, 0.0, 10000.0, 2024.0]
    flt_fac = tmp_path / "epa_tri_flt_years.parquet"
    pq.write_table(
        pa.table(
            {
                "reporting_year": pa.array(flt_vals, type=pa.float64()),
                "tri_facility_id": [f"77507CMCHM3000{chr(65 + i)}" for i in range(len(flt_vals))],
                "frs_id": ["110000000001"] * len(flt_vals),
                "facility_name": [f"Acme Flt Plant {i}" for i in range(len(flt_vals))],
                "city": ["PASADENA"] * len(flt_vals),
                "state": ["TX"] * len(flt_vals),
                "naics_primary": ["325199"] * len(flt_vals),
                "standardized_parent_company_name": ["ACME CHEMICAL CORPORATION"] * len(flt_vals),
                "parent_company_db_num": [None] * len(flt_vals),
            }
        ),
        flt_fac,
    )
    flt_pin = _pin_file(flt_fac, "epa_tri_facilities")
    flt_out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_flt",
            input_pins={"epa_tri_facilities": flt_pin},
        )
    )
    _validate_connector_output_duckdb(
        conn, flt_out, allowed_source_shas=frozenset({flt_pin.sha256}), allow_tier2_mint=True
    )
    assert [r["anchor_identifier"] for r in flt_out.entity_obs.to_pylist()] == [
        "tri-fac:77507CMCHM3000F"
    ]

    # Bool reporting_year column: reject True and False cleanly!
    bool_fac = tmp_path / "epa_tri_bool_years.parquet"
    pq.write_table(
        pa.table(
            {
                "reporting_year": pa.array([True, False], type=pa.bool_()),
                "tri_facility_id": ["77507CMCHM4000A", "77507CMCHM4000B"],
                "frs_id": ["110000000001", "110000000001"],
                "facility_name": ["Acme Bool A", "Acme Bool B"],
                "city": ["PASADENA", "PASADENA"],
                "state": ["TX", "TX"],
                "naics_primary": ["325199", "325199"],
                "standardized_parent_company_name": ["ACME CHEMICAL CORPORATION"] * 2,
                "parent_company_db_num": [None, None],
            }
        ),
        bool_fac,
    )
    bool_pin = _pin_file(bool_fac, "epa_tri_facilities")
    bool_out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_bool",
            input_pins={"epa_tri_facilities": bool_pin},
        )
    )
    assert bool_out.entity_obs.num_rows == 0
    assert bool_out.rel_claim.num_rows == 0


# ---------------------------------------------------------------------------
# WARNING 11: CSV field_size_limit handles >128 KB quoted fields
# ---------------------------------------------------------------------------


def test_csv_field_size_limit_exceeds_128kb_across_wave3ab_connectors(tmp_path: Path) -> None:
    huge_blob = "X" * 160_000  # > default 131,072-byte csv.field_size_limit
    orig_limit = csv.field_size_limit()
    try:
        # 1. fac_sam_sbir (SBIR CSV)
        csv.field_size_limit(131_072)
        sbir_csv = tmp_path / "sbir.csv"
        sbir_csv.write_text(
            f'Company,UEI,Duns,State,Abstract\n"HUGE CORP",ABC123DEF456,123456780,VA,"{huge_blob}"\n',
            encoding="utf-8",
        )
        out_fac = FacSamSbirConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s1",
                input_pins={"sbir_awards": _pin_file(sbir_csv, "sbir_awards")},
            )
        )
        assert out_fac.entity_obs.num_rows == 1
        assert csv.field_size_limit() >= 10 * 1024 * 1024

        # 2. gleif_crosswalk
        csv.field_size_limit(131_072)
        gleif_csv = tmp_path / "gleif_bic.csv"
        gleif_csv.write_text(
            f'LEI,BIC,NOTE\n5493001KJTIIGC8Y1R12,DEUTDEFF,"{huge_blob}"\n',
            encoding="utf-8",
        )
        base_lei = _write_base_orgs_with_redirects(
            tmp_path / "base_lei",
            orgs=[("org:db", "Deutsche Bank AG", "NY", "lei", "5493001KJTIIGC8Y1R12")],
        )
        out_gl = GleifCrosswalkConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables=base_lei,
                scratch_dir=tmp_path / "s2",
                input_pins={"gleif_bic": _pin_file(gleif_csv, "gleif_bic")},
            )
        )
        assert out_gl.id_claim.num_rows == 1

        # 3. dol_form5500
        csv.field_size_limit(131_072)
        f5500_csv = tmp_path / "f5500.csv"
        f5500_csv.write_text(
            "ACK_ID,SPONS_DFE_EIN,SPONS_DFE_PN,SPONSOR_DFE_NAME,PLAN_NAME,"
            f"SPONS_DFE_LOC_US_STATE,FORM_PLAN_YEAR_BEGIN_DATE,FORM_TAX_PRD,EXTRA_NOTE\n"
            f'ACK1,123456780,001,ACME CORP,ACME 401K,CA,2024-01-01,2024-12-31,"{huge_blob}"\n',
            encoding="utf-8",
        )
        out_5500 = DolForm5500Connector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s3",
                input_pins={"dol_f5500": _pin_file(f5500_csv, "dol_f5500")},
            )
        )
        assert out_5500.rel_claim.num_rows == 0

        # 4. pcaob_form_ap
        csv.field_size_limit(131_072)
        pcaob_csv = tmp_path / "FirmFilings.csv"
        pcaob_csv.write_text(
            "Latest Form AP Filing,Firm ID,Firm Name,Firm Country,Firm Issuing State,"
            f"Issuer CIK,Issuer CIK None,Audit Report Date,Form Filing ID,Extra\n"
            f'1,42,BIG FOUR AUDIT LLP,United States,New York,0000320193,false,2024-02-15,F1,"{huge_blob}"\n',
            encoding="utf-8",
        )
        out_pcaob = PcaobFormApConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s4",
                input_pins={"pcaob_form_ap": _pin_file(pcaob_csv, "pcaob_form_ap")},
            )
        )
        assert out_pcaob.rel_claim.num_rows == 1

        # 5. faa_aircraft
        csv.field_size_limit(131_072)
        faa_csv = tmp_path / "MASTER.txt"
        faa_csv.write_text(
            "N-NUMBER,TYPE REGISTRANT,NAME,CITY,STATE,COUNTRY,CERT ISSUE DATE,EXPIRATION DATE,UNIQUE ID,EXTRA\n"
            f'10009,3,ACME CORP,CHICAGO,IL,US,20240101,20290101,U1,"{huge_blob}"\n',
            encoding="utf-8",
        )
        out_faa = FaaAircraftConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s5",
                input_pins={"faa_releasable_aircraft": _pin_file(faa_csv, "faa_releasable_aircraft")},
            )
        )
        assert out_faa.judgement_or_queue.num_rows == 1

        # 6. canada_lobbying
        csv.field_size_limit(131_072)
        ca_zip = tmp_path / "ca_reg_huge.zip"
        with zipfile.ZipFile(ca_zip, "w") as zf:
            zf.writestr(
                "Registration_PrimaryExport.csv",
                "REG_ID_ENR,REG_TYPE_ENR,REG_NUM_ENR,CLIENT_ORG_CORP_NUM,"
                "EN_CLIENT_ORG_CORP_NM_AN,EN_FIRM_NM_FIRME_AN,EFFECTIVE_DATE_VIGUEUR,EXTRA\n"
                f'101,1,R1,C1,MAPLE ENERGY INC.,NORTHERN LOBBYING LLP,2024-05-01,"{huge_blob}"\n',
            )
        out_ca = CanadaLobbyingConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s6",
                input_pins={"canada_ocl_registrations": _pin_file(ca_zip, "canada_ocl_registrations")},
            )
        )
        assert out_ca.rel_claim.num_rows == 1

        # 7. gsa_faca
        csv.field_size_limit(131_072)
        faca_csv = tmp_path / "faca_huge.csv"
        faca_csv.write_text(
            "Agency Abbr,Agency Name,Committee Number,Fiscal Year,First Name,Last Name,"
            f"Occupation Or Affiliation,Appointment Start Date,Extra\n"
            f'USDA,Department of Agriculture,1294,2024,Jane,Doe,Researcher,2024-01-15,"{huge_blob}"\n',
            encoding="utf-8",
        )
        out_faca = GsaFacaConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s7",
                input_pins={"gsa_faca_2024": _pin_file(faca_csv, "gsa_faca_2024")},
            )
        )
        assert out_faca.rel_claim.num_rows == 1

        # 8. ferc_561_fed_boards
        csv.field_size_limit(131_072)
        ferc_csv = tmp_path / "ferc_huge.csv"
        ferc_csv.write_text(
            "accession_number,dockets,ferc_cid,company_name,director_name,calendar_year,filed_date,description\n"
            f'20240101-0001,ID-9999,C000191,EXELON CORPORATION,Jane Director,2024,2024-04-30,"Form 561 {huge_blob}"\n',
            encoding="utf-8",
        )
        out_ferc = Ferc561FedBoardsConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s8",
                input_pins={"ferc_561": _pin_file(ferc_csv, "ferc_561")},
            )
        )
        assert out_ferc.rel_claim.num_rows == 1
    finally:
        csv.field_size_limit(orig_limit)


# ---------------------------------------------------------------------------
# WARNING 12: DOL OLMS numeric string yrCovered + bool/OOB rejection
# ---------------------------------------------------------------------------


def test_dol_olms_accepts_numeric_string_yr_covered_and_rejects_bool_or_oob(tmp_path: Path) -> None:
    lm20 = tmp_path / "olms_lm2021_str_yr.jsonl"
    lm20.write_text(
        "\n".join(
            json.dumps(r)
            for r in (
                {
                    "formFiled": "LM-20",
                    "rptId": 10,
                    "srNum": 501,
                    "yrCovered": "2024",
                    "empLabOrg": "STR YEAR CONSULTANT INC.",
                    "subLabOrg": "STR YEAR CLIENT INC.",
                    "state": "CA",
                },
                {
                    "formFiled": "LM-20",
                    "rptId": 11,
                    "srNum": 502,
                    "yrCovered": True,
                    "empLabOrg": "BOOL YEAR CONSULTANT INC.",
                    "subLabOrg": "BOOL YEAR CLIENT INC.",
                    "state": "CA",
                },
                {
                    "formFiled": "LM-20",
                    "rptId": 12,
                    "srNum": 503,
                    "yrCovered": "1958",
                    "empLabOrg": "OOB LOW CONSULTANT INC.",
                    "subLabOrg": "OOB LOW CLIENT INC.",
                    "state": "CA",
                },
                {
                    "formFiled": "LM-20",
                    "rptId": 13,
                    "srNum": 504,
                    "yrCovered": "2101",
                    "empLabOrg": "OOB HIGH CONSULTANT INC.",
                    "subLabOrg": "OOB HIGH CLIENT INC.",
                    "state": "CA",
                },
            )
        )
        + "\n",
        encoding="utf-8",
    )
    lm10 = tmp_path / "olms_lm10_str_yr.jsonl"
    lm10.write_text(
        json.dumps(
            {
                "formFiled": "LM-10",
                "rptId": 20,
                "srNum": 601,
                "yrCovered": " 2023 ",
                "empLabOrg": "LM10 EMPLOYER CORP.",
                "subLabOrg1": "LM10 PERSUADER LLC",
                "state": "TX",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    conn = DolOlmsPersuadersConnector()
    pins = {
        "olms_lm2021_engagements": _pin_file(lm20, "olms_lm2021_engagements"),
        "olms_lm10_details": _pin_file(lm10, "olms_lm10_details"),
    }
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins=pins,
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in pins.values()),
        allow_tier2_mint=True,
    )

    rels = out.rel_claim.to_pylist()
    by_sub = {r["subject_identifier"]: r for r in rels}
    assert by_sub["C-00501"]["valid_from"] == date(2024, 1, 1)
    assert by_sub["C-00501"]["valid_through"] == date(2024, 12, 31)
    assert '"year":2024' in by_sub["C-00501"]["evidence_locator"]

    for bad_id in ("C-00502", "C-00503", "C-00504"):
        assert by_sub[bad_id]["valid_from"] == AS_OF
        assert by_sub[bad_id]["valid_through"] is None

    lm10_rels = [r for r in rels if r["object_identifier"] == "E-00601"]
    assert len(lm10_rels) == 1
    assert lm10_rels[0]["valid_from"] == date(2023, 1, 1)
    assert lm10_rels[0]["valid_through"] == date(2023, 12, 31)


# ---------------------------------------------------------------------------
# NIT 13: gleif_crosswalk strips ASCII control chars before validating opencorporates_id
# ---------------------------------------------------------------------------


def test_gleif_crosswalk_strips_control_chars_in_opencorporates_id(tmp_path: Path) -> None:
    assert _normalize_target_value("opencorporates_id", "us_de/123\x0145") is None
    assert _normalize_target_value("opencorporates_id", "us_de/123\x7f45") is None
    assert _normalize_target_value("opencorporates_id", "us_de/123\x0045") is None
    assert _normalize_target_value("opencorporates_id", "US_DE/12345\x01") == "us_de/12345"

    base_tables = _write_base_orgs_with_redirects(
        tmp_path / "base",
        orgs=[("org:lei1", "Acme Global Ltd", "DE", "lei", "5493001KJTIIGC8Y1R12")],
    )
    oc_csv = tmp_path / "gleif_oc.csv"
    oc_csv.write_text(
        "LEI,OPENCORPORATESID\n"
        "5493001KJTIIGC8Y1R12,us_de/123\x0145\n"
        "5493001KJTIIGC8Y1R12,us_de/98765\n",
        encoding="utf-8",
    )

    conn = GleifCrosswalkConnector()
    pin = _pin_file(oc_csv, "gleif_oc")
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"gleif_oc": pin},
        )
    )
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({pin.sha256}), allow_tier2_mint=True
    )

    claims = out.id_claim.to_pylist()
    assert [c["source_identifier"] for c in claims] == ["us_de/98765"]


# ---------------------------------------------------------------------------
# NIT 14: canada_lobbying cleans \x1e/\x1f from reg_id and comlog_id locators
# ---------------------------------------------------------------------------


def test_canada_lobbying_cleans_control_chars_in_reg_id_and_comlog_id_locators(
    tmp_path: Path,
) -> None:
    reg_zip = tmp_path / "ca_reg_ctrl.zip"
    with zipfile.ZipFile(reg_zip, "w") as zf:
        zf.writestr(
            "Registration_PrimaryExport.csv",
            "REG_ID_ENR,REG_TYPE_ENR,REG_NUM_ENR,CLIENT_ORG_CORP_NUM,"
            "EN_CLIENT_ORG_CORP_NM_AN,EN_FIRM_NM_FIRME_AN,EFFECTIVE_DATE_VIGUEUR\n"
            "503\x1e582\x1f,1,R1,C1,NORTHERN ENERGY INC.,MAPLE PUBLIC AFFAIRS LLP,2024-03-01\n",
        )
        zf.writestr(
            "Registration_GovernmentInstExport.csv",
            "REG_ID_ENR,INSTITUTION\n"
            "503\x1e582\x1f,Department of Finance Canada\n",
        )

    comm_zip = tmp_path / "ca_comm_ctrl.zip"
    with zipfile.ZipFile(comm_zip, "w") as zf:
        zf.writestr(
            "Communication_DpohExport.csv",
            "COMLOG_ID,INSTITUTION,DPOH_FIRST_NM_PRENOM_TCPD,DPOH_LAST_NM_TCPD,DPOH_TITLE_TITRE_TCPD\n"
            "999\x1e001\x1f,Natural Resources Canada,Pat,Official,Director General\n",
        )
        zf.writestr(
            "Communication_PrimaryExport.csv",
            "COMLOG_ID,CLIENT_ORG_CORP_NUM,EN_CLIENT_ORG_CORP_NM_AN,COMM_DATE\n"
            "999\x1e001\x1f,C1,NORTHERN ENERGY INC.,2024-06-15\n",
        )

    conn = CanadaLobbyingConnector()
    pins = {
        "canada_ocl_registrations": _pin_file(reg_zip, "canada_ocl_registrations"),
        "canada_ocl_communications": _pin_file(comm_zip, "canada_ocl_communications"),
    }
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins=pins,
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in pins.values()),
        allow_tier2_mint=True,
    )

    rels = out.rel_claim.to_pylist()
    assert len(rels) >= 3  # firm->client, client->Finance (reg_inst), client->NRCan (comlog)
    for tbl in (out.entity_obs, out.rel_claim):
        for row in tbl.to_pylist():
            loc = row["evidence_locator"]
            assert "\x1e" not in loc and "\x1f" not in loc


# ---------------------------------------------------------------------------
# NIT 15: Bounded dates reject 9999-12-31 and 0001-01-01 sentinels
# ---------------------------------------------------------------------------


def test_bounded_dates_reject_9999_and_0001_sentinels_across_wave3ab(tmp_path: Path) -> None:
    # 1. dol_form5500
    f5500 = tmp_path / "f5500_sentinel.csv"
    f5500.write_text(
        "ACK_ID,SPONS_DFE_EIN,SPONS_DFE_PN,SPONSOR_DFE_NAME,PLAN_NAME,"
        "SPONS_DFE_LOC_US_STATE,FORM_PLAN_YEAR_BEGIN_DATE,FORM_TAX_PRD\n"
        "A1,123456780,001,ACME CORP,ACME 401K,CA,0001-01-01,9999-12-31\n",
        encoding="utf-8",
    )
    sch_c = tmp_path / "sch_c_sentinel.csv"
    sch_c.write_text(
        "ACK_ID,PROVIDER_ELIGIBLE_NAME,PROVIDER_ELIGIBLE_EIN,PROVIDER_ELIGIBLE_US_STATE\n"
        "A1,FIDELITY INVESTMENTS INC,987654320,MA\n",
        encoding="utf-8",
    )
    out_5500 = DolForm5500Connector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "d1",
            input_pins={
                "dol_f5500": _pin_file(f5500, "dol_f5500"),
                "dol_sch_c_item1": _pin_file(sch_c, "dol_sch_c_item1"),
            },
        )
    )
    rel_5500 = out_5500.rel_claim.to_pylist()[0]
    assert rel_5500["valid_from"] == date(AS_OF.year, 1, 1)
    assert rel_5500["valid_through"] is None

    # 2. pcaob_form_ap
    pcaob = tmp_path / "pcaob_sentinel.csv"
    pcaob.write_text(
        "Latest Form AP Filing,Firm ID,Firm Name,Firm Country,Firm Issuing State,"
        "Issuer CIK,Issuer CIK None,Audit Report Date,Fiscal Period End Date,Filing Date,Form Filing ID\n"
        "1,42,AUDIT LLP,United States,New York,0000320193,false,9999-12-31,0001-01-01,12/31/9999,F1\n",
        encoding="utf-8",
    )
    out_pcaob = PcaobFormApConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "d2",
            input_pins={"pcaob_form_ap": _pin_file(pcaob, "pcaob_form_ap")},
        )
    )
    rel_pcaob = out_pcaob.rel_claim.to_pylist()[0]
    assert rel_pcaob["valid_from"] == AS_OF
    assert rel_pcaob["valid_through"] == AS_OF

    # 3. canada_lobbying
    ca_zip = tmp_path / "ca_sentinel.zip"
    with zipfile.ZipFile(ca_zip, "w") as zf:
        zf.writestr(
            "Registration_PrimaryExport.csv",
            "REG_ID_ENR,REG_TYPE_ENR,REG_NUM_ENR,CLIENT_ORG_CORP_NUM,"
            "EN_CLIENT_ORG_CORP_NM_AN,EN_FIRM_NM_FIRME_AN,"
            "EFFECTIVE_DATE_VIGUEUR,POSTED_DATE_PUBLICATION,END_DATE_FIN\n"
            "1,1,R1,C1,MAPLE INC.,NORTHERN LLP,9999-12-31,0001-01-01,9999-12-31\n",
        )
    out_ca = CanadaLobbyingConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "d3",
            input_pins={"canada_ocl_registrations": _pin_file(ca_zip, "canada_ocl_registrations")},
        )
    )
    rel_ca = out_ca.rel_claim.to_pylist()[0]
    assert rel_ca["valid_from"] == AS_OF
    assert rel_ca["valid_through"] is None

    # 4. faa_aircraft
    base_faa = _write_base_orgs_with_redirects(
        tmp_path / "base_faa",
        orgs=[("org:a", "ACME AVIATION CORP", "IL", "sam", "ACMEUEI00001")],
    )
    faa_txt = tmp_path / "MASTER.txt"
    faa_txt.write_text(
        "N-NUMBER,TYPE REGISTRANT,NAME,CITY,STATE,COUNTRY,CERT ISSUE DATE,EXPIRATION DATE,UNIQUE ID\n"
        "10009,3,ACME AVIATION CORP,CHICAGO,IL,US,00010101,99991231,U1\n",
        encoding="utf-8",
    )
    out_faa = FaaAircraftConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_faa,
            scratch_dir=tmp_path / "d4",
            input_pins={"faa_releasable_aircraft": _pin_file(faa_txt, "faa_releasable_aircraft")},
        )
    )
    idc_faa = out_faa.id_claim.to_pylist()[0]
    assert idc_faa["valid_from"] is None
    assert idc_faa["valid_through"] is None

    # 5. nrc_reactors
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(
        [
            "Plant Name, Unit Number",
            "Docket Number",
            "License Number",
            "Licensee",
            "Location",
            "Operating License Issued",
            "Operating License Expires",
            "Year of Update",
        ]
    )
    ws.append(
        [
            "Sentinel Plant",
            "05000529",
            "NPF-51",
            "Sentinel Power LLC",
            "Phoenix, AZ",
            "01/01/0001",
            "12/31/9999",
            2025,
        ]
    )
    nrc_xlsx = tmp_path / "nrc_sentinel.xlsx"
    wb.save(nrc_xlsx)
    out_nrc = NrcReactorsConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "d5",
            input_pins={"nrc_operating_reactors": _pin_file(nrc_xlsx, "nrc_operating_reactors")},
        )
    )
    rel_nrc = out_nrc.rel_claim.to_pylist()[0]
    assert rel_nrc["valid_from"] == date(2025, 1, 1)
    assert rel_nrc["valid_through"] is None

    # 6. gsa_faca
    faca_gz = tmp_path / "faca_sentinel.csv.gz"
    with gzip.open(faca_gz, "wt", encoding="utf-8") as fh:
        fh.write(
            "Agency Abbr,Agency Name,Committee Number,Fiscal Year,First Name,Last Name,"
            "Appointment Start Date,Appointment End Date\n"
            "USDA,Department of Agriculture,1294,2024,Jane,Doe,01/01/0001,12/31/9999\n"
        )
    out_faca = GsaFacaConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "d6",
            input_pins={"gsa_faca_2024": _pin_file(faca_gz, "gsa_faca_2024")},
        )
    )
    rel_faca = out_faca.rel_claim.to_pylist()[0]
    assert rel_faca["valid_from"] == date(2024, 1, 1)
    assert rel_faca["valid_through"] is None

    # 7. ferc_561_fed_boards
    assert parse_fvra_date("9999-12-31") is None
    assert parse_fvra_date("12/31/9999") is None
    assert parse_fvra_date("0001-01-01") is None
    assert parse_fvra_date("01/01/0001") is None
    assert parse_fvra_date("2024-06-15") == date(2024, 6, 15)

    ferc_csv = tmp_path / "ferc_sentinel.csv"
    ferc_csv.write_text(
        "accession_number,dockets,ferc_cid,company_name,director_name,calendar_year,filed_date,description\n"
        "20240101-0001,ID-9999,C000191,EXELON CORPORATION,Jane Director,,9999-12-31,Form 561 filing\n",
        encoding="utf-8",
    )
    out_ferc = Ferc561FedBoardsConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "d7",
            input_pins={"ferc_561": _pin_file(ferc_csv, "ferc_561")},
        )
    )
    rel_ferc = out_ferc.rel_claim.to_pylist()[0]
    assert rel_ferc["valid_from"] == AS_OF
    assert rel_ferc["last_observed_on"] == AS_OF


# ---------------------------------------------------------------------------
# P0 BLOCKER B2: Zero CROSS_PRODUCT in b_labels CTE probe + redirected label match
# ---------------------------------------------------------------------------


def test_b_labels_probe_explain_has_zero_cross_product_and_resolves_redirected_labels(
    tmp_path: Path,
) -> None:
    """Verify all 4 connectors' b_labels SQL have zero CROSS_PRODUCT and resolve redirected labels."""
    base_dir = tmp_path / "base_labels"
    base_dir.mkdir(parents=True, exist_ok=True)

    orgs_path = base_dir / "organizations.parquet"
    ids_path = base_dir / "entity-identifiers.parquet"
    labels_path = base_dir / "entity-labels.parquet"
    redir_path = base_dir / "entity-redirects.parquet"

    # Canonical names intentionally differ from input names so ONLY b_labels + b_redir resolves them!
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:cur_faa", "org:cur_fcc", "org:cur_nrc", "org:cur_olms"],
                "canonical_name": [
                    "PARENT AVIATION HOLDINGS CORP",
                    "PARENT BROADCAST HOLDINGS INC",
                    "PARENT NUCLEAR HOLDINGS LLC",
                    "PARENT CONSULTING HOLDINGS INC",
                ],
                "state": ["IL", "MO", "OH", "PA"],
                "status": ["active", "active", "active", "active"],
                "audience": ["publishable", "publishable", "publishable", "publishable"],
            }
        ),
        orgs_path,
    )
    # Primary identifiers sit on superseded org_ids redirected to org:cur_*!
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization"] * 4,
                "org_id": ["org:old_id_faa", "org:old_id_fcc", "org:old_id_nrc", "org:old_id_olms"],
                "person_id": pa.array([None] * 4, type=pa.string()),
                "source_system": ["sam", "fcc_frn", "ferc_cid", "sec"],
                "source_identifier": ["FAAUEI000001", "0001234567", "C000555", "0005555555"],
                "is_primary": [True] * 4,
                "audience": ["publishable"] * 4,
                "valid_from": pa.array([None] * 4, type=pa.date32()),
                "valid_through": pa.array([None] * 4, type=pa.date32()),
            }
        ),
        ids_path,
    )
    # DBA/alias labels sit on DIFFERENT superseded org_ids redirected to org:cur_*!
    pq.write_table(
        pa.table(
            {
                "entity_id": [
                    "org:old_lbl_faa",
                    "org:old_lbl_fcc",
                    "org:old_lbl_nrc",
                    "org:old_lbl_olms",
                ],
                "entity_kind": ["organization"] * 4,
                "label_kind": ["dba", "alias", "dba", "alias"],
                "label": [
                    "MIDWEST CHARTER JETS CORP",
                    "HEARTLAND RADIO GROUP INC",
                    "BUCKEYE NUCLEAR GENERATION LLC",
                    "KEYSTONE LABOR ADVISORS INC",
                ],
                "tenure": [0, 0, 0, 0],
                "valid_from": pa.array([None] * 4, type=pa.date32()),
                "valid_through": pa.array([None] * 4, type=pa.date32()),
            }
        ),
        labels_path,
    )
    pq.write_table(
        pa.table(
            {
                "superseded_id": [
                    "org:old_id_faa",
                    "org:old_lbl_faa",
                    "org:old_id_fcc",
                    "org:old_lbl_fcc",
                    "org:old_id_nrc",
                    "org:old_lbl_nrc",
                    "org:old_id_olms",
                    "org:old_lbl_olms",
                ],
                "current_id": [
                    "org:cur_faa",
                    "org:cur_faa",
                    "org:cur_fcc",
                    "org:cur_fcc",
                    "org:cur_nrc",
                    "org:cur_nrc",
                    "org:cur_olms",
                    "org:cur_olms",
                ],
            }
        ),
        redir_path,
    )
    base_tables = {
        "linked/organizations": orgs_path,
        "linked/entity-identifiers": ids_path,
        "linked/entity-labels": labels_path,
        "linked/entity-redirects": redir_path,
    }

    # 1. Assert EXPLAIN has ZERO CROSS_PRODUCT for all 4 connectors (with AND without redirects).
    con = open_bounded_duckdb()
    try:
        register_parquet_view(con, "b_orgs", orgs_path, reject_symlinks=True)
        register_parquet_view(con, "b_ids", ids_path, reject_symlinks=True)
        register_parquet_view(con, "b_labels", labels_path, reject_symlinks=True)
        register_parquet_view(con, "b_redir", redir_path, reject_symlinks=True)
        for tbl_name, key_val in (
            ("faa_ckeys", "midwest charter jets"),
            ("fcc_ckeys", "heartland radio group"),
            ("nrc_ckeys", "buckeye nuclear generation"),
            ("olms_ckeys", "keystone labor advisors"),
        ):
            con.register(tbl_name, pa.table({"k": pa.array([key_val], type=pa.string())}))

        aud_sql = "AND i.audience = 'publishable'"
        vf_sql = "AND (i.valid_from IS NULL OR i.valid_from <= CAST('2026-12-26' AS DATE))"
        vt_sql = "AND (i.valid_through IS NULL OR i.valid_through >= CAST('2026-12-26' AS DATE))"
        for name, sql_fn in (
            ("faa_aircraft", _build_faa_label_probe_sql),
            ("fcc_broadcast_323", _build_fcc_label_probe_sql),
            ("nrc_reactors", _build_nrc_label_probe_sql),
            ("dol_olms_persuaders", _build_olms_label_probe_sql),
        ):
            for has_redir in (True, False):
                sql = sql_fn(
                    has_redirects=has_redir,
                    aud_sql=aud_sql,
                    vf_sql=vf_sql,
                    vt_sql=vt_sql,
                )
                plan = "\n".join(str(r[1]) for r in con.execute(f"EXPLAIN {sql}").fetchall())
                assert "CROSS_PRODUCT" not in plan, (
                    f"{name} (has_redirects={has_redir}) planned CROSS_PRODUCT:\n{plan}"
                )
    finally:
        con.close()

    # 2. Functional end-to-end verification across all 4 connectors via redirected b_labels + b_ids!
    # FAA
    faa_txt = tmp_path / "MASTER.txt"
    faa_txt.write_text(
        "N-NUMBER,TYPE REGISTRANT,NAME,CITY,STATE,COUNTRY,CERT ISSUE DATE,EXPIRATION DATE,UNIQUE ID\n"
        "77701,3,MIDWEST CHARTER JETS CORP,CHICAGO,IL,US,20210101,20290101,U1\n",
        encoding="utf-8",
    )
    faa_pin = _pin_file(faa_txt, "faa_releasable_aircraft")
    faa_conn = FaaAircraftConnector()
    faa_out = faa_conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "s_lbl_faa",
            input_pins={"faa_releasable_aircraft": faa_pin},
        )
    )
    _validate_connector_output_duckdb(
        faa_conn, faa_out, allowed_source_shas=frozenset({faa_pin.sha256}), allow_tier2_mint=True
    )
    assert [(c["anchor_system"], c["anchor_identifier"], c["source_identifier"]) for c in faa_out.id_claim.to_pylist()] == [
        ("sam", "FAAUEI000001", "N77701")
    ]

    # FCC 323
    wb_fcc = openpyxl.Workbook()
    ws_fcc = wb_fcc.active
    ws_fcc.title = "Tables 1 and 2"
    ws_fcc.append([None] * 10)
    ws_fcc.append(
        [
            "Call Sign (as of December 2024)",
            "10/1/2023 Call Sign (if different)",
            "FCC ID",
            "City",
            "State",
            "Metro 1-100",
            "Metro 101+",
            "Outside Metro",
            "Licensee (as of December 2024)",
            "10/1/2023 Licensee",
        ]
    )
    ws_fcc.append(["KHRG", "", 777, "ST LOUIS", "MO", 1, 0, 0, "HEARTLAND RADIO GROUP INC", "HEARTLAND RADIO GROUP INC"])
    bio_fcc = io.BytesIO()
    wb_fcc.save(bio_fcc)
    fcc_zip = tmp_path / "fcc_lbl.zip"
    with zipfile.ZipFile(fcc_zip, "w") as zf:
        zf.writestr("323 Spreadsheets/AM Commercial.xlsx", bio_fcc.getvalue())
    fcc_pin = _pin_file(fcc_zip, "fcc_323_commercial")
    fcc_conn = FccBroadcast323Connector()
    fcc_out = fcc_conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "s_lbl_fcc",
            input_pins={"fcc_323_commercial": fcc_pin},
        )
    )
    _validate_connector_output_duckdb(
        fcc_conn, fcc_out, allowed_source_shas=frozenset({fcc_pin.sha256}), allow_tier2_mint=True
    )
    assert [(c["anchor_system"], c["anchor_identifier"], c["source_identifier"]) for c in fcc_out.id_claim.to_pylist()] == [
        ("fcc_frn", "0001234567", "777")
    ]

    # NRC
    wb_nrc = openpyxl.Workbook()
    ws_nrc = wb_nrc.active
    ws_nrc.append(
        [
            "Plant Name, Unit Number",
            "Docket Number",
            "License Number",
            "Licensee",
            "Location",
            "Operating License Issued",
            "Operating License Expires",
            "Year of Update",
        ]
    )
    ws_nrc.append(["Buckeye Unit 1", "05000777", "NPF-77", "BUCKEYE NUCLEAR GENERATION LLC", "Oak Harbor, OH", "01/01/2020", "01/01/2050", 2025])
    nrc_xlsx = tmp_path / "nrc_lbl.xlsx"
    wb_nrc.save(nrc_xlsx)
    nrc_pin = _pin_file(nrc_xlsx, "nrc_operating_reactors")
    nrc_conn = NrcReactorsConnector()
    nrc_out = nrc_conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "s_lbl_nrc",
            input_pins={"nrc_operating_reactors": nrc_pin},
        )
    )
    _validate_connector_output_duckdb(
        nrc_conn, nrc_out, allowed_source_shas=frozenset({nrc_pin.sha256}), allow_tier2_mint=True
    )
    assert [(c["anchor_system"], c["anchor_identifier"], c["source_identifier"]) for c in nrc_out.id_claim.to_pylist()] == [
        ("ferc_cid", "C000555", "05000777")
    ]

    # DOL OLMS
    olms_jsonl = tmp_path / "olms_lbl.jsonl"
    olms_jsonl.write_text(
        json.dumps(
            {
                "formFiled": "LM-20",
                "rptId": 777,
                "srNum": 777,
                "yrCovered": 2024,
                "empLabOrg": "KEYSTONE LABOR ADVISORS INC",
                "subLabOrg": "CLIENT EMPLOYER CORP",
                "state": "PA",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    olms_pin = _pin_file(olms_jsonl, "olms_lm2021_engagements")
    olms_conn = DolOlmsPersuadersConnector()
    olms_out = olms_conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "s_lbl_olms",
            input_pins={"olms_lm2021_engagements": olms_pin},
        )
    )
    _validate_connector_output_duckdb(
        olms_conn, olms_out, allowed_source_shas=frozenset({olms_pin.sha256}), allow_tier2_mint=True
    )
    assert [(c["anchor_system"], c["anchor_identifier"], c["source_identifier"]) for c in olms_out.id_claim.to_pylist()] == [
        ("sec", "0005555555", "C-00777")
    ]


# ---------------------------------------------------------------------------
# gleif_crosswalk underscore -> hyphen org_mention grammar + epa_tri review ref
# ---------------------------------------------------------------------------


def test_gleif_crosswalk_hyphenates_underscore_target_sys_in_org_mention_handles(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ensure underscore-bearing target systems (e.g. opencorporates_id) emit valid hyphenated org_mention IDs."""
    orig_once = guards.once_per_entity_systems()
    monkeypatch.setattr(
        guards,
        "once_per_entity_systems",
        lambda: frozenset((*orig_once, "opencorporates_id")),
    )
    base_tables = _write_base_orgs_with_redirects(
        tmp_path / "base_gleif_oc",
        orgs=[
            ("org:lei1", "Alpha Global Ltd", "DE", "lei", "5493001KJTIIGC8Y1R12"),
            ("org:lei2", "Beta Global Ltd", "DE", "lei", "5493001KJTIIGC8Y1R99"),
        ],
    )
    oc_csv = tmp_path / "gleif_oc_clash.csv"
    oc_csv.write_text(
        "LEI,OPENCORPORATESID\n"
        # LEI 1 has TWO distinct opencorporates_id values -> triggers gleif-opencorporates-id-multi
        "5493001KJTIIGC8Y1R12,us_de/11111\n"
        "5493001KJTIIGC8Y1R12,us_de/22222\n"
        # LEI 2 shares us_de/22222 with LEI 1 -> triggers gleif-opencorporates-id-clash
        "5493001KJTIIGC8Y1R99,us_de/22222\n",
        encoding="utf-8",
    )

    conn = GleifCrosswalkConnector()
    pin = _pin_file(oc_csv, "gleif_oc")
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"gleif_oc": pin},
        )
    )
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({pin.sha256}), allow_tier2_mint=True
    )

    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 2
    handles = [r["left_source_identifier"] for r in jq]
    assert any(h.startswith("gleif-opencorporates-id-multi:") for h in handles)
    assert any(h.startswith("gleif-opencorporates-id-clash:") for h in handles)
    for h in handles:
        assert "_" not in h
        assert re.fullmatch(guards.MENTION_IDENTIFIER_PATTERN, h), f"Invalid mention ID: {h!r}"


def test_epa_tri_default_visual_review_ref_is_verified_and_clean() -> None:
    conn = EpaTriConnector()
    assert validate_connector_registration(conn) == []
    vref = conn.raw_visual_review_ref
    assert vref.ticket_id == "ss-8ap4"
    assert vref.disposition == "valid"
    assert vref.original_sha256 == "5613dd8454b08deb160e3f1dec18c1a9b45464bc0ef8453c97989ea0d4fdbce2"
    assert vref.original_sha256 != "f" * 64
    for field_val in (
        vref.review_doc_path,
        vref.original_path,
        vref.viewed_image_path,
    ):
        assert not Path(field_val).is_absolute()
        assert not field_val.startswith("/")
