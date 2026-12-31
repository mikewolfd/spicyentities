"""Wave 3C tests for EnforcementTrackerConnector and StateLobbying40Connector (ss-cx9r)."""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import zipfile
from dataclasses import replace
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine, schema_contract as sc
from spicyentities.connector_engine import StatutoryWallViolationError
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    validate_connector_registration,
)
from spicyentities.connectors._wave3c_archives import (
    iter_safe_tar_members,
    iter_safe_zip_members,
    open_bounded_gzip_text,
)
from spicyentities.connectors._enforcement_dates import check_enforcement_dates
from spicyentities.connectors.enforcement_tracker import (
    ENFORCEMENT_TRACKER_ASSERTER,
    US_PUBLIC_DOMAIN_LICENSE,
    EnforcementTrackerConnector,
    _extract_row_target,
)
from spicyentities.connectors.state_lobbying_40 import (
    MIN_SPOT_RECONCILIATION_ROWS,
    GovSpotReconciliationReceipt,
    StateLobbying40Connector,
    ThirdPartyMirrorRefusedError,
    _is_valid_lobbying_org,
    _normalize_state_code,
)

AS_OF = date(2026, 12, 25)


def _pin(path: Path, *, system: str = "federal_agencies", scope: str = "test:wave3c", source_url: str | None = None) -> ConnectorInputPin:
    sha = hashlib.sha256(path.read_bytes()).hexdigest()
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=sha,
        observed_at="2026-12-25T00:00:00Z",
        scope=scope,
        source_url=source_url,
    )


def _write_csv(path: Path, headers: list[str], rows: list[list[str]], *, gz: bool = False) -> Path:
    opener = gzip.open if gz else open
    with opener(path, "wt", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(headers)
        w.writerows(rows)
    return path


def _valid_spot_receipt(mirror_sha: str, feed_key: str) -> GovSpotReconciliationReceipt:
    return GovSpotReconciliationReceipt(
        feed_key=feed_key,
        mirror_sha256=mirror_sha,
        gov_source_url="https://lobbying.sec.state.ma.us/PublicReports/Verify",
        checked_rows=MIN_SPOT_RECONCILIATION_ROWS,
        matched_rows=MIN_SPOT_RECONCILIATION_ROWS,
        mismatch_count=0,
        sample_locators=tuple(f"row:{i}" for i in range(1, MIN_SPOT_RECONCILIATION_ROWS + 1)),
        verified_at="2026-12-25T12:00:00Z",
        verifier="audit:wave3c-spot-check",
        status="verified",
    )


# ---------------------------------------------------------------------------
# 1. EnforcementTrackerConnector: positive coverage + planted negative controls
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("kind", "name"), [
    ("vessel", "UNASSIGNED UNASSIGNED"),
    ("vessel", "N/A N/A"),
    ("vessel", "UNKNOWN UNKNOWN"),
    ("aircraft", "UNASSIGNED UNASSIGNED"),
    ("aircraft", "DELETE / ERROR"),
    ("vessel", "12/30/2026"),
    ("entity", "John & Mary Smith"),
    ("entity", "Mr. & Mrs. Doe"),
    ("entity", "Avery Example & Robin Sample"),
    ("", "Smith & Wesson"),
])
def test_trade_gov_rejects_junk_and_unconfirmed_entities(kind: str, name: str) -> None:
    assert _extract_row_target("trade_gov", {"type": kind, "name": name}, listed_on=AS_OF) is None


@pytest.mark.parametrize(("kind", "name"), [
    ("entity", "Al-Noor & Sons"),
    ("entity", "Smith & Wesson"),
    ("entity", "Avery Example & Robin Sample LLP"),
    ("vessel", "Example Voyager"),
    ("aircraft", "N123AB"),
])
def test_trade_gov_keeps_commercial_entities_and_named_assets(kind: str, name: str) -> None:
    target = _extract_row_target("trade_gov", {"type": kind, "name": name}, listed_on=AS_OF)
    assert target is not None and target[3] == name


def test_enforcement_tracker_direct_gov_org_only_and_pii_hygiene(tmp_path: Path) -> None:
    conn = EnforcementTrackerConnector()
    assert validate_connector_registration(conn, allow_tier2_mint=True) == []
    contract = sc.load_schema_contract()
    assert contract["predicates"]["enforcement_action_against"]["family"] == "sanctions_exclusions"

    # OIG LEIE: 2 clean orgs (1 valid NPI, 1 sentinel 0000000000 NPI) + 2 planted individual persons!
    oig_csv = _write_csv(
        tmp_path / "oig_updated.csv",
        [
            "LASTNAME", "FIRSTNAME", "MIDNAME", "BUSNAME", "GENERAL", "SPECIALTY",
            "UPIN", "NPI", "DOB", "ADDRESS", "CITY", "STATE", "ZIP", "EXCLTYPE", "EXCLDATE",
        ],
        [
            ["", "", "", "ACME PHARMACY INC", "OTHER BUSINESS", "PHARMACY", "", "1972902351", "", "123 Main Street", "NEW YORK", "NY", "10040", "1128b8", "20240501"],
            ["", "", "", "BEACON HOME HEALTH LLC", "OTHER BUSINESS", "HOME HEALTH", "", "0000000000", "", "456 Oak Avenue", "CHICAGO", "IL", "60601", "1128a1", "20240615"],
            ["SMITH", "JANE", "A", "", "IND- LIC HC SERV", "NURSE", "", "1112223334", "19780412", "789 Elm Drive", "AUSTIN", "TX", "78701", "1128a1", "20240701"],
            ["DOE", "JOHN", "", "JOHN DOE MD", "PHYSICIAN", "MD", "", "1234567890", "19650101", "100 Maple Lane", "BOSTON", "MA", "02110", "1128b4", "20240801"],
        ],
    )

    # Only the first Trade.gov row supplies evidence of an organization.
    csl_csv = _write_csv(
        tmp_path / "csl_consolidated.csv",
        [
            "_id", "source", "entity_number", "type", "programs", "name", "title", "addresses",
            "federal_register_notice", "start_date", "end_date", "dates_of_birth", "places_of_birth",
            "citizenships", "nationalities",
        ],
        [
            ["100", "Specially Designated Nationals (SDN) - Treasury Department", "100", "Entity", "SDGT", "VTB BANK PUBLIC JOINT STOCK COMPANY", "", "Moscow, RU", "", "2022-02-24", "", "", "", "", ""],
            ["101", "Specially Designated Nationals (SDN) - Treasury Department", "101", "Individual", "SDGT", "IVAN PETROV", "", "Moscow", "", "2022-03-01", "", "1975-01-01", "Moscow", "RU", "RU"],
            ["102", "Entity List (EL) - Bureau of Industry and Security", "", "", "", "Abdul Satar Ghoura", "", "Kabul", "76 FR 71867", "2011-11-21", "", "", "", "", ""],
            ["103", "Entity List (EL) - Bureau of Industry and Security", "", "Entity", "", "Ghost Shell Corp", "", "Dubai", "", "2023-05-05", "", "1980-02-02", "", "", ""],
            ["104", "Entity List", "", "Entity", "", "UNASSIGNED UNASSIGNED", "", "", "", "2023-05-05", "", "", "", "", ""],
        ],
    )

    # CMS Nursing Home Penalties (6-char leading-zero CCN)
    cms_csv = _write_csv(
        tmp_path / "nursing_home_penalties.csv",
        ["CMS Certification Number (CCN)", "Provider Name", "Penalty Date", "Penalty Type", "Fine ID", "Fine Amount"],
        [
            ["015019", "MERRY WOOD LODGE", "2024-09-01", "Fine", "38063", "182968"],
        ],
    )

    # EPA ECHO ZIP with CASE_FACILITIES.csv (12-digit EPA FRS)
    epa_zip = tmp_path / "epa_case_downloads.zip"
    with zipfile.ZipFile(epa_zip, "w") as zf:
        zf.writestr(
            "CASE_FACILITIES.csv",
            "ACTIVITY_ID,CASE_NUMBER,REGISTRY_ID,FACILITY_NAME,FISCAL_YEAR\n"
            "7272,02-2000-0537,110000318193,SWEPCO TUBE CORPORATION,2024\n",
        )

    # SEC AP (1 org + 1 natural person dropped) + CFPB + BSEE (with row-1 literal header quirk) + FEC legal AF
    sec_csv = _write_csv(
        tmp_path / "sec_ap.csv.gz",
        ["date", "primary_title", "respondents_and_summary"],
        [
            ["Dec. 22, 2026", "Pacific Century Securities, LLC", "Release No. 34-107320 contact@leak.org 555-234-5678"],
            ["Dec. 21, 2026", "Cherish Jacob", "Individual respondent"],
        ],
        gz=True,
    )
    cfpb_csv = _write_csv(
        tmp_path / "cfpb.csv",
        ["title", "url", "date"],
        [["Synapse Financial Technologies, Inc.", "https://www.consumerfinance.gov/a", "Date filed: AUG 21, 2025"]],
    )
    bsee_csv = _write_csv(
        tmp_path / "bsee_penalties.csv",
        ["source_page", "c1", "c2", "c3", "c4"],
        [
            ["https://www.bsee.gov/x", "Operator Name and Case No.", "Violation", "Penalty", "Reg"],
            ["https://www.bsee.gov/x", "Exxon Corp", "Valve failure", "$25,000", "250.40.a"],
        ],
    )
    fec_jsonl = tmp_path / "fec_legal_admin_fines.jsonl.gz"
    with gzip.open(fec_jsonl, "wt", encoding="utf-8") as fh:
        fh.write(json.dumps({
            "doc_id": "af_4855",
            "committee_id": "C00763649",
            "name": "CITIZENS PROSPERITY COMMITTEE",
            "type": "admin_fines",
            "final_determination_date": "2025-05-09T00:00:00",
        }) + "\n")

    pins = {
        "oig_leie": _pin(oig_csv, system="npi"),
        "trade_gov_csl": _pin(csl_csv),
        "cms_nhp": _pin(cms_csv, system="cms_ccn"),
        "epa_echo": _pin(epa_zip, system="epa_frs"),
        "sec_enforcement:ap": _pin(sec_csv),
        "cfpb_enforcement": _pin(cfpb_csv),
        "bsee_enforcement": _pin(bsee_csv),
        "fec_enforcement:af": _pin(fec_jsonl),
    }

    out = conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "scratch", input_pins=pins))
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 9  # 2 OIG orgs + 1 CSL org + 1 CMS + 1 EPA + 1 SEC org + 1 CFPB + 1 BSEE + 1 FEC
    assert all(r["relationship_type"] == "enforcement_action_against" for r in rels)
    assert all(r["asserted_by"] == ENFORCEMENT_TRACKER_ASSERTER for r in rels)
    assert all(US_PUBLIC_DOMAIN_LICENSE in r["evidence_locator"] for r in rels)

    # Planted negative control assertions: ZERO person leaks from OIG LEIE, Trade.gov CSL, or SEC!
    blob = json.dumps(rels, default=str).lower()
    for leaked in ("jane smith", "john doe", "ivan petrov", "abdul satar ghoura", "ghost shell", "cherish jacob", "0000000000", "contact@leak.org", "555-234-5678", "123 main street"):
        assert leaked not in blob, f"Unexpected individual or PII leak: {leaked}"

    # Verify exact direct-key linkage (OIG org NPI, CMS CCN, EPA FRS)
    obj_pairs = {(r["object_system"], r["object_identifier"]) for r in rels}
    assert ("npi", "1972902351") in obj_pairs
    assert ("cms_ccn", "015019") in obj_pairs
    assert ("epa_frs", "110000318193") in obj_pairs


def test_epa_join_uses_only_unambiguous_milestones_for_the_same_case(tmp_path):
    archive = tmp_path / "cases.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr(
            "CASE_FACILITIES.csv",
            "ACTIVITY_ID,CASE_NUMBER,REGISTRY_ID,FISCAL_YEAR\n"
            "1,A,110000000001,2022\n2,B,110000000002,2022\n3,C,110000000003,2022\n"
            "4,D,110000000004,2022\n5,E,110000000005,2022\n",
        )
        zf.writestr(
            "CASE_MILESTONES.csv",
            "ACTIVITY_ID,CASE_NUMBER,SUB_ACTIVITY_TYPE_CODE,ACTUAL_DATE\n"
            "1,A,CPOA,01/02/2022\n1,A,FOE,04/01/2022\n1,A,CAFO,04/01/2022\n2,B,CMF,2022-05-06\n"
            "3,C,ROPNA,2022-07-01\n3,C,CLOSE,2022-07-01\n3,X,FOE,2022-08-01\n"
            "4,D,CAFO,2022-01-01\n4,D,CAFO,2022-02-01\n5,E,FOE,2026-12-21\n",
        )
        zf.writestr(
            "EPA_INFORMAL_ENFORCEMENT_ACTIONS.csv",
            "REGISTRY_ID,ACTIVITY_ID,CASE_NUMBER,ACHIEVED_DATE\n110000000006,1,A,\n",
        )
    pin = replace(_pin(archive), observed_at="2026-12-20T12:00:00Z")
    ctx = ConnectorContext(AS_OF, {}, tmp_path / "stage", input_pins={"epa_echo": pin})
    claims = EnforcementTrackerConnector().extract(ctx).rel_claim
    assert claims.equals(EnforcementTrackerConnector().extract(replace(ctx, as_of=date(2027, 1, 1))).rel_claim)
    rows = claims.to_pylist()
    assert len(rows) == 6
    assert [(r["valid_from"], r["validity_basis"]) for r in rows[:2]] == [
        (date(2022, 4, 1), "stated"), (date(2022, 5, 6), "stated"),
    ]
    order = json.loads(rows[0]["evidence_locator"].split("#")[1])
    assert order["row"] == "CASE_FACILITIES.csv:line=2"
    assert order["date_row"] == "CASE_MILESTONES.csv:line=4"
    assert order["milestone"] == "CAFO"
    for row in rows[2:]:
        assert row["validity_basis"] == "snapshot"
        assert row["first_observed_on"] == row["valid_from"] == date(2026, 12, 20)
        assert json.loads(row["evidence_locator"].split("#")[1])["date_basis"] == "listed_as_of"
        assert "date_basis=listed_as_of" in row["role_detail"]


def test_enforcement_recovers_closure_and_alternate_dates(tmp_path):
    fdic = tmp_path / "banks.csv"
    fdic.write_bytes(b"Bank Name\xa0,Cert\xa0,Closing Date\xa0\nExample Bank Inc,12345,2-Feb-01\xa0\n")
    failures = _write_csv(
        tmp_path / "failures.csv", ["NAME", "CERT", "FAILDATE", "RESDATE", "BRDATE"],
        [["Example Bank Corp", "12346", "1/16/2009", "2/16/2009", "4/5/2026"]],
    )
    sec = _write_csv(
        tmp_path / "orders.csv", ["company", "date", "order_date", "filing_date", "year"],
        [["Example Inc", "2024", "9999-12-31", "Date filed: AUG 21, 2024", "2024"]],
    )
    epa = _write_csv(
        tmp_path / "settlements.csv", ["registry_id", "settlement_entered_date", "settlement_lodged_date"],
        [["110000000005", "unreadable", "01/02/2024"]],
    )
    pins = {
        "fdic_failed_banks": _pin(failures), "fdic_failed_banks:list": _pin(fdic),
        "sec_enforcement": _pin(sec), "epa_echo": _pin(epa),
    }
    ctx = ConnectorContext(AS_OF, {}, tmp_path / "stage", input_pins=pins)
    rows = EnforcementTrackerConnector().extract(ctx).rel_claim.to_pylist()
    assert all(row["validity_basis"] == "stated" for row in rows)
    assert {json.loads(row["evidence_locator"].split("#")[1])["date_field"]: row["valid_from"]
            for row in rows} == {
        "faildate": date(2009, 1, 16),
        "closing date": date(2001, 2, 2),
        "filing_date": date(2024, 8, 21),
        "settlement_lodged_date": date(2024, 1, 2),
    }


def test_enforcement_build_date_spike_is_per_source_and_exempts_listings(tmp_path):
    def pin(name, day, count):
        return _pin(_write_csv(tmp_path / name, ["company", "cik", "date"],
                               [["Test Corp", str(i + 1), day] for i in range(count)]))

    pins = {"sec_enforcement": pin("sec.csv", AS_OF.isoformat(), 5),
            "cfpb_enforcement": pin("cfpb.csv", "2020-10-10", 20)}
    ctx = ConnectorContext(AS_OF, {}, tmp_path / "stage", input_pins=pins)
    with pytest.raises(ValueError, match="source=sec_gov.*5/5.*2026-12-25"):
        EnforcementTrackerConnector().extract(ctx)
    pins["sec_enforcement"] = pin("undated.csv", "", 5)
    rows = EnforcementTrackerConnector().extract(ctx).rel_claim.to_pylist()
    assert sum(r["validity_basis"] == "snapshot" for r in rows) == 5
    # Plant a regression to the old observed_span fallback, below the share
    # threshold but at the absolute limit.
    bad = {"relationship_type": "enforcement_action_against", "role_detail": "source=test",
           "valid_from": AS_OF, "validity_basis": "observed_span"}
    other = bad | {"valid_from": date(2020, 1, 1)}
    captured = date(2026, 12, 24)
    dates = {AS_OF, captured}
    on_capture = bad | {"valid_from": captured, "validity_basis": "stated"}
    # Separate days must not combine to reach the threshold.
    check_enforcement_dates(pa.Table.from_pylist([bad] * 99 + [on_capture] * 99 + [other] * 102), dates)
    with pytest.raises(ValueError, match="100/300"):
        check_enforcement_dates(pa.Table.from_pylist([bad] * 100 + [other] * 200), dates)


def test_enforcement_refuses_capture_day_spike_in_utc_even_on_a_later_build(tmp_path):
    def extract(day, as_of=AS_OF):
        csv_file = _write_csv(tmp_path / "capture.csv", ["company", "cik", "date"],
                              [["Example Corp", str(i + 1), day] for i in range(500)])
        pin = replace(_pin(csv_file), observed_at="2026-12-25T01:30:00+03:00")
        ctx = ConnectorContext(as_of, {}, tmp_path / "stage", input_pins={"sec_enforcement": pin})
        return EnforcementTrackerConnector().extract(ctx).rel_claim.to_pylist()

    with pytest.raises(ValueError, match="source=sec_gov.*500/500.*2026-12-24"):
        extract("2026-12-24")
    # A stated day after the UTC capture cannot date an action.
    rows = extract("2026-12-25")
    assert len(rows) == 500
    assert {(r["valid_from"], r["validity_basis"]) for r in rows} == {(date(2026, 12, 24), "snapshot")}
    cutoff = date(2026, 12, 23)
    assert all(r["first_observed_on"] == r["last_observed_on"] == cutoff for r in extract("", cutoff))


def test_enforcement_tracker_refuses_mirrors_enclaves_statutory_walls_and_symlinks(tmp_path: Path) -> None:
    conn = EnforcementTrackerConnector()
    good_csv = _write_csv(tmp_path / "good.csv", ["date", "title"], [["2025-01-01", "Acme Corp"]])

    # 1. Third-party mirror refused
    mirror_csv = _write_csv(tmp_path / "bunkum_whisard.csv", ["date", "title"], [["2025-01-01", "Acme Corp"]])
    with pytest.raises(ValueError, match="direct .gov public-domain"):
        conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "s1", input_pins={"cfpb_enforcement": _pin(mirror_csv)}))

    # 2. Enclave / CorpFam refused
    cf_csv = _write_csv(tmp_path / "corpfam_enclave.csv", ["date", "title"], [["2025-01-01", "Acme Corp"]])
    with pytest.raises(ValueError, match="direct .gov public-domain"):
        conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "s2", input_pins={"cfpb_enforcement": _pin(cf_csv)}))

    # 3. 52 U.S.C. 30111(a)(4) contributor table & column refused
    donor_csv = _write_csv(tmp_path / "fec_receipts_2024.csv", ["contributor_name", "contribution_receipt_amount"], [["Jane Donor", "500"]])
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "s3", input_pins={"fec_enforcement": _pin(donor_csv)}))

    # 4. 5 U.S.C. 13107 financial disclosure refused
    ptr_csv = _write_csv(tmp_path / "court_financial_disclosure.csv", ["spousal_income", "title"], [["10000", "Judge X"]])
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "s4", input_pins={"sec_enforcement": _pin(ptr_csv)}))

    # 5. Symlink & remote URI refused
    sym = tmp_path / "sym_cfpb.csv"
    sym.symlink_to(good_csv)
    with pytest.raises(ValueError, match="symlink"):
        conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "s5", input_pins={"cfpb_enforcement": _pin(sym)}))

    remote_pin = ConnectorInputPin(
        system="federal_agencies",
        provenance="retained",
        path=Path("https://example.gov/cfpb.csv"),
        sha256="a" * 64,
        observed_at="2026-12-25T00:00:00Z",
        scope="test:remote",
    )
    with pytest.raises(ValueError, match="remote URI"):
        conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "s6", input_pins={"cfpb_enforcement": remote_pin}))


# ---------------------------------------------------------------------------
# 2. StateLobbying40Connector: CHORUS + states + PII strip + 25-row mirror gate
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", [
    "Covington & Burling", "Ernst & Young", "K&L Gates", "Procter & Gamble",
    "Skadden & Arps", "S&P Global", "H&R Block",
    "Avery Example & Robin Sample LLP",
])
def test_state_lobbying_accepts_ampersand_firms(name: str) -> None:
    assert _is_valid_lobbying_org(name)


@pytest.mark.parametrize("name", [
    "N/A N/A", "UNKNOWN UNKNOWN", "NONE / NONE", "DELETE / ERROR",
    "John & Mary Smith", "Mr. & Mrs. Doe", "Avery Example & Robin Sample",
    "12/30/2026", "January 2, 2026",
    "https://example.com/association",
])
def test_state_lobbying_rejects_junk_and_joint_personal_names(name: str) -> None:
    assert not _is_valid_lobbying_org(name)


def test_state_lobbying_ignores_repeated_placeholders(tmp_path: Path) -> None:
    feed = _write_csv(
        tmp_path / "lobbying.csv",
        ["Type", "Lobbying Firm", "Client_Name", "Lobbyist_Name", "State"],
        [["Lobbying", "Example Advisors LLC", "N/A N/A", "UNKNOWN UNKNOWN", "MA"]],
    )
    out = StateLobbying40Connector().extract(ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={"muni_lobbying:boston": _pin(feed, system="state_lobbying_firm")},
    ))
    assert out.entity_obs.column("canonical_name").to_pylist() == ["Example Advisors LLC"]
    assert out.rel_claim.num_rows == 0


def test_state_lobbying_40_chorus_states_pii_strip_and_contribution_drop(tmp_path: Path) -> None:
    conn = StateLobbying40Connector()
    assert validate_connector_registration(conn, allow_tier2_mint=True) == []

    # CHORUS Parquet fixture
    chorus_pq = tmp_path / "chorus_positions.parquet"
    pq.write_table(
        pa.table({
            "state": ["NJ"],
            "client_name": ["New Jersey Builders Association"],
            "lobbyist_firm_name": ["Capitol Strategies LLC"],
            "lobbyist_rep_name": ["Alice Reynolds"],
            "state_unified_bill_id": ["NJ_A_0000001363_2014"],
            "year": [2024],
        }),
        chorus_pq,
    )

    # LA CSV with upstream RepresenationName typo + personal Phone/Street/Email PII
    la_csv = _write_csv(
        tmp_path / "la_lobbyists_2026.csv.gz",
        [
            "LobbyistFirstName", "LobbyistLastName", "LobbyistStreet", "LobbyistPhone",
            "Email", "RepresenationName", "LobbyistState",
        ],
        [
            ["Robert", "Abboud", "564 LAUREL STREET", "985-860-6700", "rob@private.org", "Greater Baton Rouge Economic Partnership", "Louisiana"],
        ],
        gz=True,
    )

    # Boston municipal CSV with 1 legitimate lobbying row + 1 Contribution row that MUST be dropped!
    boston_csv = _write_csv(
        tmp_path / "boston_lobbying.csv",
        ["Type", "Lobbying Firm", "Client_Name", "Lobbyist_Name", "Cell Phone", "State"],
        [
            ["Lobbying", "Beacon Hill Advisors LLC", "Metro Transit Coalition", "David Chen", "617-555-0199", "MA"],
            ["Contribution", "Evil Donor PAC", "Campaign Committee Inc", "Jane Donor", "617-555-0100", "MA"],
        ],
    )

    pins = {
        "chorus_positions": _pin(chorus_pq, system="state_lobbying_client"),
        "state_lobbying:la": _pin(la_csv, system="state_lobbying_client"),
        "muni_lobbying:boston": _pin(boston_csv, system="state_lobbying_firm"),
    }
    out = conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "s_lob", input_pins=pins))
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )

    rel_types = {r["relationship_type"] for r in out.rel_claim.to_pylist()}
    assert rel_types == {"state_lobbies_for", "state_lobbyist_at", "state_lobbied_bill"}

    all_text = json.dumps(out.entity_obs.to_pylist() + out.rel_claim.to_pylist(), default=str)
    for forbidden in ("985-860-6700", "617-555-0199", "rob@private.org", "564 LAUREL STREET", "Evil Donor PAC", "Jane Donor"):
        assert forbidden not in all_text, f"PII or Contribution row leaked: {forbidden}"


def test_state_lobbying_40_third_party_mirror_25_row_gov_receipt_gate(tmp_path: Path) -> None:
    mirror_csv = _write_csv(
        tmp_path / "ma_openamend_mirror.csv",
        ["State", "Lobbying Firm", "Client_Name", "Lobbyist_Name"],
        [["MA", "Bay State Strategies LLC", "Massachusetts Clean Energy Coalition", "Elena Vance"]],
    )
    mirror_pin = _pin(
        mirror_csv,
        system="state_lobbying_firm",
        scope="third_party_mirror:open_civic_mirror_MA_SOS_via_AMEND",
    )

    # 1. Missing receipt -> HARD-REFUSED!
    conn_no_rcpt = StateLobbying40Connector()
    with pytest.raises(ThirdPartyMirrorRefusedError, match="missing verified 25-row"):
        conn_no_rcpt.extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m1", input_pins={"state_lobbying:ma": mirror_pin})
        )

    # 2. Too few checked rows (24 < 25) -> HARD-REFUSED!
    short_rcpt = GovSpotReconciliationReceipt(
        feed_key="state_lobbying:ma",
        mirror_sha256=mirror_pin.sha256,
        gov_source_url="https://lobbying.sec.state.ma.us/PublicReports",
        checked_rows=24,
        matched_rows=24,
        mismatch_count=0,
        sample_locators=tuple(f"row:{i}" for i in range(1, 25)),
        verified_at="2026-12-25T12:00:00Z",
        verifier="audit:test",
        status="verified",
    )
    with pytest.raises(ThirdPartyMirrorRefusedError, match="checked_rows=24 < required 25"):
        StateLobbying40Connector(
            mirror_reconciliation_receipts={"state_lobbying:ma": short_rcpt}
        ).extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m2", input_pins={"state_lobbying:ma": mirror_pin})
        )

    # 3. Non-.gov URL -> HARD-REFUSED!
    bad_url_rcpt = GovSpotReconciliationReceipt(
        feed_key="state_lobbying:ma",
        mirror_sha256=mirror_pin.sha256,
        gov_source_url="https://openamend.example.org/data",
        checked_rows=25,
        matched_rows=25,
        mismatch_count=0,
        sample_locators=tuple(f"row:{i}" for i in range(1, 26)),
        verified_at="2026-12-25T12:00:00Z",
        verifier="audit:test",
        status="verified",
    )
    with pytest.raises(ThirdPartyMirrorRefusedError, match="not an official https .gov"):
        StateLobbying40Connector(
            mirror_reconciliation_receipts={"state_lobbying:ma": bad_url_rcpt}
        ).extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m3", input_pins={"state_lobbying:ma": mirror_pin})
        )

    # 4. SHA-256 mismatch -> HARD-REFUSED!
    bad_sha_rcpt = _valid_spot_receipt("f" * 64, "state_lobbying:ma")
    with pytest.raises(ThirdPartyMirrorRefusedError, match="does not match pinned SHA-256"):
        StateLobbying40Connector(
            mirror_reconciliation_receipts={"state_lobbying:ma": bad_sha_rcpt}
        ).extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m4", input_pins={"state_lobbying:ma": mirror_pin})
        )

    # 5. Mismatch count > 0 -> HARD-REFUSED!
    mismatch_rcpt = GovSpotReconciliationReceipt(
        feed_key="state_lobbying:ma",
        mirror_sha256=mirror_pin.sha256,
        gov_source_url="https://lobbying.sec.state.ma.us/PublicReports",
        checked_rows=25,
        matched_rows=25,
        mismatch_count=1,
        sample_locators=tuple(f"row:{i}" for i in range(1, 26)),
        verified_at="2026-12-25T12:00:00Z",
        verifier="audit:test",
        status="verified",
    )
    with pytest.raises(ThirdPartyMirrorRefusedError, match="mismatch_count=1 != 0"):
        StateLobbying40Connector(
            mirror_reconciliation_receipts={"state_lobbying:ma": mismatch_rcpt}
        ).extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m5", input_pins={"state_lobbying:ma": mirror_pin})
        )

    # 6. Verified 25-row .gov JSON receipt on disk -> ADMITTED & provenance recorded!
    rcpt_path = tmp_path / "ma_spot_receipt.json"
    ok_rcpt = _valid_spot_receipt(mirror_pin.sha256, "state_lobbying:ma")
    rcpt_path.write_text(
        json.dumps({
            "feed_key": ok_rcpt.feed_key,
            "mirror_sha256": ok_rcpt.mirror_sha256,
            "gov_source_url": ok_rcpt.gov_source_url,
            "checked_rows": ok_rcpt.checked_rows,
            "matched_rows": ok_rcpt.matched_rows,
            "mismatch_count": ok_rcpt.mismatch_count,
            "sample_locators": list(ok_rcpt.sample_locators),
            "verified_at": ok_rcpt.verified_at,
            "verifier": ok_rcpt.verifier,
            "status": ok_rcpt.status,
        }),
        encoding="utf-8",
    )
    conn_ok = StateLobbying40Connector(mirror_reconciliation_receipts={"state_lobbying:ma": rcpt_path})
    out_ok = conn_ok.extract(
        ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m6", input_pins={"state_lobbying:ma": mirror_pin})
    )
    connector_engine._validate_connector_output_duckdb(
        conn_ok,
        out_ok,
        allowed_source_shas=frozenset(p.sha256 for p in out_ok.source_pins),
        allow_tier2_mint=True,
    )
    assert out_ok.rel_claim.num_rows == 2
    assert all('"mirror_verified_rows":25' in r["evidence_locator"] for r in out_ok.rel_claim.to_pylist())

    # 7. Symlinked receipt file -> HARD-REFUSED!
    sym_rcpt = tmp_path / "sym_receipt.json"
    sym_rcpt.symlink_to(rcpt_path)
    with pytest.raises(ThirdPartyMirrorRefusedError, match="symlink"):
        StateLobbying40Connector(
            mirror_reconciliation_receipts={"state_lobbying:ma": sym_rcpt}
        ).extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m7", input_pins={"state_lobbying:ma": mirror_pin})
        )

    # 8. BLOCKER 3 forged-receipt bypasses ALL HARD-REFUSED!
    # 8a. Bare https://gov/fake and https://.gov/fake URLs
    for bad_gov_url in ("https://gov/fake", "https://.gov/fake", "https://a..gov/fake", "http://ethics.ma.gov/x"):
        forged_url_rcpt = GovSpotReconciliationReceipt(
            feed_key="state_lobbying:ma",
            mirror_sha256=mirror_pin.sha256,
            gov_source_url=bad_gov_url,
            checked_rows=25,
            matched_rows=25,
            mismatch_count=0,
            sample_locators=tuple(f"row:{i}" for i in range(1, 26)),
            verified_at="2026-12-25T12:00:00Z",
            verifier="audit:test",
            status="verified",
        )
        with pytest.raises(ThirdPartyMirrorRefusedError, match="official https"):
            StateLobbying40Connector(
                mirror_reconciliation_receipts={"state_lobbying:ma": forged_url_rcpt}
            ).extract(
                ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m8a", input_pins={"state_lobbying:ma": mirror_pin})
            )

    # 8b. Bool / float / string coercion on checked_rows / matched_rows / mismatch_count
    with pytest.raises(ThirdPartyMirrorRefusedError, match="exact int"):
        GovSpotReconciliationReceipt(
            feed_key="state_lobbying:ma",
            mirror_sha256=mirror_pin.sha256,
            gov_source_url="https://lobbying.sec.state.ma.us/PublicReports",
            checked_rows=25,
            matched_rows=25,
            mismatch_count=False,  # type: ignore[arg-type]
            sample_locators=tuple(f"row:{i}" for i in range(1, 26)),
            verified_at="2026-12-25T12:00:00Z",
            verifier="audit:test",
        )
    bool_json_rcpt = tmp_path / "bool_receipt.json"
    bool_json_rcpt.write_text(
        json.dumps({
            "feed_key": "state_lobbying:ma",
            "mirror_sha256": mirror_pin.sha256,
            "gov_source_url": "https://lobbying.sec.state.ma.us/PublicReports",
            "checked_rows": 25.0,
            "matched_rows": 25,
            "mismatch_count": False,
            "sample_locators": [f"row:{i}" for i in range(1, 26)],
            "verified_at": "2026-12-25T12:00:00Z",
            "verifier": "audit:test",
            "status": "verified",
        }),
        encoding="utf-8",
    )
    with pytest.raises(ThirdPartyMirrorRefusedError, match="exact int"):
        StateLobbying40Connector(
            mirror_reconciliation_receipts={"state_lobbying:ma": bool_json_rcpt}
        ).extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m8b", input_pins={"state_lobbying:ma": mirror_pin})
        )

    # 8c. feed_key mismatch
    wrong_key_rcpt = _valid_spot_receipt(mirror_pin.sha256, "state_lobbying:other_state")
    with pytest.raises(ThirdPartyMirrorRefusedError, match="feed_key"):
        StateLobbying40Connector(
            mirror_reconciliation_receipts={"state_lobbying:ma": wrong_key_rcpt}
        ).extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m8c", input_pins={"state_lobbying:ma": mirror_pin})
        )

    # 8d. Symlinked ancestor directory on receipt Path
    real_rdir = tmp_path / "real_rcpt_dir"
    real_rdir.mkdir()
    nested_rcpt = real_rdir / "ok.json"
    nested_rcpt.write_text(rcpt_path.read_text(encoding="utf-8"), encoding="utf-8")
    sym_rdir = tmp_path / "sym_rcpt_dir"
    sym_rdir.symlink_to(real_rdir)
    with pytest.raises(ThirdPartyMirrorRefusedError, match="symlink"):
        StateLobbying40Connector(
            mirror_reconciliation_receipts={"state_lobbying:ma": sym_rdir / "ok.json"}
        ).extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m8d", input_pins={"state_lobbying:ma": mirror_pin})
        )

    # 8e. Corrupt JSON and invalid UTF-8 wrapped into ThirdPartyMirrorRefusedError
    bad_json = tmp_path / "corrupt.json"
    bad_json.write_text("{not valid json", encoding="utf-8")
    with pytest.raises(ThirdPartyMirrorRefusedError):
        StateLobbying40Connector(
            mirror_reconciliation_receipts={"state_lobbying:ma": bad_json}
        ).extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m8e", input_pins={"state_lobbying:ma": mirror_pin})
        )
    bad_utf8 = tmp_path / "bad_utf8.json"
    bad_utf8.write_bytes(b"\xff\xfe\xfd")
    with pytest.raises(ThirdPartyMirrorRefusedError):
        StateLobbying40Connector(
            mirror_reconciliation_receipts={"state_lobbying:ma": bad_utf8}
        ).extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "m8f", input_pins={"state_lobbying:ma": mirror_pin})
        )


def test_wave3c_enforcement_nhtsa_headerless_csl_4word_street_name_and_jsonl_record2(tmp_path: Path) -> None:
    """Regression coverage for BLOCKER 6, WARNING 8/9, and NIT 2/4 in EnforcementTrackerConnector."""
    conn = EnforcementTrackerConnector()
    assert conn.raw_visual_review_ref.disposition in {"valid", "corrected"}

    # 1. Headerless NHTSA FLAT_INV.zip (11 cols) + FLAT_RCL_POST_2010.zip (29 cols) emit line 1 AND line 2!
    inv_zip = tmp_path / "FLAT_INV.zip"
    with zipfile.ZipFile(inv_zip, "w") as zf:
        zf.writestr(
            "FLAT_INV.txt",
            "AQ08001\tPACE AMERICAN\tTRAILER\t2003\tWHEELS\tPACE AMERICAN, INC.\t20080618\t20081029\t\tSUBJ\tSUMMARY\n"
            "EA24002\tFORD\tF150\t2024\tBRAKES\tFORD MOTOR COMPANY\t20240501\t\t\tSUBJ2\tSUMMARY2\n",
        )
    rcl_zip = tmp_path / "FLAT_RCL_POST_2010.zip"
    with zipfile.ZipFile(rcl_zip, "w") as zf:
        row1 = [""] * 29
        row1[0], row1[1], row1[7], row1[12] = "81716", "10E045000", "BENTLEY MOTORS, INC.", "20101103"
        zf.writestr("FLAT_RCL_POST_2010.txt", "\t".join(row1) + "\n")

    # 2. CSL 4-word human name ("Carlos Alberto Morales Garcia") + ambiguous surname names ("John Bank", "Sarah Home") dropped!
    csl_csv = _write_csv(
        tmp_path / "csl_extra.csv",
        ["_id", "source", "type", "name", "start_date"],
        [
            ["201", "OFAC SDN - Treasury Department", "Entity", "Carlos Alberto Morales Garcia", "2024-01-01"],
            ["202", "OFAC SDN - Treasury Department", "Entity", "John Bank", "2024-01-01"],
            ["203", "OFAC SDN - Treasury Department", "Entity", "Sarah Home", "2024-01-01"],
            ["204", "OFAC SDN - Treasury Department", "Entity", "14 LAWRENCE AVE PHARMA LLC", "2024-01-01"],
        ],
    )

    # 3. FEC malformed committee_id with natural person dropped; valid C00123456 kept
    fec_jsonl = tmp_path / "fec_legal.jsonl"
    fec_jsonl.write_text(
        json.dumps({"doc_id": "1", "committee_id": "BAD_ID", "name": "Jane Individual", "final_determination_date": "2025-01-01"}) + "\n"
        + json.dumps({"doc_id": "2", "committee_id": "C00123456", "name": "CIVIC ACTION COMMITTEE", "final_determination_date": "2025-02-02"}) + "\n",
        encoding="utf-8",
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "s_nhtsa",
            input_pins={
                "nhtsa_enforcement:inv": _pin(inv_zip),
                "nhtsa_enforcement:rcl": _pin(rcl_zip),
                "trade_gov_csl": _pin(csl_csv),
                "fec_enforcement:legal": _pin(fec_jsonl),
            },
        )
    )
    rels = out.rel_claim.to_pylist()
    mentions = {r["object_mention_text"] for r in rels}
    assert "PACE AMERICAN, INC." in mentions
    assert "FORD MOTOR COMPANY" in mentions
    assert "BENTLEY MOTORS, INC." in mentions
    assert "14 LAWRENCE AVE PHARMA LLC" in mentions  # NOT mangled to "PHARMA LLC"!
    assert "CIVIC ACTION COMMITTEE" in mentions
    for dropped in ("Carlos Alberto Morales Garcia", "John Bank", "Sarah Home", "Jane Individual"):
        assert dropped not in mentions

    # 4. Forbidden column introduced on JSONL record #2 (not record #1!) CAUGHT fail-closed!
    late_donor_jsonl = tmp_path / "fec_late_leak.jsonl"
    late_donor_jsonl.write_text(
        json.dumps({"doc_id": "1", "committee_id": "C00123456", "name": "CLEAN COMMITTEE"}) + "\n"
        + json.dumps({"doc_id": "2", "contributor_name": "Jane Donor", "contribution_receipt_amount": 500}) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_late",
                input_pins={"fec_enforcement:late": _pin(late_donor_jsonl)},
            )
        )

    # 5. Symlinked ancestor directory on input pin refused fail-closed!
    real_dir = tmp_path / "real_enf_dir"
    real_dir.mkdir()
    real_csv = _write_csv(real_dir / "cfpb.csv", ["date", "title"], [["2025-01-01", "Acme Corp"]])
    sym_dir = tmp_path / "sym_enf_dir"
    sym_dir.symlink_to(real_dir)
    with pytest.raises(ValueError, match="symlink"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_sym_anc",
                input_pins={"cfpb_enforcement": _pin(sym_dir / real_csv.name)},
            )
        )


def test_wave3c_lobbying_state_inference_mirror_patterns_and_archive_bombs(tmp_path: Path) -> None:
    """Regression coverage for WARNING 12, WARNING 9, NIT 3, and BLOCKER 5 bounded archive helpers."""
    conn = StateLobbying40Connector()
    assert conn.raw_visual_review_ref.disposition == "corrected"

    # WARNING 12: us_md, la_city, los_angeles, LobbyistState, and space/hyphen PII columns!
    assert _normalize_state_code("", fallback_key="state_lobbying_feed:us_md") == "md"
    assert _normalize_state_code("", fallback_key="state_lobbying:la_city_2026") == "ca"
    assert _normalize_state_code("", fallback_key="state_lobbying:los_angeles") == "ca"

    lob_csv = _write_csv(
        tmp_path / "state_us_md.csv",
        ["LobbyistState", "FirmName", "ClientName", "LobbyistName", "Home Address", "Permanent-Address"],
        [["MD", "Chesapeake Strategies LLC", "Maryland Hospital Association", "Elena Rivera", "99 Secret Ln", "100 Private Rd"]],
    )
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "s_w12",
            input_pins={"state_lobbying_feed:us_md": _pin(lob_csv, system="state_lobbying_firm")},
        )
    )
    assert out.rel_claim.num_rows == 2
    blob = json.dumps(out.entity_obs.to_pylist() + out.rel_claim.to_pylist(), default=str)
    assert "99 Secret Ln" not in blob and "100 Private Rd" not in blob

    # Broadened mirror filename detection (e.g. "mirror.csv", "tx-mirror.csv")
    for fname in ("mirror.csv", "tx-mirror.csv"):
        mf = _write_csv(tmp_path / fname, ["State", "FirmName", "ClientName"], [["TX", "Lone Star Strategies LLC", "Texas Energy Coalition"]])
        with pytest.raises(ThirdPartyMirrorRefusedError):
            conn.extract(
                ConnectorContext(
                    as_of=AS_OF,
                    base_tables={},
                    scratch_dir=tmp_path / f"s_{fname}",
                    input_pins={"state_lobbying:tx": _pin(mf, system="state_lobbying_firm")},
                )
            )

    # Record #2 forbidden column in JSONL caught fail-closed
    bad_jsonl = tmp_path / "lob_late.jsonl"
    bad_jsonl.write_text(
        json.dumps({"state": "MD", "firm_name": "Chesapeake Strategies LLC", "client_name": "Maryland Hospital Association"}) + "\n"
        + json.dumps({"state": "MD", "contributor_name": "Secret Donor"}) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_lob_late",
                input_pins={"state_lobbying:md": _pin(bad_jsonl, system="state_lobbying_firm")},
            )
        )

    # BLOCKER 5: bounded ZIP / tar / gzip helper tests (backslash, .., bomb ratio, size cap, corrupt archive!)
    bad_bs_zip = tmp_path / "backslash.zip"
    with zipfile.ZipFile(bad_bs_zip, "w") as zf:
        zf.writestr("sub\\evil.csv", "a,b\n1,2\n")
    with pytest.raises(ValueError, match="backslash"):
        list(iter_safe_zip_members(bad_bs_zip))

    bad_trav_zip = tmp_path / "traversal.zip"
    with zipfile.ZipFile(bad_trav_zip, "w") as zf:
        zf.writestr("../escape.csv", "a,b\n1,2\n")
    with pytest.raises(ValueError, match="traversal"):
        list(iter_safe_zip_members(bad_trav_zip))

    bomb_zip = tmp_path / "bomb.zip"
    with zipfile.ZipFile(bomb_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("zeros.csv", "A" * 200_000)
    with pytest.raises(ValueError, match="compression-ratio|size limit"):
        list(iter_safe_zip_members(bomb_zip, max_compression_ratio=20.0, ratio_min_bytes=10_000))
    with pytest.raises(ValueError, match="size limit"):
        list(iter_safe_zip_members(bomb_zip, max_member_bytes=1024))

    corrupt_zip = tmp_path / "corrupt.zip"
    corrupt_zip.write_bytes(b"not a zip file")
    with pytest.raises(ValueError, match="Invalid or unreadable ZIP"):
        list(iter_safe_zip_members(corrupt_zip))

    corrupt_tar = tmp_path / "corrupt.tar.gz"
    corrupt_tar.write_bytes(b"not a tar file")
    with pytest.raises(ValueError, match="Invalid or unreadable tar"):
        list(iter_safe_tar_members(corrupt_tar))

    bomb_gz = tmp_path / "bomb.csv.gz"
    with gzip.open(bomb_gz, "wt", encoding="utf-8") as fh:
        fh.write("B" * 200_000)
    with pytest.raises(ValueError, match="size limit|compression-ratio"):
        with open_bounded_gzip_text(bomb_gz, max_bytes=4096) as fh:
            fh.read()
