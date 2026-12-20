"""FAC report IDs and EINs must not create organization matches."""

import csv
import io
import json
import os
from datetime import date
from pathlib import Path

import duckdb
import pytest
from ddk.catalog_access import CatalogError

from spicyentities.acquisitions import fac


def _source(*changes):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=[*fac._FIELDS, "auditor_email"])
    writer.writeheader()
    for i, overrides in enumerate(changes):
        writer.writerow({
            "report_id": f"2024-01-GSAFAC-{i:010}", "audit_year": "2024", "fac_accepted_date": "2025-03-11",
            "fy_start_date": "2023-02-01", "fy_end_date": "2024-01-31", "auditee_uei": "YLQMY5SGNE55",
            "auditee_ein": "001234567", "auditor_ein": "001234567", "is_public": "t",
            "resubmission_status": "most_recent", "resubmission_version": "1", "is_multiple_eins": "No",
            "is_additional_ueis": "No", "is_secondary_auditors": "No", "auditor_email": "never@example.org",
            **overrides,
        })
    return out.getvalue().encode()


def _screen(*changes, audience="publishable", status="active", sam="YLQMY5SGNE55", ein="001234567"):
    reports, counts = fac._reports(_source(*changes))
    assert "auditor_email" not in reports.column_names
    with duckdb.connect() as con:
        con.register("reports", reports)
        con.execute("create table identifiers as select 'organization' as entity_kind, 'sam' as source_system, "
                    "? as source_identifier, 'org:test' as org_id, null::date valid_from, null::date valid_through "
                    "union all select 'organization', 'ein', ?, 'org:test', null, null", [sam, ein])
        con.execute("create table organizations as select 'org:test' as org_id, ? as audience, ? as status",
                    [audience, status])
        result = con.execute(fac._SCREEN, {"as_of": date(2026, 1, 1)}).to_arrow_table()
        assert not {"auditee_ein", "auditor_ein", "auditor_email", "auditee_uei"} & set(result.column_names)
        return result.to_pylist(), counts


def test_public_current_rows_only_and_auditor_conflict_visible():
    rows, counts = _screen({}, {"is_public": "f"}, {"is_public": ""}, {"resubmission_status": "obsolete"})
    assert counts == {"current_public": 1, "nonpublic_or_unknown": 2, "superseded_or_unknown": 1}
    [row] = rows
    assert row["same_auditor_ein"] and row["candidate_org_id"] == "org:test"
    assert row["audit_year"] == "2024"
    with pytest.raises(ValueError, match="duplicate current public"):
        fac._reports(_source({}, {"report_id": "2024-01-GSAFAC-0000000000"}))


@pytest.mark.parametrize(("changes", "catalog", "reason"), [
    ({"auditee_uei": "bad"}, {}, "invalid_identifier"),
    ({"is_additional_ueis": "Yes"}, {}, "multiple_or_unknown"),
    ({"is_multiple_eins": ""}, {}, "multiple_or_unknown"),
    ({"fac_accepted_date": "2026-01-02"}, {}, "date_review"),
    ({"fy_end_date": "2021-01-02"}, {}, "date_review"),
    ({}, {"sam": "ZZZZZZZZZZZZ"}, "uei_unmatched"),
    ({}, {"ein": "221234567"}, "catalog_ein_conflict"),
    ({}, {"status": "merged"}, "catalog_restricted"),
    ({}, {"audience": "internal_evidence_only"}, "catalog_restricted"),
])
def test_holds_have_no_candidate_id(changes, catalog, reason):
    [row], _ = _screen(changes, **catalog)
    assert row["outcome"] == reason and row["candidate_org_id"] is None


def test_pin_and_repeated_uei_different_eins(tmp_path):
    rows, _ = _screen({}, {"auditee_ein": "221234567"})
    assert all(row["outcome"] == "inconsistent_reported_ein" and row["candidate_org_id"] is None for row in rows)
    path = tmp_path / "file.csv"
    path.write_bytes(_source({}))
    with pytest.raises(ValueError, match="input pin differs"):
        fac.review({"general": {"path": str(path), "bytes": path.stat().st_size, "sha256": "0" * 64}}, tmp_path / "out")


@pytest.mark.skipif(not os.getenv("SPICYENTITIES_FAC_INPUTS"), reason="needs retained ss-8itd inputs")
def test_pinned_annual_file_against_locked_catalog(tmp_path):
    pins = json.loads(Path(os.environ["SPICYENTITIES_FAC_INPUTS"]).read_text())
    result = fac.review(pins, tmp_path / "review")
    assert result["counts"] == {"nonpublic_or_unknown": 606, "current_public": 42920}
    assert sum(result["outcomes"].values()) == result["counts"]["current_public"]
    assert result["same_auditor_ein"] == 382
    assert result["outcomes"]["current_uei_match"] > 0
    with pytest.raises(CatalogError, match="lock"):
        fac.review({**pins, "lock": "0" * 64}, tmp_path / "tampered")
