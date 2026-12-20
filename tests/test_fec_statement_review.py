"""Form 1 positions and amendment history remain distinct from a dated campaign role."""

import json
import os
from datetime import date
from pathlib import Path

import pytest
from ddk.catalog_access import CatalogError

from spicyentities.fec_statement_review import _changes, compare, review

DAY = date(2026, 11, 22)
FILER, FIRST, SECOND = "C00812388", "C00817361", "C00825034"


def filing(key, *ids, revision=0, effective="20221005"):
    return {
        "version": "8.4", "qualified": True, "form": "F1A" if revision else "F1N",
        "filer": FILER, "file": f"{100 + revision}.fec", "source_url": "https://docquery.fec.gov/dcdev/posted/",
        "original": "FEC-100" if revision else "", "amendment": str(revision), "effective": effective,
        "participants": [{
            "target": value, "name": None, "field": "3", "kind": "committee",
            "status": "source_id_shape" if value else "not_reported",
            "locator": {"collection_id": key, "source_record_id": f"{key}/{i}", "version": "8.4"},
        } for i, value in enumerate(ids)],
    }


def test_repeated_amendments_drop_a_participant_without_erasing_history():
    filings = {"a": filing("a", FIRST, SECOND), "b": filing("b", FIRST, SECOND, revision=1),
               "c": filing("c", SECOND, revision=2), "e": filing("e", FIRST, revision=4)}
    result = compare(filings, {}, set(), {}, DAY)
    changes = result["amendments"]
    assert changes["b"]["repeated"] == sorted([FIRST, SECOND])
    assert changes["c"]["not_repeated"] == [FIRST] and FIRST in result["filing_links"]["a"]["endpoints"]
    assert changes["e"] == {"status": "missing_predecessor", "root": "FEC-100", "expected_number": 3}
    assert result["by_version"]["8.4"]["reported_committee"] == 6
    filings["a"]["qualified"] = False
    assert _changes(filings)["b"]["status"] == "unsupported_predecessor"
    filings["a"]["source_url"] = "https://docquery.fec.gov/senate/posted/100.fec"
    assert _changes(filings)["b"]["status"] == "missing_predecessor"


def test_role_date_is_the_effective_date_and_current_coverage_is_separate():
    roles = {FILER: [{"from": date(2022, 10, 5), "through": date(2022, 10, 5)}],
             FIRST: [{"from": date(2022, 10, 6), "through": DAY}]}
    filings = {"a": filing("a", FIRST, "", None, FILER), "b": filing("b", FIRST, effective="")}
    result = compare(filings, roles, {("H2AK01158", FIRST)}, {FIRST: "org:current"}, DAY)
    stats = result["by_version"]["8.4"]
    assert stats["blank"] == stats["absent"] == stats["self_reference"] == 1
    assert stats["dated_filer_role"] == 1 and stats["current_partner"] == 2
    assert result["current_designation_pairs"] == 1
    assert not result["filing_links"]["a"]["endpoints"][FIRST]["dated_campaign_roles"]
    assert result["filing_links"]["b"]["effective_cycle"] == "unknown"
    filings["a"]["participants"].append(filings["a"]["participants"][0])
    with pytest.raises(ValueError, match="position"):
        compare(filings, roles, set(), {}, DAY)


def test_unsupported_pin_fails_before_catalog_read(tmp_path):
    path = tmp_path / "filings"
    path.write_bytes(b"{}")
    with pytest.raises(ValueError, match="input pin differs"):
        review({"filings": {"path": path, "sha256": "0" * 64, "bytes": 2}})


@pytest.mark.skipif(not os.getenv("SPICYENTITIES_FEC_STATEMENTS"), reason="needs ss-m438 replay")
def test_retained_replay_and_catalog():
    inputs = json.loads(Path(os.environ["SPICYENTITIES_FEC_STATEMENTS"]).read_text())
    result = review(inputs)
    filings = json.loads(Path(inputs["filings"]["path"]).read_text())
    assert len(filings) == 144 and result["by_version"]["5.2"]["unsupported"] == 3
    baseline = next(f for f in filings.values() if f["file"] == "1642590.fec")
    positions = [(p["field"], p["target"]) for p in baseline["participants"] if p["locator"]["byte_offset"] == 567]
    assert positions == [("3", ""), ("4", FIRST)]
    original = result["by_version"]["8.4"]
    assert (original["filings_with_committee_id"], original["reported_committee"], original["blank"]) == (9, 35, 26)
    assert result["by_effective_cycle"]["2014"]["reported_committee"] == 53
    assert result["by_version"]["8.1"]["other_target"] == 2
    modern = result["by_version"]["8.5"]
    assert (modern["reported_committee"], modern["self_reference"], modern["name_without_id"]) == (230, 3, 7)
    changed = next(key for key, f in filings.items() if f["file"] == "1815462.fec")
    assert result["amendments"][changed]["not_repeated"] == [FIRST]
    older = next(key for key, f in filings.items() if f["file"] == "1063.fec")
    roles = result["filing_links"][older]["endpoints"]["C00458059"]["dated_campaign_roles"]
    assert {r["candidate"] for r in roles} == {"S8AK00090"}
    assert all(r["from"] <= date(2014, 9, 29) <= r["through"] for r in roles)
    with pytest.raises(CatalogError, match="lock"):
        review({**inputs, "lock": "0" * 64})
