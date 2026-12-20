"""The source review must retain uncertainty and never repair identities by inference."""

import json
import os
from collections import Counter
from pathlib import Path

import pytest

from spicyentities.gov_unit_review import COUNTY_VIEW, _court_review, _geography, review


def test_pin_mismatch_fails_before_reading_any_table(tmp_path):
    with pytest.raises(ValueError, match="Unreviewed"):
        review({"succession": {"sha256": "sha256:" + "0" * 64}})
    path = tmp_path / "states"
    path.write_bytes(b"bad")
    with pytest.raises(ValueError, match="input pin differs"):
        review({"succession": {"sha256": COUNTY_VIEW},
                "dim_state": {"sha256": "sha256:" + "0" * 64, "bytes": 3, "path": str(path)}})


def test_split_keeps_the_old_county_observation_and_requires_every_town_and_region():
    state = {"State_Abbr": "CT", "state_fips": "09"}
    regions = ("09120", "09190")
    link = {"State_Abbr": "CT", "county_fips_2020": "09001"}
    towns = {"0900108070": {"planning_region_fips": "09120"}, "0900104720": {"planning_region_fips": "09190"}}
    view = {"ctTowns": [{"before": "0900108070", "after": "0912008070"},
                        {"before": "0900104720", "after": "0919004720"}],
            "currentSuccessors": [{"original": "09001", "successor": r} for r in regions]}
    links = [{**link, "county_fips_2022": r, "ct_town_count": 1} for r in regions]
    historical = {**link, "eavs_row_id": 12, "county_fips_2022": None}

    def run(bridge=links, assignments=towns, rows=(historical,)):
        return _geography({"CT": state}, {"09001": state}, dict.fromkeys(regions, state),
                          bridge, assignments, view, rows)

    assert run()["eavs_rows"] == {"historical_only": 1}
    with pytest.raises(ValueError, match="Incomplete"):
        run(bridge=links[1:])
    with pytest.raises(ValueError, match="town assignment"):
        run(assignments={"0900108070": towns["0900104720"]})
    with pytest.raises(ValueError, match="Unsupported county"):
        run(bridge=links + links)
    with pytest.raises(ValueError, match="duplicate EAVS"):
        run(rows=(historical, historical))
    with pytest.raises(ValueError, match="Unverified EAVS"):
        run(rows=({**historical, "county_fips_2022": "09130"},))


def test_temporal_conflicts_missing_states_and_non_court_records_remain_visible():
    courts = {}
    observations = []
    for i, kind in enumerate(("S", "SAG", "TRS", "TT")):
        courts[kind] = {"jurisdiction": kind, "full_name": kind, "start_date": "1976-01-01",
                        "end_date": "", "parent_court_id": "", "in_use": "f"}
        observations.append({"cluster_id": i, "court_id": kind, "court_name": kind,
                             "State_Abbr": None, "court_jurisdiction": kind,
                             "date_filed": "1975-12-31" if i == 0 else "1976-01-01"})
    report = _court_review(courts, observations, {})
    assert report["nonfederal_clusters"] == {"state": 1, "attorney_general_reports": 1,
                                             "tribal": 1, "territorial": 1}
    assert report["nonfederal_courts_and_reports"]["S"]["reported_state"] is None
    assert report["outside_court_dates"] == [{"cluster_id": 0, "court_id": "S", "date_filed": "1975-12-31"}]
    with pytest.raises(ValueError, match="duplicate opinion cluster"):
        _court_review(courts, observations * 2, {})
    with pytest.raises(ValueError, match="Unverified CourtListener"):
        _court_review(courts, [{**observations[1], "court_jurisdiction": "S"}], {})


@pytest.mark.skipif(not os.getenv("SPICYENTITIES_GOV_UNIT_INPUTS"), reason="needs retained ss-m9gv sources")
def test_retained_input_scope():
    result = review(json.loads(Path(os.environ["SPICYENTITIES_GOV_UNIT_INPUTS"]).read_text()))
    geography, courts = result["geography"], result["courts"]
    assert geography["states"] == 56 and geography["counties_2022"] == 3235 and geography["towns"] == 169
    assert geography["eavs_rows"]["current_county"] == 63466
    assert geography["eavs_rows"]["historical_only"] == 8
    assert sum(geography["eavs_rows"].values()) == 64130
    assert Counter(row["group"] for row in courts["nonfederal_courts_and_reports"].values()) == {
        "state": 118, "territorial": 7, "tribal": 4, "attorney_general_reports": 4}
    assert Counter(row["court_id"] for row in courts["outside_court_dates"]) == {"kyctapp": 16, "ohio": 1, "wyo": 1}
