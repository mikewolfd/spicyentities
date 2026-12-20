"""Independent consumer checks of the public release and dated government IDs (ss-m9gv)."""

from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path

import duckdb
import pytest
from refspec.input_pin import read_verified_file_pin

from spicyentities.paths import DATAMAP_ROOT


@pytest.fixture(scope="module")
def public_units():
    keys = ["SPICYENTITIES_GOV_UNIT_INPUTS", "SPICYENTITIES_UNIT_PUBLIC_DIR", "SPICYENTITIES_UNIT_POINTER_SHA256"]
    if not all(os.environ.get(k) for k in keys):
        pytest.skip("Set the external government input manifest, local public export and publication digest")
    inputs, root, expected = (os.environ[k] for k in keys)
    root = Path(root)
    pointer = (root / "publication.v1.json").read_bytes()
    assert sha256(pointer).hexdigest() == expected
    manifest = json.loads(pointer)
    assert manifest["privacyAudit"]["passed"] is True
    with duckdb.connect(config={"threads": 2, "memory_limit": "480MB"}) as con:
        for key in ("government_units", "government_unit_codes", "government_unit_events", "entity_resolution"):
            spec = manifest["tables"][key]
            table = (root / spec["path"]).resolve(strict=True)
            assert table.is_relative_to(root.resolve())
            assert sha256(table.read_bytes()).hexdigest() == spec["sha256"]
            con.read_parquet(str(table)).create_view(key)
            assert con.execute(f"SELECT COUNT(*), COUNT(*) FILTER (audience='publishable') FROM {key}").fetchone() == (
                spec["rows"], spec["rows"]
            )
        pins = json.loads(Path(inputs).read_bytes())
        for key in ("dim_county_2022", "eavs", "opinions"):
            pin = pins[key]
            path = Path(pin["path"])
            read_verified_file_pin(path, expected_sha256=pin["sha256"], expected_byte_length=pin["bytes"])
            con.read_parquet(str(path)).create_view(key)
        # Standalone replay of the actual resolution recipe. Keep unrelated branches typed and empty.
        con.execute("""
          CREATE VIEW people AS SELECT '' AS person_id,'' AS status,'' AS audience WHERE false;
          CREATE VIEW organizations AS SELECT '' AS org_id,'' AS status,'' AS audience WHERE false;
          CREATE VIEW entity_lifecycle_events AS SELECT '' AS entity_id, '' AS related_entity_id,
            '' AS event_kind, DATE '2000-01-01' AS effective_on WHERE false;
          CREATE VIEW entity_redirects AS SELECT '' AS superseded_id,'' AS current_id WHERE false;
        """)
        yield con


def _code(db, code):
    result = db.execute("""
        SELECT gov_unit_id FROM government_unit_codes
        WHERE source_system='census_county_fips' AND source_identifier=?
    """, [code]).fetchall()
    assert len(result) == 1
    return result[0][0]


def _on(db, code, day):
    sql = (DATAMAP_ROOT / "answers/sql/entity_resolution.sql").read_text()
    # Preserve the recipe's parameter and resolve independently of its materialized snapshot.
    return db.execute(f"""
        SELECT status, current_entity_id, current_successor_entity_ids FROM ({sql})
        WHERE entity_id=$key
    """, {"key": _code(db, code), "as_of": date.fromisoformat(day)}).fetchone()


def test_government_successors_are_dated_and_renames_are_stable(public_units):
    db = public_units
    assert _on(db, "51515", "2013-06-30") == ("active", _code(db, "51515"), None)
    target = _code(db, "51019")
    assert _on(db, "51515", "2013-07-01") == ("merged", target, target)
    owner = _code(db, "46113")
    assert owner == _code(db, "46102")
    assert _on(db, "46113", "2015-04-30") == ("active", owner, None)
    assert _on(db, "46102", "2015-05-01") == ("active", owner, owner)
    before = _on(db, "02201", "2008-05-31")
    after = _on(db, "02201", "2008-06-01")
    assert before[:2] == after[:2] == ("split", None)
    assert set(before[2].split()) == {_code(db, "02130"), _code(db, "02198")}
    assert set(after[2].split()) == set(before[2].split()) | {_code(db, "02275")}
    assert db.execute("""
        SELECT COUNT(DISTINCT e.gov_unit_id), COUNT(DISTINCT successor_id), COUNT(*)
        FROM government_unit_events e JOIN entity_resolution r ON r.entity_id=e.gov_unit_id
        WHERE event_kind='planningRegion' AND e.gov_unit_id<>e.successor_id AND
          list_contains(string_split(r.current_successor_entity_ids,' '),e.successor_id)
    """).fetchone() == (8, 9, 19)


def test_eavs_keeps_unassigned_rows_and_all_county_units(public_units):
    db = public_units
    db.execute("""
        CREATE TEMP VIEW county_ids AS SELECT source_identifier, c.gov_unit_id, u.parent_gov_unit_id
        FROM government_unit_codes c JOIN government_units u USING(gov_unit_id)
        JOIN entity_resolution r ON r.entity_id=c.gov_unit_id AND r.current_entity_id=c.gov_unit_id
        WHERE c.source_system='census_county_fips' AND c.valid_through IS NULL
    """)
    assert db.execute("""
        SELECT count(*),count(distinct c.gov_unit_id),count(distinct parent_gov_unit_id)
        FROM dim_county_2022 d LEFT JOIN county_ids c ON c.source_identifier=d.county_fips_2022
    """).fetchone()[:2] == (3235, 3235)
    assert db.execute("""
        SELECT count(*),count(distinct eavs_row_id),count(county_fips_2022),count(gov_unit_id)
        FROM eavs e LEFT JOIN county_ids c ON c.source_identifier=e.county_fips_2022
    """).fetchone() == (64130, 64130, 63466, 63466)


def test_opinion_dates_and_jurisdiction_exclusions(public_units):
    db = public_units
    result = db.execute("""
        SELECT COUNT(DISTINCT o.cluster_id), COUNT(*), COUNT(DISTINCT c.gov_unit_id),
               COUNT(*) FILTER (c.gov_unit_id IS NOT NULL AND
                   (CAST(o.date_filed AS DATE)<c.valid_from OR CAST(o.date_filed AS DATE)>c.valid_through)),
               COUNT(*) FILTER (c.gov_unit_id IS NOT NULL AND
                    o.court_jurisdiction NOT IN ('S','SA','ST','TS','TT','TA')),
               COUNT(*) FILTER (c.gov_unit_id IS NULL AND
                    o.court_jurisdiction IN ('S','SA','ST','TS','TT','TA')),
               COUNT(c.gov_unit_id)
        FROM opinions o LEFT JOIN government_unit_codes c ON c.source_system='courtlistener_court'
          AND c.source_identifier=o.court_id
    """).fetchone()
    assert result == (9431, 9431, 125, 18, 0, 0, 6149)
