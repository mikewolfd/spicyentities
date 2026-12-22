"""ss-tvpa. One displayed code per person, all codes in the identifier index."""

from datetime import date

import duckdb

from spicyentities.paths import REPO_ROOT


def test_icpsr_crosswalk_is_text_dated_and_additive():
    con = duckdb.connect()
    con.execute("""
        CREATE TABLE people AS SELECT 'p' AS person_id, 'Test' AS canonical_name,
          'legislator' AS primary_role, 1900 AS birth_year, 'active' AS status, 'publishable' AS audience;
        CREATE TABLE entity_identifiers AS SELECT 'person' AS entity_kind, 'p' AS person_id,
          'icpsr' AS source_system, 'publishable' AS audience, * FROM (VALUES
             ('1234', DATE '2020-01-01', DATE '2020-12-31'),
             ('3456', DATE '2020-12-31', NULL),
             ('999', DATE '2021-01-01', NULL)
          ) t(source_identifier, valid_from, valid_through);
        CREATE TABLE projected_relationships AS SELECT 'e' AS relationship_key, 'person' AS subject_kind,
          'p' AS subject_entity_id, 'organization' AS object_kind, 'o' AS object_entity_id,
          'publishable' AS audience, DATE '2020-12-31' AS as_of;
    """)
    sql = (REPO_ROOT / "datamap/answers/sql/person_crosswalk.sql").read_text()
    for when, code, count, codes in [
        (date(2019, 1, 1), None, 0, None),
        (date(2020, 12, 31), "1234", 2, ["1234", "3456"]),
        (date(2021, 1, 1), "3456", 2, ["3456", "999"]),
    ]:
        result = con.execute(sql, {"as_of": when})
        cols = [d[0] for d in result.description]
        assert cols[-4:] == ["icpsr_id", "fec_candidate_ids", "has_multiple_fec_candidates", "icpsr_ids"]
        row = result.fetchone()
        assert row[-6:] == (count, 1 if when == date(2020, 12, 31) else None, code, None, False, codes)
