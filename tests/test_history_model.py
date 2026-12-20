"""Read projected history through DuckDB. Only assertions reach Python."""

import duckdb
import pytest

from spicyentities.guards import relationship_key
from spicyentities.history.model import SCHEMA, history_sql
from spicyentities.names import normalize_name

_BASE = {
    "source": "'test'", "source_version": "1", "source_system": "'sam'", "source_id": "'001'",
    "record_id": "'a'", "kind": "'legal_name'", "role": "'registrant'",
    "locator": "'record#a'", "source_sha256": "repeat('a', 64)",
}
_RELATION = {
    "source": "'usaspending:recipient-profile'",
    "locator": "'usaspending:recipient_profile@sha256:' || repeat('b', 64) || '#abc'",
    "relationship_type": "'ultimate_parent'", "object_system": "'sam'", "object_id": "'x|y%'",
}


def query(*, tail="", **extra):
    fields = ", ".join(f'{v} AS "{k}"' for k, v in (_BASE | extra).items())
    return history_sql(f"SELECT {fields} {tail};")


def test_partition_schema_originals_and_partial_time(tmp_path):
    sql = query(value="'  CÁFÉ   東京!  '", raw_time="'2019'", precision="'year'",
                address_type="'mailing'", postal_code="'00317'", org_id="'ignore'",
                record_id="row_number() over (order by i)", tail="FROM range(10000) t(i)")
    path = tmp_path / "private.parquet"
    with duckdb.connect() as db:
        db.execute(f"COPY ({sql}) TO '{path}' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)")
        table = db.read_parquet(str(path))
        assert table.columns == list(SCHEMA)
        assert table.types == [duckdb.sqltype(t) for t in SCHEMA.values()]
        assert db.execute("""
            SELECT count(*), count(DISTINCT fact_id), bool_and(
                value = '  CÁFÉ   東京!  ' AND normalized_value = ? AND source_id = '001'
                AND audience = 'internal_evidence_only' AND postal_code = '00317'
                AND raw_time = '2019' AND "precision" = 'year'
                AND observed_on IS NULL AND observed_through IS NULL
                AND valid_from IS NULL AND valid_through IS NULL AND end_basis IS NULL
                AND field_path = kind AND episode_id IS NULL AND relationship_key IS NULL)
            FROM "table"
        """, [normalize_name("  CÁFÉ   東京!  ")]).fetchone() == (10000, 10000, True)


def test_occurrences_conflicts_and_versions():
    sql = query(source_version="v", field_path="f", element_id="e", source_path="p",
                value="val", locator="loc", tail="""FROM (VALUES
                    (1, 'x', 'a', 'b', 'reported', 'l1'),
                    (1, 'x', 'a', 'b', 'reported', 'l2'),
                    (1, 'x', 'a', 'b', 'conflict', 'l3'),
                    (1, 'x', 'a', 'c', 'reported', 'l1'),
                    (1, 'x', 'a|b', NULL, 'reported', 'l1'),
                    (1, 'y', 'a', 'b', 'reported', 'l1'),
                    (2, 'x', 'a', 'b', 'corrected', 'l1')
                ) t(v,f,e,p,val,loc)""")
    assert duckdb.sql(f"""SELECT count(*), count(DISTINCT record_key), count(DISTINCT fact_id),
        count(DISTINCT value) FROM ({sql})""").fetchone() == (7, 1, 5, 3)


def test_keys_replay_independently_of_row_order_and_projection():
    forward = query(record_id="i", value="'a'", tail="FROM range(10) t(i) ORDER BY i")
    reverse = query(record_id="i", value="'a'", tail="FROM range(10) t(i) ORDER BY i DESC")
    assert duckdb.sql(f"""SELECT count(*) FROM ({forward})
        JOIN ({reverse}) USING (record_id, record_key, fact_id, revision_id)""").fetchone() == (10,)


def test_multiple_participants_and_observation_range():
    sql = query(event_id="'split'", event_type="'split'", event_status="'proposed'",
                participant_role="part", observed_on="DATE '2024-01-01'",
                observed_through="'2024-12-31'", audience="'publishable'",
                tail="FROM (VALUES ('predecessor'), ('successor')) t(part)")
    assert duckdb.sql(f"""SELECT count(DISTINCT fact_id), count(DISTINCT event_id),
        bool_and(event_status = 'proposed' AND value IS NULL AND normalized_value IS NULL
                 AND observed_through = DATE '2024-12-31' AND valid_from IS NULL
                 AND audience = 'publishable') FROM ({sql})""").fetchone() == (2, 1, True)


def test_corrected_dates_do_not_rekey_periods_and_returns_do():
    sql = query(**_RELATION, episode_anchor="anchor", source_version="v", valid_from="d",
                tail="""FROM (VALUES ('first',1,'2020-01-01'), ('first',2,'2020-01-02'),
                          ('return',3,'2020-03-01')) t(anchor,v,d)""")
    expected = relationship_key("sam", "001", "ultimate_parent", "sam", "x|y%")
    assert duckdb.sql(f"""SELECT min(relationship_key), count(DISTINCT relationship_key),
        count(DISTINCT episode_id), count(DISTINCT revision_id), count(valid_through)
        FROM ({sql})""").fetchone() == (expected, 1, 2, 3, 0)


@pytest.mark.parametrize("extra", [
    {"source_id": "'  '"}, {"source_sha256": "repeat('g',64)"}, {"audience": "NULL"},
    {"audience": "'restricted'", "value": "'sensitive'"}, {"AUDIENCE": "'private'"},
    {"observed_on": "'2020-01'"}, {"valid_from": "'2020-02-30'"}, {"observed_on": "'infinity'"},
    {"valid_from": "'2020-02-02'", "valid_through": "'2020-02-01'"},
    {"observed_on": "'2020-02-02'", "observed_through": "'2020-02-01'"},
    {"event_id": "'e'"}, {"participant_role": "'survivor'"}, {"object_id": "'x'"},
    _RELATION | {"object_system": "'sec'"}, _RELATION | {"source": "'forbidden'"},
    _RELATION | {"source": "'seed:constructed'", "locator": "'seed:fec-receipts#xyz'"},
    _RELATION | {"source": "'seed:constructed'", "locator": "'seed:financial-disclosure#xyz'"},
])
def test_invalid_rows_refuse_even_for_counts(extra):
    with pytest.raises((duckdb.InvalidInputException, duckdb.ConversionException)):
        duckdb.sql(f"SELECT count(*) FROM ({query(**extra)})").fetchone()


@pytest.mark.parametrize("field", [*_BASE, "field_path", "event_id", "participant_role",
                                    "object_system", "object_id", "episode_anchor"])
def test_whitespace_only_keys_are_refused(field):
    args = _RELATION | {"event_id": "'merge'", "participant_role": "'survivor'"}
    args[field] = "chr(9) || chr(10) || chr(11) || chr(13) || chr(160)"
    with pytest.raises(duckdb.InvalidInputException):
        duckdb.sql(f"SELECT count(*) FROM ({query(**args)})").fetchone()


@pytest.mark.parametrize("value", ["'2024-01-01 12:00:00'", "'2024-01-01'"])
def test_capture_strings_require_explicit_offset(value):
    with pytest.raises(duckdb.InvalidInputException, match="explicit UTC offset"):
        duckdb.sql(f"SELECT count(*) FROM ({query(captured_at=value)})").fetchone()


@pytest.mark.parametrize("value", [
    "'2024-01-01T12:00:00Z'", "'2024-01-01 07:00:00-05:00'",
    "TIMESTAMP '2024-01-01 12:00:00'", "TIMESTAMPTZ '2024-01-01 07:00:00-05:00'",
])
def test_capture_instant_is_independent_of_session_timezone(value):
    sql = query(captured_at=value)
    with duckdb.connect() as db:
        for zone in ("UTC", "America/New_York"):
            db.execute(f"SET TimeZone='{zone}'")
            assert db.execute(f"""SELECT captured_at = TIMESTAMPTZ '2024-01-01 12:00:00Z'
                                  FROM ({sql})""").fetchone() == (True,)


def test_private_history_cannot_silently_fall_back_to_registry_events():
    import hashlib

    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicyentities.history.catalog import SOURCE, check_history_fallback, payload

    def receipts(*history):
        data = pa.table({
            "publisher_system": ["registry", *([SOURCE] * len(history))],
            "sha256": ["a" * 64, *history],
        })
        output = pa.BufferOutputStream()
        pq.write_table(data, output)
        return output.getvalue().to_pybytes()

    events = hashlib.sha256(payload(None, None)).hexdigest()
    check_history_fallback(receipts())  # Before history was introduced.
    check_history_fallback(receipts(events))
    for prior in (receipts("b" * 64), receipts(events, events), receipts(None)):
        with pytest.raises(ValueError, match="--history-manifest"):
            check_history_fallback(prior)
