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


def _history_receipts(*history):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicyentities.history.catalog import SOURCE

    data = pa.table({
        "publisher_system": ["registry", *([SOURCE] * len(history))],
        "sha256": ["a" * 64, *history],
    })
    output = pa.BufferOutputStream()
    pq.write_table(data, output)
    return output.getvalue().to_pybytes()


def test_private_history_cannot_silently_fall_back_to_registry_events():
    import hashlib

    from spicyentities.history.catalog import check_history_fallback, payload

    events = hashlib.sha256(payload(None, None)).hexdigest()
    check_history_fallback(_history_receipts())  # Before history was introduced.
    check_history_fallback(_history_receipts(events))
    for prior in (_history_receipts("b" * 64), _history_receipts(events, events), _history_receipts(None)):
        with pytest.raises(ValueError, match="--history-manifest"):
            check_history_fallback(prior)


def _history_snapshot(root, *, rows=2, stale_rules=False, second="same"):
    """Two groups, with no loose partitions or pre-aggregation index beside the prior catalog."""
    import hashlib

    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicyentities import label_hygiene
    from spicyentities.history import assemble, catalog, runner

    body = runner.packed({
        "format": runner.FORMAT, "coverage": "local_sources", "inputs_sha256": "e" * 64,
        "families": {k: {"fingerprint": "a" * 64, "sha256": "b" * 64} for k in runner.FAMILIES},
        "coverage_sha256": "c" * 64,
        "assembler_sha256": runner.digest(assemble.__file__),
        "label_hygiene_sha256": "f" * 64 if stale_rules else runner.digest(label_hygiene.__file__),
        "index": {"file": "index.parquet", "rows": rows, "sha256": "d" * 64},
    })
    sha = hashlib.sha256(body).hexdigest()
    source = root / "sources" / f"{catalog.SOURCE}-{sha[:12]}.json"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(body)
    path = root / "tables/linked/organization-history.parquet"
    path.parent.mkdir(parents=True)
    table = pa.table({"history_id": ["one", "two"], "source_sha256": [sha, sha if second == "same" else second]})
    pq.write_table(table, path, row_group_size=1)
    return source, sha, path, table.schema


def test_retain_index_keeps_the_exact_manifest_and_table_and_checks_the_copy(tmp_path):
    from spicyentities.history.catalog import retain_index
    from spicyentities.history.runner import digest

    source, sha, path, schema = _history_snapshot(tmp_path)
    org_digest = "1" * 64
    prior = retain_index(tmp_path, _history_receipts(sha), digest(path), org_identity_sha256=org_digest)
    assert prior.body == source.read_bytes()
    target = tmp_path / "new.parquet"
    assert prior.copy_to(target, schema, current_org_identity_sha256=org_digest) == 2
    assert target.read_bytes() == path.read_bytes()
    # Do not trust a file checked before the copy if the prior generation has changed since then.
    path.write_bytes(path.read_bytes() + b"changed")
    with pytest.raises(ValueError, match="Changed retained history table"):
        prior.copy_to(tmp_path / "changed.parquet", schema, current_org_identity_sha256=org_digest)


def test_retain_index_requires_one_receipt_for_the_unchanged_manifest(tmp_path):
    from spicyentities.history.catalog import retain_index
    from spicyentities.history.runner import digest

    source, sha, path, _ = _history_snapshot(tmp_path)
    org_digest = "1" * 64
    for receipts in (_history_receipts(), _history_receipts(sha, sha), _history_receipts(None)):
        with pytest.raises(ValueError, match="exactly one pinned history acquisition"):
            retain_index(tmp_path, receipts, digest(path), org_identity_sha256=org_digest)
    source.write_bytes(source.read_bytes() + b" ")
    with pytest.raises(ValueError, match="Changed history file"):
        retain_index(tmp_path, _history_receipts(sha), digest(path), org_identity_sha256=org_digest)


@pytest.mark.parametrize(("case", "reason"), [
    ("different rules", "current label rules"),
    ("wrong count", "schema or row count"),
    ("wrong schema", "schema or row count"),
    ("unbound", "rows do not match"),
    ("other manifest", "rows do not match"),
])
def test_retain_index_refuses_inconsistent_history_even_with_matching_file_digests(tmp_path, case, reason):
    from spicyentities.history.catalog import retain_index
    from spicyentities.history.runner import digest

    _, sha, path, schema = _history_snapshot(
        tmp_path, stale_rules=case == "different rules", rows=3 if case == "wrong count" else 2,
        second={"unbound": None, "other manifest": "f" * 64}.get(case, "same"),
    )
    if case == "wrong schema":
        schema = schema.remove(0)
    org_digest = "1" * 64
    with pytest.raises(ValueError, match=reason):
        prior = retain_index(tmp_path, _history_receipts(sha), digest(path), org_identity_sha256=org_digest)
        prior.copy_to(tmp_path / "new.parquet", schema, current_org_identity_sha256=org_digest)


def _write_org_identity_tables(
    root,
    *,
    identifiers: list[dict] | None = None,
    organizations: list[dict] | None = None,
    redirects: list[dict] | None = None,
    add_identifier_audience: bool = False,
):
    from datetime import date

    import pyarrow as pa
    import pyarrow.parquet as pq

    root.mkdir(parents=True, exist_ok=True)
    ei_rows = identifiers if identifiers is not None else [
        {
            "entity_kind": "organization", "org_id": "org:0000000000000001", "person_id": None,
            "source_system": "sam", "source_identifier": "UEI000000001", "is_primary": True,
            "valid_from": date(2020, 1, 1), "valid_through": None,
        },
        {
            "entity_kind": "organization", "org_id": "org:0000000000000001", "person_id": None,
            "source_system": "ein", "source_identifier": "123456789", "is_primary": False,
            "valid_from": None, "valid_through": None,
        },
        {
            "entity_kind": "person", "org_id": None, "person_id": "person:0000000000000001",
            "source_system": "bioguide", "source_identifier": "S000148", "is_primary": True,
            "valid_from": None, "valid_through": None,
        },
    ]
    ei_fields = [
        ("entity_kind", pa.string()), ("org_id", pa.string()), ("person_id", pa.string()),
        ("source_system", pa.string()), ("source_identifier", pa.string()), ("is_primary", pa.bool_()),
        ("valid_from", pa.date32()), ("valid_through", pa.date32()),
    ]
    if add_identifier_audience:
        ei_fields.append(("audience", pa.string()))
        ei_rows = [{**row, "audience": "publishable"} for row in ei_rows]

    org_rows = organizations if organizations is not None else [
        {
            "org_id": "org:0000000000000001", "canonical_name": "Alpha Corp", "org_kind": "corporation",
            "parent_org_id": None, "state": "DE", "country": "US", "status": "active", "audience": "publishable",
        },
        {
            "org_id": "org:0000000000000002", "canonical_name": "Old Alpha LLC", "org_kind": "corporation",
            "parent_org_id": None, "state": "DE", "country": "US", "status": "merged", "audience": "publishable",
        },
    ]
    org_schema = pa.schema([
        ("org_id", pa.string()), ("canonical_name", pa.string()), ("org_kind", pa.string()),
        ("parent_org_id", pa.string()), ("state", pa.string()), ("country", pa.string()),
        ("status", pa.string()), ("audience", pa.string()),
    ])

    red_rows = redirects if redirects is not None else [
        {
            "superseded_id": "org:0000000000000002", "entity_kind": "organization",
            "current_id": "org:0000000000000001", "reason": "merged", "since": date(2024, 6, 1),
        },
        {
            "superseded_id": "person:9999999999999999", "entity_kind": "person",
            "current_id": "person:0000000000000001", "reason": "merged", "since": date(2025, 1, 1),
        },
    ]
    red_schema = pa.schema([
        ("superseded_id", pa.string()), ("entity_kind", pa.string()), ("current_id", pa.string()),
        ("reason", pa.string()), ("since", pa.date32()),
    ])

    ei_path = root / "entity-identifiers.parquet"
    org_path = root / "organizations.parquet"
    red_path = root / "entity-redirects.parquet"
    pq.write_table(pa.Table.from_pylist(ei_rows, schema=pa.schema(ei_fields)), ei_path)
    pq.write_table(pa.Table.from_pylist(org_rows, schema=org_schema), org_path)
    pq.write_table(pa.Table.from_pylist(red_rows, schema=red_schema), red_path)
    return ei_path, org_path, red_path


def test_retain_index_allows_additive_unrelated_column_when_org_identities_unchanged(tmp_path):
    """Wave 2A adds an `audience` column to entity-identifiers: raw file SHA changes, projected org digest matches."""
    from datetime import date

    from spicyentities.history.catalog import org_identity_digest, retain_index
    from spicyentities.history.runner import digest

    source, sha, path, schema = _history_snapshot(tmp_path / "prior")
    ei_a, org_a, red_a = _write_org_identity_tables(tmp_path / "tables_a", add_identifier_audience=False)
    # Variant B adds `audience` column on entity-identifiers, reverses row order, changes EIN, person ID, person redirect,
    # and unrelated canonical_name — none of which alter projected org identities.
    ei_b, org_b, red_b = _write_org_identity_tables(
        tmp_path / "tables_b",
        identifiers=[
            {
                "entity_kind": "person", "org_id": None, "person_id": "person:0000000000000009",
                "source_system": "bioguide", "source_identifier": "B999999", "is_primary": True,
                "valid_from": None, "valid_through": None,
            },
            {
                "entity_kind": "organization", "org_id": "org:0000000000000001", "person_id": None,
                "source_system": "ein", "source_identifier": "999999999", "is_primary": False,
                "valid_from": None, "valid_through": None,
            },
            {
                "entity_kind": "organization", "org_id": "org:0000000000000001", "person_id": None,
                "source_system": "sam", "source_identifier": "UEI000000001", "is_primary": True,
                "valid_from": date(2020, 1, 1), "valid_through": None,
            },
        ],
        organizations=[
            {
                "org_id": "org:0000000000000002", "canonical_name": "Old Alpha Renamed", "org_kind": "corporation",
                "parent_org_id": None, "state": "NY", "country": "US", "status": "merged", "audience": "publishable",
            },
            {
                "org_id": "org:0000000000000001", "canonical_name": "Alpha Corporation", "org_kind": "corporation",
                "parent_org_id": None, "state": "DE", "country": "US", "status": "active", "audience": "publishable",
            },
        ],
        redirects=[
            {
                "superseded_id": "org:0000000000000002", "entity_kind": "organization",
                "current_id": "org:0000000000000001", "reason": "merged", "since": date(2024, 6, 1),
            },
            {
                "superseded_id": "person:8888888888888888", "entity_kind": "person",
                "current_id": "person:0000000000000009", "reason": "merged", "since": date(2026, 1, 1),
            },
        ],
        add_identifier_audience=True,
    )
    assert digest(ei_a) != digest(ei_b)  # raw Parquet bytes definitely changed
    prior_digest = org_identity_digest(ei_a.read_bytes(), org_a.read_bytes(), red_a.read_bytes())
    current_digest = org_identity_digest(ei_b, org_b, red_b)
    assert prior_digest == current_digest

    prior = retain_index(tmp_path / "prior", _history_receipts(sha), digest(path), org_identity_sha256=prior_digest)
    target = tmp_path / "carried.parquet"
    assert prior.copy_to(target, schema, current_org_identity_sha256=current_digest) == 2
    assert target.read_bytes() == path.read_bytes()


@pytest.mark.parametrize("mutation", [
    "changed_org_id",
    "changed_is_primary",
    "changed_valid_through",
    "changed_org_status",
    "changed_org_audience",
    "changed_org_redirect",
])
def test_retain_index_refuses_when_projected_org_identities_diverge(tmp_path, mutation):
    from datetime import date

    from spicyentities.history.catalog import org_identity_digest, retain_index
    from spicyentities.history.runner import digest

    _, sha, path, schema = _history_snapshot(tmp_path / "prior")
    ei_a, org_a, red_a = _write_org_identity_tables(tmp_path / "tables_a")
    prior_digest = org_identity_digest(ei_a, org_a, red_a)

    overrides: dict = {}
    if mutation == "changed_org_id":
        overrides["identifiers"] = [
            {
                "entity_kind": "organization", "org_id": "org:0000000000000099", "person_id": None,
                "source_system": "sam", "source_identifier": "UEI000000001", "is_primary": True,
                "valid_from": date(2020, 1, 1), "valid_through": None,
            },
        ]
    elif mutation == "changed_is_primary":
        overrides["identifiers"] = [
            {
                "entity_kind": "organization", "org_id": "org:0000000000000001", "person_id": None,
                "source_system": "sam", "source_identifier": "UEI000000001", "is_primary": False,
                "valid_from": date(2020, 1, 1), "valid_through": None,
            },
        ]
    elif mutation == "changed_valid_through":
        overrides["identifiers"] = [
            {
                "entity_kind": "organization", "org_id": "org:0000000000000001", "person_id": None,
                "source_system": "sam", "source_identifier": "UEI000000001", "is_primary": True,
                "valid_from": date(2020, 1, 1), "valid_through": date(2026, 1, 1),
            },
        ]
    elif mutation == "changed_org_status":
        overrides["organizations"] = [
            {
                "org_id": "org:0000000000000001", "canonical_name": "Alpha Corp", "org_kind": "corporation",
                "parent_org_id": None, "state": "DE", "country": "US", "status": "withdrawn", "audience": "publishable",
            },
            {
                "org_id": "org:0000000000000002", "canonical_name": "Old Alpha LLC", "org_kind": "corporation",
                "parent_org_id": None, "state": "DE", "country": "US", "status": "merged", "audience": "publishable",
            },
        ]
    elif mutation == "changed_org_audience":
        overrides["organizations"] = [
            {
                "org_id": "org:0000000000000001", "canonical_name": "Alpha Corp", "org_kind": "corporation",
                "parent_org_id": None, "state": "DE", "country": "US", "status": "active",
                "audience": "internal_evidence_only",
            },
            {
                "org_id": "org:0000000000000002", "canonical_name": "Old Alpha LLC", "org_kind": "corporation",
                "parent_org_id": None, "state": "DE", "country": "US", "status": "merged", "audience": "publishable",
            },
        ]
    elif mutation == "changed_org_redirect":
        overrides["redirects"] = [
            {
                "superseded_id": "org:0000000000000002", "entity_kind": "organization",
                "current_id": "org:0000000000000099", "reason": "merged", "since": date(2024, 6, 1),
            },
        ]

    ei_b, org_b, red_b = _write_org_identity_tables(tmp_path / "tables_b", **overrides)
    current_digest = org_identity_digest(ei_b, org_b, red_b)
    assert current_digest != prior_digest

    prior = retain_index(tmp_path / "prior", _history_receipts(sha), digest(path), org_identity_sha256=prior_digest)
    target = tmp_path / "refused.parquet"
    with pytest.raises(ValueError, match="Organization identities changed"):
        prior.copy_to(target, schema, current_org_identity_sha256=current_digest)
    assert not target.exists()


def test_retain_history_requires_the_accepted_release_lock(tmp_path):
    import json
    from types import SimpleNamespace

    from spicyentities.build import _accepted_history, build_seed_release
    from spicyentities.history.catalog import ALIAS, org_identity_digest
    from spicyentities.history.runner import digest

    prior = tmp_path / "data"
    prior.mkdir()
    (prior / "release-summary.json").write_text(json.dumps({"lockSha256": "a" * 64}))
    with pytest.raises(ValueError, match="lock differs from accepted release"):
        _accepted_history(tmp_path, object(), replacing=True, first_release=False, retain_history_lock="b" * 64)

    for other in ({"previous_output": None}, {"first_release": True}, {"fixture_only": True},
                  {"history_manifest": prior / "history.json"}, {"history_sha256": "c" * 64}):
        inputs = {"previous_output": tmp_path} | other
        with pytest.raises(ValueError, match="Retaining history requires"):
            build_seed_release(tmp_path / "output", retain_history_lock="a" * 64, **inputs)

    # Verify _accepted_history checks lock-pinned org tables and computes prior org_identity_sha256
    accepted = tmp_path / "accepted"
    data_dir = accepted / "data"
    _, hist_sha, hist_path, _ = _history_snapshot(data_dir)
    ei_p, org_p, red_p = _write_org_identity_tables(data_dir / "tables/linked")
    judg_p = data_dir / "tables/linked/entity-judgements.parquet"
    judg_p.write_bytes(b"judgements-bytes")
    acq_p = data_dir / "tables/original/acquisitions.parquet"
    acq_p.parent.mkdir(parents=True, exist_ok=True)
    acq_p.write_bytes(_history_receipts(hist_sha))
    (data_dir / "release-summary.json").write_text(json.dumps({"lockSha256": "a" * 64}))

    versions = [
        {"id": "v-judg", "dataset": "linked/entity-judgements", "reference": {"value": {"location": judg_p.as_uri(), "sha256": digest(judg_p)}}},
        {"id": "v-acq", "dataset": "original/acquisitions", "reference": {"value": {"location": acq_p.as_uri(), "sha256": digest(acq_p)}}},
        {"id": "v-hist", "dataset": ALIAS, "reference": {"value": {"location": hist_path.as_uri(), "sha256": digest(hist_path)}}},
        {"id": "v-ei", "dataset": "linked/entity-identifiers", "reference": {"value": {"location": ei_p.as_uri(), "sha256": digest(ei_p)}}},
        {"id": "v-org", "dataset": "linked/organizations", "reference": {"value": {"location": org_p.as_uri(), "sha256": digest(org_p)}}},
        {"id": "v-red", "dataset": "linked/entity-redirects", "reference": {"value": {"location": red_p.as_uri(), "sha256": digest(red_p)}}},
    ]
    fake_backend = SimpleNamespace(
        export_frozen_catalog_release=lambda cat_dir, expected_lock_sha256, audience: SimpleNamespace(
            catalog={"versions": versions}
        )
    )
    res = _accepted_history(accepted, fake_backend, replacing=True, first_release=False, retain_history_lock="a" * 64)
    assert res.retained_history is not None
    assert res.retained_history.org_identity_sha256 == org_identity_digest(ei_p, org_p, red_p)

    # Tampering with prior linked/entity-identifiers.parquet refuses via lock SHA check
    ei_p.write_bytes(ei_p.read_bytes() + b"tamper")
    with pytest.raises(ValueError, match="differ from the digest its lock pins"):
        _accepted_history(accepted, fake_backend, replacing=True, first_release=False, retain_history_lock="a" * 64)
