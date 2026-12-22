import gzip
import hashlib
import json

import pytest

from spicyentities.history import retained_lobbying as reader

UUID = "12345678-1234-1234-1234-123456789abc"
FILING = dict(
    filing_uuid=UUID,
    url=reader.ROUTE + UUID + "/",
    dt_posted="2025-04-08T23:45:00-04:00",
    client=dict(id="17", name="Maple Association", state="NM"),
    registrant=dict(id="12", name="Cedar LLC", address_1="Suite B"),
    registrant_address_1="Home",
    posted_by_name="Private",
    affiliated_organizations=[dict(name="Private"), dict(name="Pine Foundation", city="A")],
)


def _page(item):
    return json.dumps(dict(results=[item])).encode()


def test_masks_and_native_route(tmp_path):
    denied = {}
    with reader._connect(tmp_path) as db:
        assert (
            reader._batch(
                db,
                {"a": _page(FILING), "b": _page(dict(FILING, url="bad")), "c": b'{"event":"credentials"}'},
                denied,
            )
            == 1
        )
        assert denied == {"b": "wrong_native_route_or_uuid", "c": "acquisition_log"}
        sql = " UNION ALL ".join(reader._role(role) for role in ("client", "affiliate", "registrant"))
        rows = db.execute(sql).fetchall()
        assert len(rows) == 3 and "Private" not in repr(rows) and "Home" not in repr(rows)
        assert UUID + "/1" in repr(rows) and "2025, 4, 9" in repr(rows)
        assert "Suite B" in repr(db.execute(reader._role("registrant", True)).fetchall())


def test_digest(tmp_path):
    body = _page(FILING)
    sha = hashlib.sha256(body).hexdigest()
    path = tmp_path / f"objects/sha256/{sha[:2]}/{sha}.gz"
    path.parent.mkdir(parents=True)

    def write(content):
        data = gzip.compress(content)
        path.write_bytes(data)
        return dict(
            object=str(path.relative_to(tmp_path)),
            encoding="gzip",
            source_sha256=sha,
            bytes=len(data),
            sha256=hashlib.sha256(data).hexdigest(),
        )

    row = write(body)
    assert reader._body(tmp_path, row) == body
    with pytest.raises(ValueError, match="stored"):
        reader._body(tmp_path, dict(row, sha256="0" * 64))
    with pytest.raises(ValueError, match="decoded"):
        reader._body(tmp_path, write(b"other"))


def test_distinct_reports(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    raw = tmp_path / "raw"
    # The verified raw bytes are shared across two witnesses of one observation.
    data = json.dumps(dict(results=[FILING, FILING])).encode()
    sha = hashlib.sha256(data).hexdigest()
    path = raw / f"objects/sha256/{sha[:2]}/{sha}"
    path.parent.mkdir(parents=True)
    path.write_bytes(data)
    objects = {
        sha: dict(
            bytes=len(data),
            object=str(path.relative_to(raw)),
            source_sha256=sha,
            sha256=sha,
            encoding="raw",
        )
    }
    with reader._connect(tmp_path) as db:
        counts, denied = reader.Counter(), {}
        reader._scan(db, raw, objects, tmp_path, counts, denied)
        assert counts["filings"] == 2
        baseline = tmp_path / "baseline.parquet"
        pq.write_table(
            pa.Table.from_pylist(
                [
                    dict(
                        source="lobbying_filings",
                        role="client",
                        record_id=UUID,
                        source_id="17",
                        kind="name",
                        audience="internal_evidence_only",
                        value="Maple Association",
                        **dict.fromkeys(reader.ADDRESS.split(","), None),
                    ),
                    dict(
                        source="lobbying_registrants",
                        role="registrant",
                        record_id="12",
                        source_id="12",
                        kind="name",
                        audience="internal_evidence_only",
                        value="Cedar LLC",
                        **dict.fromkeys(reader.ADDRESS.split(","), None),
                    ),
                ]
            ),
            baseline,
        )
        stats = reader._compare(db, tmp_path, [str(baseline)], counts)
        assert stats["lobbying_filings/client"]["incremental"] == 0
        assert stats["lobbying_registrants/registrant"]["incremental"] == 1
        output = reader._write(db, objects, tmp_path / "output.parquet")
        assert output["rows"] == 4
        rows = pq.read_table(tmp_path / "output.parquet").to_pylist()
        assert "Private" not in repr(rows)
        assert stats["lobbying_registrants/registrant"]["address_only"] == 1
        assert [r["value"] for r in rows if r["kind"] == "address"] == [None]
        assert any("/affiliated_organizations/1" in r["locator"] for r in rows)
        assert all(r["source_sha256"] == sha and r["audience"] == "internal_evidence_only" for r in rows)


def test_oversize_still_requires_authorized_receipt():
    sha = "1" * 64
    content = dict(raw_sha256=sha, outcome="not-read", scope={"reason": "byte-limit"})
    mapping = dict(
        dataset_id=reader.FAMILY,
        mapping_status="mapped",
        field_conflicts={},
        role="evidence",
        http_status=None,
        response_complete=None,
        source_file_complete=None,
        content_metadata=content,
    )
    assert reader._permission(dict(mapping=mapping), sha) is None
    for change in (
        dict(role="log"),
        dict(dataset_id="other"),
        dict(response_complete=False),
        dict(http_status=403),
        dict(field_conflicts={"source": "ambiguous"}),
    ):
        assert reader._permission(dict(mapping=dict(mapping, **change)), sha) == "unapproved_receipt"
    assert reader._permission(dict(mapping=mapping, source_url="https://other/"), sha) == "other_route"
    content["scope"]["reason"] = "restricted"
    assert reader._permission(dict(mapping=mapping), sha) == "unconfirmed_content_not-read"


def test_foreign_entities_are_held_without_promoting_names_or_amounts(tmp_path):
    import pyarrow.parquet as pq
    from spicyentities.history import assemble

    raw = tmp_path / "raw"
    filing = dict(
        FILING,
        foreign_entities=[
            dict(
                name="BANCO SANTANDER, S.A.",
                contribution=999999,
                ownership_percentage=100,
                address="Avda de Cantabria s/n 28660 Boadilla del Mont",
                city="Madrid",
                state=None,
                country="ES",
            ),
            dict(
                name="Jane Doe",
                contribution=100,
                ownership_percentage=50,
                address="PO Box 123",
                city="London",
                state=None,
                country="GB",
            ),
        ],
    )
    data = json.dumps(dict(results=[filing])).encode()
    sha = hashlib.sha256(data).hexdigest()
    path = raw / f"objects/sha256/{sha[:2]}/{sha}"
    path.parent.mkdir(parents=True)
    path.write_bytes(data)
    objects = {
        sha: dict(bytes=len(data), object=str(path.relative_to(raw)), source_sha256=sha, sha256=sha, encoding="raw")
    }
    with reader._connect(tmp_path) as db:
        counts, denied = reader.Counter(), {}
        reader._scan(db, raw, objects, tmp_path, counts, denied)
        assert counts["foreign_entity_occurrences"] == 2
        baseline = tmp_path / "baseline.parquet"
        import pyarrow as pa
        pq.write_table(
            pa.Table.from_pylist(
                [dict(source="lobbying_filings", role="client", record_id=UUID, source_id="17", kind="name",
                      audience="internal_evidence_only", value="Maple Association",
                      **dict.fromkeys(reader.ADDRESS.split(","), None))]
            ),
            baseline,
        )
        stats = reader._compare(db, tmp_path, [str(baseline)], counts)
        assert stats["lobbying_foreign_entities/foreign_entity"]["held_unclassified_foreign_parties"] == 2
        out_pq = tmp_path / "output.parquet"
        reader._write(db, objects, out_pq)
        rows = pq.read_table(out_pq).to_pylist()
        fe_rows = sorted(
            (r for r in rows if r["source"] == "lobbying_foreign_entities"),
            key=lambda r: r["locator"],
        )
        assert len(fe_rows) == 2
        fe, fe_person = fe_rows
        assert fe["kind"] == "held_unclassified_foreign_party"
        assert fe["value"] is None
        assert fe["scope"] == "held_foreign_entity_mention"
        assert fe["locator"].endswith("#/results/0/foreign_entities/0")
        assert fe["audience"] == "internal_evidence_only"
        # Non-organization foreign party keeps its held marker while masking PO Box, city, and country.
        assert fe_person["locator"].endswith("#/results/0/foreign_entities/1")
        assert fe_person["kind"] == "held_unclassified_foreign_party"
        assert all(fe_person[col] is None for col in reader.ADDRESS.split(","))
        assert "999999" not in repr(rows) and "BANCO SANTANDER" not in repr(rows) and "Jane Doe" not in repr(rows)
        assemble.install_alias_guard(db)
        db.execute("CREATE TEMP TABLE reuse(source_id VARCHAR PRIMARY KEY)")
        db.execute("CREATE TEMP TABLE owners(source_system VARCHAR, source_id VARCHAR, org_id VARCHAR, valid_from DATE, valid_through DATE)")
        db.execute(f"CREATE TEMP VIEW facts AS SELECT * FROM read_parquet('{out_pq}')")
        bases = {r[0]: r[1] for r in db.execute(f"SELECT kind, basis FROM ({assemble.association_sql()})").fetchall()}
        assert bases["held_unclassified_foreign_party"] == "held"
