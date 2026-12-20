"""Local input custody and refusal behavior. No real source or ledger required."""

import gzip
import hashlib
import json
import sqlite3
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.history import inputs


def table(path, records):
    pq.write_table(pa.table({"id": pa.array(records, type=pa.string())}), path)
    return inputs.digest(path)


def test_changed_source_same_size_changed_control_and_bad_manifest(tmp_path):
    inv = inputs.Inventory()
    control = tmp_path / "control.json"
    control.write_text("{}")
    inv.control(control)
    path = tmp_path / "capture"
    path.write_bytes(b"abc")
    pin = inputs.digest(path)
    inv.add("sam-raw", "sam-entities", path, pin, "first", control)
    manifest = tmp_path / "manifest.json"
    sha = inputs.write(inv, tmp_path)
    assert inputs.verify(manifest, sha)[0]["version"] == "first"
    with pytest.raises(ValueError, match="changed input manifest"):
        inputs.verify(manifest, "0" * 64)
    path.write_bytes(b"def")
    with pytest.raises(ValueError, match="changed input "):
        inputs.verify(manifest, sha)
    path.write_bytes(b"abc")
    control.write_text("[]")
    with pytest.raises(ValueError, match="changed control"):
        inputs.verify(manifest, sha)


def test_collision_quarantines_both_copies_and_preserves_correction(tmp_path):
    inv = inputs.Inventory()
    source = "sam-entities"
    for key, version, data in [("a", "1", "a"), ("b", "1", "b"), ("c", "2", "c"), ("d", "3", "c")]:
        p = tmp_path / f"{key}.parquet"
        inv.add("bridge", source, p, table(p, [data]), version, key)
    rows = inv.finish()["files"]
    assert [r["status"] for r in rows] == ["collision", "collision", "ready", "duplicate"]
    assert rows[3]["duplicate_of"] == rows[2]["path"]
    assert rows[0]["version"] != rows[2]["version"]


def test_empty_missing_inaccessible_and_pin_mismatch_are_distinct(tmp_path):
    inv = inputs.Inventory()
    p = tmp_path / "empty.parquet"
    sha = table(p, [])
    for path, pin in [(p, sha), (tmp_path / "missing", sha), (tmp_path, sha), (p, "1" * 64)]:
        inv.add("bridge", "sam-entities", path, pin, "v", "member")
    inv.add("bridge", "sam-entities", p, sha, "x", "member", rows=1)
    assert [r["status"] for r in inv.finish()["files"]] == [
        "valid-empty",
        "missing",
        "inaccessible",
        "mismatch",
        "mismatch",
    ]


def test_compressed_sam_verifies_physical_and_decoded_digest(tmp_path):
    p = tmp_path / "original.gz"
    p.write_bytes(gzip.compress(b'{"records":[]}'))
    decoded = hashlib.sha256(b'{"records":[]}').hexdigest()
    assert inputs.decoded_digest(p, "gzip") == decoded != inputs.digest(p)
    inv = inputs.Inventory()
    inv.add(
        "sam-raw",
        "sam-entities",
        p,
        inputs.digest(p),
        "v",
        "receipt",
        encoding="gzip",
        source_sha256="0" * 64,
    )
    sha = inputs.write(inv, tmp_path)
    with pytest.raises(ValueError, match="changed decoded source"):
        inputs.verify(tmp_path / "manifest.json", sha)


@pytest.mark.parametrize(
    "group,source",
    [
        ("bridge", "fec-contributors"),
        ("RL0", "lobbying_activity_lobbyists.parquet"),
        ("ACQ-RL4", "REPORTINGOWNER.tsv"),
        ("reviewed", "linked/people"),
        ("bridge", "comments"),
        ("unknown", "sam-entities"),
    ],
)
def test_no_implicit_source_authority(group, source, tmp_path):
    with pytest.raises(ValueError, match="authority"):
        inputs.Inventory().add(group, source, tmp_path / "data", "0" * 64, "v", "pin")


def test_paths_must_be_fresh_and_outside_shared_state(tmp_path):
    base = tmp_path / "artifacts/org-history-demo/evidence"
    base.mkdir(parents=True)
    (base / "inputs-link").symlink_to(tmp_path)
    for p in [
        base / "inputs-link",
        tmp_path / "ledger/inputs",
        tmp_path / "artifacts/spicyentities-ledger/evidence/inputs",
    ]:
        with pytest.raises(ValueError):
            inputs.private_dir(p, tmp_path)
    out = inputs.private_dir(base / "inputs", tmp_path)
    with pytest.raises(FileExistsError):
        inputs.private_dir(out, tmp_path)


def test_sidecars_validate_receipts_and_preserve_refusals(tmp_path):
    payload = b'{"results":[]}'
    sha = hashlib.sha256(payload).hexdigest()
    obj = Path("objects/sha256") / sha[:2] / sha
    (tmp_path / obj).parent.mkdir(parents=True)
    (tmp_path / obj).write_bytes(payload)
    item = {
        "family": "lobbying_filings",
        "sha256": sha,
        "object": str(obj),
        "bytes": len(payload),
        "role": "source-body",
        "source_url": "https://lda.gov/api/v1/filings/",
        "response_complete": True,
    }
    blob = json.dumps(dict(files=[dict(item, http_status=200), dict(item, http_status=403)])).encode()
    key = hashlib.sha256(blob).hexdigest()
    receipt = tmp_path / "acquisitions/sha256" / key[:2] / key
    receipt.parent.mkdir(parents=True)
    receipt.write_bytes(blob)
    data = inputs.collect_sidecars(tmp_path)
    inv = inputs.Inventory()
    inputs.raw_receipts(inv, tmp_path, data)
    assert [(r["role"], r["status"]) for r in inv.files] == [("input", "ready"), ("original", "refused")]
    data["rows"][0][1]["source_url"] = "https://example.invalid/"
    with pytest.raises(ValueError, match="untrusted raw"):
        inputs.raw_receipts(inv, tmp_path, data)
    receipt.write_bytes(b"{}")
    with pytest.raises(ValueError, match="changed receipt"):
        inputs.collect_sidecars(tmp_path)


def test_central_inventory_preserves_prior_state_and_stored_hash(tmp_path):
    path = tmp_path / "index.sqlite"
    (tmp_path / "body").write_bytes(b"z")
    sha = inputs.digest(tmp_path / "body")
    with sqlite3.connect(path) as db:
        db.executescript("""
        CREATE TABLE files(id,collection_id,status,sha256);
        CREATE TABLE raw_objects(sha256,object,encoding,stored_bytes,stored_sha256);
        INSERT INTO files VALUES ('a','family:sam-entities','held','v'),
          ('b','family:sam-entities','refused-source',null);
        """)
        db.execute("insert into raw_objects values(?,?,?,?,?)", ("v", "body", "raw", 1, sha))
    output = tmp_path / "objects.jsonl"
    inputs.collect_index(path, tmp_path, output)
    assert [r["status"] for r in map(json.loads, output.read_text().splitlines())] == [
        "verified",
        "refused-source",
    ]
    (tmp_path / "body").write_bytes(b"q")
    counts = inputs.collect_index(path, tmp_path, tmp_path / "again.jsonl")
    assert counts["family:sam-entities"] == {"mismatch": 1, "refused-source": 1}


def test_historical_snapshots_retain_old_payloads_and_refuse_drift(tmp_path):
    source = tmp_path / "sam_entities.parquet"
    path = (
        tmp_path
        / "corpora/non-spicyregs/output/organization/historical-dataset-audit-20261030/file-dispositions.json"
    )
    path.parent.mkdir(parents=True)
    entry = dict(
        name=source.name,
        corpus_path=str(source),
        sha256=table(source, ["1"]),
        rows=1,
        logical_bytes=source.stat().st_size,
        disposition="retain-historical-payload",
        id="17",
        historical_run="earlier",
    )
    path.write_text(json.dumps([entry]))
    inv = inputs.Inventory()
    inputs.historical_snapshots(inv, tmp_path)
    assert inv.files[-1]["status"] == "ready"
    table(source, ["2"])
    revised = inputs.Inventory()
    inputs.historical_snapshots(revised, tmp_path)
    assert revised.files[-1]["status"] == "mismatch"
