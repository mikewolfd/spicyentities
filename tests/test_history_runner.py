"""Refuse stale or ambiguous private organization history."""
import json
import pytest

from spicyentities.history.runner import connect, digest, inputs, materialize, verify_files, verify_part


@pytest.fixture
def con(tmp_path):
    with connect(tmp_path / "scratch") as db:
        db.execute("create temp table approved_hashes as select repeat('a',64) as sha")
        yield db


def example(day="2026-04-01"):
    return f"""select 'test' as source, 'r1' as source_version,
       'sam' as source_system, 'A' as source_id, '1' as record_id,
       'name' as kind, 'registration' as role, 'file#1' as locator,
       repeat('a',64) as source_sha256, 'Bank A' as value, date '{day}' as observed_on"""


def test_checkpoint_and_integrity(tmp_path, con):
    row = materialize(con, tmp_path, "day", example(), {}, "id")
    assert row["rows"] == row["dated_observations"] == 1
    assert row["effective_bounds"] == 0
    assert materialize(con, tmp_path, "day", example(), {}, "id") == row
    with pytest.raises(ValueError, match="generation"):
        materialize(con, tmp_path, "day", example(), {}, "changed")
    verify_part(tmp_path, row).write_bytes(b"bad")
    with pytest.raises(ValueError, match="Changed partition"):
        materialize(con, tmp_path, "day", example(), {}, "id")


@pytest.mark.parametrize("sql", [example() + " UNION ALL " + example("2026-04-02"),
                                 example().replace("repeat('a'", "repeat('b'"),
                                 example() + ", 'publishable' AS audience"])
def test_conflicting_or_disallowed_output(tmp_path, con, sql):
    with pytest.raises(ValueError, match="Rejected"):
        materialize(con, tmp_path, "bad", sql, {}, "id")
    assert not (tmp_path / "bad.json").exists()


def test_input_binding(tmp_path):
    source = tmp_path / "input"
    source.write_text("a")
    info = dict(path=str(source), bytes=1, sha256=digest(source), status="ready", role="input")
    manifest = tmp_path / "inputs.json"
    manifest.write_text(json.dumps({"format": "org-history-inputs@1", "files": [info, {**info, "status":"missing"}]}))
    admitted = inputs(manifest, digest(manifest))
    assert admitted == [info]
    verify_files(admitted)
    source.write_text("b")
    with pytest.raises(ValueError, match="Unverified"):
        verify_files(admitted)
    with pytest.raises(ValueError, match="Changed history"):
        inputs(manifest, "0"*64)
