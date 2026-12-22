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


def _sam_manifest(tmp_path):
    """Build a minimal verified SAM history manifest suitable for `runner.run('sam', ...)`."""
    from spicyentities.history.inputs import RIGHTS

    raw = tmp_path / "sam_original.json"
    raw.write_text(
        json.dumps(
            {
                "totalRecords": 1,
                "entityData": [
                    {
                        "entityRegistration": {
                            "ueiSAM": "ABC123456789",
                            "publicDisplayFlag": "Y",
                            "legalBusinessName": "Acme Corp",
                            "registrationStatus": "Active",
                            "registrationDate": "2025-01-01",
                        },
                        "coreData": {},
                    }
                ],
            },
            indent=2,
        )
    )
    sha = digest(raw)
    item = {
        "group": "sam-raw",
        "source": "sam-entities",
        "family": "sam",
        "authority": RIGHTS["sam"],
        "role": "input",
        "status": "ready",
        "path": str(raw),
        "version": sha,
        "sha256": sha,
        "expected_sha256": sha,
        "bytes": raw.stat().st_size,
        "rows": None,
        "records": 1,
        "encoding": "raw",
        "source_sha256": sha,
        "capture": "2026-10-27T19:14:44+00:00",
    }
    manifest = tmp_path / "inputs.json"
    manifest.write_text(json.dumps({"format": "org-history-inputs@1", "files": [item]}))
    return manifest, digest(manifest)


def _civic_manifest(tmp_path):
    """Build a minimal verified civic history manifest suitable for `runner.run('civic', ...)`."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from spicyentities.history.inputs import RIGHTS

    table_path = tmp_path / "RL0" / "fec_committee_history.parquet"
    table_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "committee_id": "C00000001",
                    "cycle": 2024,
                    "name": "Example Civic Committee",
                    "street_1": "Suite 100",
                    "street_2": "Unit 1",
                    "city": "Denver",
                    "state": "CO",
                    "zip": "80202",
                    "connected_organization_name": "Example Workers Union",
                }
            ]
        ),
        table_path,
    )
    sha = digest(table_path)
    item = {
        "group": "RL0",
        "source": "fec_committee_history.parquet",
        "family": "civic",
        "authority": RIGHTS["civic"],
        "role": "input",
        "status": "ready",
        "path": str(table_path),
        "version": f"RL0/{sha}",
        "sha256": sha,
        "expected_sha256": sha,
        "bytes": table_path.stat().st_size,
        "rows": 1,
        "capture": "2025-01-01T00:00:00Z",
        "original_url": None,
    }
    manifest = tmp_path / "civic_inputs.json"
    manifest.write_text(json.dumps({"format": "org-history-inputs@1", "files": [item]}))
    return manifest, digest(manifest)


def test_scoped_fingerprint_ignores_unrelated_guards_edits(tmp_path, monkeypatch):
    """Unrelated guards.py changes (holds, disputed UEIs, lobbying rules) must not rotate history/sam."""
    from spicyentities import guards
    from spicyentities.history import runner

    manifest, pin = _sam_manifest(tmp_path)
    out = tmp_path / "out"
    receipt_path = runner.run("sam", manifest, pin, out)
    baseline = json.loads(receipt_path.read_text())

    assert "guards.py" not in baseline["reader"]
    assert "guards_contract_sha256" in baseline
    assert "selected_inputs_sha256" in baseline
    assert baseline["inputs_sha256"] == pin

    # Monkeypatch unrelated guards constants and helper code; fingerprint MUST stay identical.
    monkeypatch.setattr(guards, "WITNESS_REVISION_HOLDS", (*guards.WITNESS_REVISION_HOLDS, "deadbeef00001111"))
    monkeypatch.setattr(guards, "DISPUTED_HEARING_UEIS", (*guards.DISPUTED_HEARING_UEIS, "ZZZ999888777"))
    monkeypatch.setattr(guards, "LOBBYING_DISALLOWED_MERGE_BASES", (*guards.LOBBYING_DISALLOWED_MERGE_BASES, "extra"))
    monkeypatch.setattr(guards, "PERSON_PRIMARY_ROLES", (*guards.PERSON_PRIMARY_ROLES, "new_role"))
    monkeypatch.setattr(guards, "validate_lobbying_link_grade", lambda *a, **kw: None)

    receipt_after = runner.run("sam", manifest, pin, out)
    after = json.loads(receipt_after.read_text())
    assert receipt_after == receipt_path
    assert after["fingerprint"] == baseline["fingerprint"]
    assert after["guards_contract_sha256"] == baseline["guards_contract_sha256"]
    assert after["selected_inputs_sha256"] == baseline["selected_inputs_sha256"]


def test_scoped_fingerprint_rotates_on_shared_contract_or_family_system_pattern(tmp_path, monkeypatch):
    """Changing shared model vocab or a family's declared system_pattern rotates that family's fingerprint."""
    from spicyentities import guards
    from spicyentities.history import civic, retained_lobbying, runner, sam

    assert civic.GUARD_SYSTEMS == ("fec_committee", "lda_client", "lda_registrant")
    assert retained_lobbying.GUARD_SYSTEMS == ("lda_client", "lda_registrant")

    sam_manifest, sam_pin = _sam_manifest(tmp_path)
    civic_manifest, civic_pin = _civic_manifest(tmp_path)

    sam_base_path = runner.run("sam", sam_manifest, sam_pin, tmp_path / "out_base")
    civic_base_path = runner.run("civic", civic_manifest, civic_pin, tmp_path / "out_base")
    sam_base = json.loads(sam_base_path.read_text())
    civic_base = json.loads(civic_base_path.read_text())

    # 1. Mutating shared `guards.AUDIENCES` rotates BOTH sam and civic immediately.
    with monkeypatch.context() as mp:
        mp.setattr(guards, "AUDIENCES", (*guards.AUDIENCES, "restricted_preview"))
        sam_aud = json.loads(runner.run("sam", sam_manifest, sam_pin, tmp_path / "out_aud").read_text())
        assert sam_aud["fingerprint"] != sam_base["fingerprint"]
        assert sam_aud["guards_contract_sha256"] != sam_base["guards_contract_sha256"]

    # 2. Mutating shared `guards.RELATIONSHIP_TYPES` rotates fingerprint immediately.
    with monkeypatch.context() as mp:
        extended = dict(guards.RELATIONSHIP_TYPES)
        extended["synthetic_test_edge"] = (("sam",), ("sam",))
        mp.setattr(guards, "RELATIONSHIP_TYPES", extended)
        sam_rel = json.loads(runner.run("sam", sam_manifest, sam_pin, tmp_path / "out_rel").read_text())
        assert sam_rel["fingerprint"] != sam_base["fingerprint"]
        assert sam_rel["guards_contract_sha256"] != sam_base["guards_contract_sha256"]

    # 3. Mutating a civic system_pattern rotates `civic`, while leaving `sam` completely unchanged!
    orig_system_pattern = guards.system_pattern
    with monkeypatch.context() as mp:
        mp.setattr(
            guards,
            "system_pattern",
            lambda system: r"^C[0-9]{8,9}$" if system == "fec_committee" else orig_system_pattern(system),
        )
        civic_pat = json.loads(runner.run("civic", civic_manifest, civic_pin, tmp_path / "out_pat").read_text())
        sam_pat = json.loads(runner.run("sam", sam_manifest, sam_pin, tmp_path / "out_pat").read_text())
        assert civic_pat["fingerprint"] != civic_base["fingerprint"]
        assert civic_pat["guards_contract_sha256"] != civic_base["guards_contract_sha256"]
        assert sam_pat["fingerprint"] == sam_base["fingerprint"]
        assert sam_pat["guards_contract_sha256"] == sam_base["guards_contract_sha256"]

    # 4. Changing an unrelated system's pattern (not in civic.GUARD_SYSTEMS) leaves civic unchanged.
    with monkeypatch.context() as mp:
        mp.setattr(
            guards,
            "system_pattern",
            lambda system: r"^Q[0-9]+$" if system == "wikidata" else orig_system_pattern(system),
        )
        assert runner._guards_contract_digest("civic", civic) == civic_base["guards_contract_sha256"]
        assert runner._guards_contract_digest("sam", sam) == sam_base["guards_contract_sha256"]


def test_assemble_selections_rejects_stale_guards_contract_and_accepts_legacy_guards_py(tmp_path, monkeypatch):
    """`assemble.selections()` (via `runner.read_pinned`) rejects stale guards contracts while accepting legacy v67 receipts."""
    from spicyentities import guards
    from spicyentities.history import assemble, runner

    # Build a real civic partition receipt under current guards.
    civic_manifest, civic_pin = _civic_manifest(tmp_path)
    root = tmp_path / "history_root"
    civic_receipt_path = runner.run("civic", civic_manifest, civic_pin, root)
    civic_receipt = json.loads(civic_receipt_path.read_text())
    civic_fp = civic_receipt["fingerprint"]
    civic_sha = digest(civic_receipt_path)

    # Create stub receipts for the other 5 families so `assemble.selections()` reaches `civic` cleanly.
    def _make_pins(override_civic_fp=civic_fp, override_civic_sha=civic_sha):
        pins = {}
        for fam in runner.FAMILIES:
            if fam == "civic":
                pins[fam] = (override_civic_fp, override_civic_sha)
                continue
            fam_fp = f"{fam:a<64}"[:64]
            fam_fp = "".join("a" if c not in "0123456789abcdef" else c for c in fam_fp)
            fam_dir = root / fam / fam_fp
            fam_dir.mkdir(parents=True, exist_ok=True)
            # Reuse civic's verified parquet file for schema/row validity in stub families.
            part_entry = dict(civic_receipt["parts"][0], fingerprint=fam_fp)
            src_pq = civic_receipt_path.parent / part_entry["file"]
            (fam_dir / part_entry["file"]).write_bytes(src_pq.read_bytes())
            stub_receipt = {
                "format": runner.FORMAT,
                "inputs_sha256": civic_pin,
                "family": fam,
                "fingerprint": fam_fp,
                "reader": {"runner.py": digest(runner.__file__)},
                "guards_contract_sha256": runner._guards_contract_digest(fam, runner._family_module(fam)),
                "parts": [part_entry],
            }
            p_path = fam_dir / "parts.json"
            runner.commit_json(p_path, stub_receipt)
            pins[fam] = (fam_fp, digest(p_path))
        return pins

    pins = _make_pins()
    # 1. Under unchanged guards, `assemble.selections()` succeeds cleanly.
    selected = list(assemble.selections(root, pins, civic_pin))
    assert any(fam == "civic" for fam, _, _ in selected)

    # 2. Mutating `guards.AUDIENCES` causes `assemble.selections()` to fail closed.
    with monkeypatch.context() as mp:
        mp.setattr(guards, "AUDIENCES", (*guards.AUDIENCES, "restricted_preview"))
        with pytest.raises(ValueError, match="Guards contract changed for civic"):
            list(assemble.selections(root, pins, civic_pin))

    # 3. Mutating `guards.RELATIONSHIP_TYPES` causes `assemble.selections()` to fail closed.
    with monkeypatch.context() as mp:
        extended = dict(guards.RELATIONSHIP_TYPES)
        extended["synthetic_test_edge"] = (("sam",), ("sam",))
        mp.setattr(guards, "RELATIONSHIP_TYPES", extended)
        with pytest.raises(ValueError, match="Guards contract changed for civic"):
            list(assemble.selections(root, pins, civic_pin))

    # 4. Mutating civic's declared `system_pattern` causes `assemble.selections()` to fail closed.
    orig_pattern = guards.system_pattern
    with monkeypatch.context() as mp:
        mp.setattr(
            guards,
            "system_pattern",
            lambda s: r"^C[0-9]{8,9}$" if s == "fec_committee" else orig_pattern(s),
        )
        with pytest.raises(ValueError, match="Guards contract changed for civic"):
            list(assemble.selections(root, pins, civic_pin))

    # 5. Missing BOTH `guards_contract_sha256` and `"guards.py"` fails closed.
    forged_fp = "f" * 64
    forged_dir = root / "civic" / forged_fp
    forged_dir.mkdir(parents=True, exist_ok=True)
    forged_part = dict(civic_receipt["parts"][0], fingerprint=forged_fp)
    (forged_dir / forged_part["file"]).write_bytes((civic_receipt_path.parent / forged_part["file"]).read_bytes())
    forged_receipt = {
        "format": runner.FORMAT,
        "inputs_sha256": civic_pin,
        "family": "civic",
        "fingerprint": forged_fp,
        "reader": dict(civic_receipt["reader"]),
        "parts": [forged_part],
    }
    forged_path = forged_dir / "parts.json"
    runner.commit_json(forged_path, forged_receipt)
    with pytest.raises(ValueError, match="Missing guards contract digest for civic"):
        list(assemble.selections(root, _make_pins(forged_fp, digest(forged_path)), civic_pin))

    # 6. Legacy pre-v68 receipt carrying `"guards.py"` in `reader` (and no `guards_contract_sha256`) is still accepted!
    legacy_fp = "e" * 64
    legacy_dir = root / "civic" / legacy_fp
    legacy_dir.mkdir(parents=True, exist_ok=True)
    legacy_part = dict(civic_receipt["parts"][0], fingerprint=legacy_fp)
    (legacy_dir / legacy_part["file"]).write_bytes((civic_receipt_path.parent / legacy_part["file"]).read_bytes())
    legacy_receipt = {
        "format": runner.FORMAT,
        "inputs_sha256": civic_pin,
        "family": "civic",
        "fingerprint": legacy_fp,
        "reader": {**civic_receipt["reader"], "guards.py": digest(guards.__file__)},
        "parts": [legacy_part],
    }
    legacy_path = legacy_dir / "parts.json"
    runner.commit_json(legacy_path, legacy_receipt)
    legacy_selected = list(assemble.selections(root, _make_pins(legacy_fp, digest(legacy_path)), civic_pin))
    assert any(fam == "civic" for fam, _, _ in legacy_selected)
