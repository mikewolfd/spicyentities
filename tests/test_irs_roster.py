"""ss-c56x: the pinned IRS exempt organization roster, its refusals and the example-only guard."""

from __future__ import annotations

import json
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from spicyentities import build, bundles, irs_roster
from spicyentities._seed_data import _seed_source_payloads
from spicyentities.bundles import Pins
from spicyentities.irs_roster import ALIAS, ORGANIZATIONS, REGION_FILES, RosterError, load_roster, verify_release, write_pin
from tests._roster import RECORDS, write_generation

EXAMPLES = [dict(row) for row in _seed_source_payloads()["irs_eo"][1]]


def pinned(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **kwargs: Any) -> Path:
    """Pin a synthetic snapshot and point the loader at it."""
    selection = write_generation(tmp_path / "generation", **kwargs)
    monkeypatch.setenv(irs_roster.ROOT_ENV, str(tmp_path / "generation"))
    return write_pin(selection, tmp_path / "irs-eo-bmf.pin.json")


def test_pinned_snapshot_loads_every_region_with_locator_and_snapshot_date(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    roster = load_roster(pinned(tmp_path, monkeypatch))
    rows = {row["ein"]: row for row in roster.table.to_pylist()}
    assert list(rows) == sorted(record[0] for record in RECORDS)
    first = rows["010000001"]
    assert (first["organization_name"], first["ruling_year"], first["state"]) == ("FIRST COLLEGE", 1967, "ME")
    assert first["source_locator"] == "https://www.irs.gov/pub/irs-soi/eo1.csv#L2"
    assert first["snapshot_date"].isoformat() == roster.pin["snapshotDate"] == "2026-12-08"
    # The IRS prints 000000 for no ruling date and 0000 for no group ruling; neither becomes a value.
    assert rows["030000001"]["ruling_year"] is None and rows["030000001"]["group_exemption_number"] is None
    # Two lodges under one group ruling share a name and stay two EINs.
    assert {rows[ein]["group_exemption_number"] for ein in ("010000002", "020000001")} == {"0188"}
    assert rows["040000001"]["state"] is None
    assert {name: entry["records"] for name, entry in roster.pin["regions"].items()} == {"eo1": 2, "eo2": 1, "eo3": 1, "eo4": 1}
    assert "eo4 1" in roster.scope and set(roster.originals) == {ORGANIZATIONS, REGION_FILES}


def test_rows_keep_the_example_and_refuse_an_example_ein_in_the_real_roster(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    roster = load_roster(pinned(tmp_path, monkeypatch))
    rows = roster.rows(EXAMPLES, "f" * 64)
    assert list(rows) == EXAMPLES and rows.bulk.num_rows == len(RECORDS) and rows.sources == {"f" * 64}
    assert set(rows.bulk["source_sha256"].to_pylist()) == {"f" * 64}
    with pytest.raises(RosterError, match="constructed example EIN"):
        roster.rows([{**EXAMPLES[0], "ein": RECORDS[0][0]}], "f" * 64)


def test_missing_pin_refuses_as_an_example_only_import(tmp_path: Path) -> None:
    with pytest.raises(RosterError, match="refuses an example-only import"):
        load_roster(tmp_path / "absent.pin.json")


def _drop_region_rows(root: Path) -> None:
    path = root / "irs_eo_bmf.parquet"
    table = pq.read_table(path)
    pq.write_table(table.filter(pc.not_equal(table["source_region"], "eo4")), path)


def _repeat_ein(root: Path) -> None:
    path = root / "irs_eo_bmf.parquet"
    table = pq.read_table(path)
    pq.write_table(table.set_column(0, "ein", pa.array(["010000001"] * table.num_rows)), path)


@pytest.mark.parametrize(
    ("generation", "message"),
    [
        ({"inventory_regions": ("eo1", "eo2", "eo3")}, "pinned regions"),  # a region missing from the inventory
        ({"records": [record for record in RECORDS if record[2] != "eo2"]}, "eo2 holds 0 of 0"),  # an empty region
        ({"declared": 4}, "without a reviewed allowlisted exception"),  # fewer declared than read, unexplained
        # An arbitrary explanation string is NOT enough: mismatches must match a reviewed allowlisted entry.
        ({"declared": 4, "determination": "Publisher count typo, reviewed."}, "without a reviewed allowlisted exception"),
        ({"records": [*RECORDS, ("12345678", "SHORT EIN", "eo3", "AZ", "200001", "0000", "3")]}, "malformed record"),
    ],
)
def test_incomplete_or_unreconciled_snapshot_cannot_be_pinned(tmp_path: Path, generation: dict[str, Any], message: str) -> None:
    selection = write_generation(tmp_path / "generation", **generation)
    with pytest.raises(RosterError, match=message):
        write_pin(selection, tmp_path / "irs-eo-bmf.pin.json")
    assert not (tmp_path / "irs-eo-bmf.pin.json").exists()


def test_reviewed_count_mismatch_passes_only_when_allowlisted_and_inventory_matches_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    page_digest = "sha256:" + "d" * 64
    determination = "Synthetic reviewed publisher count typo."
    selection = write_generation(tmp_path / "generation", declared=4, determination=determination, directory_sha256=page_digest)
    region_digests = {name: entry["source_sha256"] for name, entry in selection["regions"].items()}

    # Without an allowlisted entry, arbitrary determination text refuses.
    with pytest.raises(RosterError, match="without a reviewed allowlisted exception"):
        write_pin(selection, tmp_path / "irs-eo-bmf.pin.json")

    # Once explicitly allowlisted for that exact page digest, totals, regional digests and determination, it pins and loads.
    monkeypatch.setitem(
        irs_roster.REVIEWED_RECORD_COUNTS,
        page_digest,
        {"declared": 4, "observed": 5, "regions": region_digests, "determination": determination},
    )
    monkeypatch.setenv(irs_roster.ROOT_ENV, str(tmp_path / "generation"))
    pin_path = write_pin(selection, tmp_path / "irs-eo-bmf.pin.json")
    roster = load_roster(pin_path)
    assert (roster.pin["declaredRecordCount"], roster.pin["snapshotRecordCount"]) == (4, 5)
    assert roster.pin["directorySha256"] == page_digest
    assert roster.pin["recordCountDetermination"] == determination

    # Swapping any regional digest in the allowlist causes load_roster to refuse.
    monkeypatch.setitem(
        irs_roster.REVIEWED_RECORD_COUNTS,
        page_digest,
        {
            "declared": 4,
            "observed": 5,
            "regions": {**region_digests, "eo4": "sha256:" + "0" * 64},
            "determination": determination,
        },
    )
    with pytest.raises(RosterError, match="without a reviewed allowlisted exception"):
        load_roster(pin_path)

    # Restore exact allowlist and verify pin/inventory divergence or generation tampering refuses.
    monkeypatch.setitem(
        irs_roster.REVIEWED_RECORD_COUNTS,
        page_digest,
        {"declared": 4, "observed": 5, "regions": region_digests, "determination": determination},
    )
    pin_doc = json.loads(pin_path.read_bytes())
    with pytest.raises(RosterError, match="directory_sha256 or record_count_determination differs"):
        load_roster(pin={**pin_doc, "directorySha256": "sha256:" + "e" * 64}, root=tmp_path / "generation")
    with pytest.raises(RosterError, match="directory_sha256 or record_count_determination differs"):
        load_roster(pin={**pin_doc, "recordCountDetermination": "Different text."}, root=tmp_path / "generation")
    with pytest.raises(RosterError, match="generation metadata"):
        load_roster(pin={**pin_doc, "generation": {}}, root=tmp_path / "generation")

    # Corrupted or missing artifact.json under the generation root refuses fail-closed.
    artifact_file = tmp_path / "generation" / "artifact.json"
    saved_artifact = artifact_file.read_bytes()
    artifact_file.write_text('{"logicalId": "urn:test:tampered"}\n')
    with pytest.raises(RosterError, match="artifact.json differs"):
        load_roster(pin_path)
    artifact_file.unlink()
    with pytest.raises(RosterError, match="artifact.json is missing"):
        load_roster(pin_path)
    artifact_file.write_bytes(saved_artifact)

    # Confirm the committed 2026-12-08 pin matches the approved allowlist entry in REVIEWED_RECORD_COUNTS.
    committed = json.loads(irs_roster.PIN_PATH.read_bytes())
    approved = irs_roster.REVIEWED_RECORD_COUNTS[committed["directorySha256"]]
    assert (approved["declared"], approved["observed"]) == (
        committed["declaredRecordCount"],
        committed["snapshotRecordCount"],
    )
    assert approved["regions"] == {name: entry["sourceSha256"] for name, entry in committed["regions"].items()}
    assert approved["determination"] == committed["recordCountDetermination"]


@pytest.mark.parametrize(("damage", "message"), [(_drop_region_rows, "differs from its pin"), (_repeat_ein, "differs from its pin")])
def test_changed_bytes_refuse_and_a_failed_repin_keeps_the_previous_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, damage: Any, message: str,
) -> None:
    pin_path = pinned(tmp_path, monkeypatch)
    before = pin_path.read_bytes()
    damage(tmp_path / "generation")
    with pytest.raises(RosterError, match=message):
        load_roster(pin_path)
    # Re-pinning the damaged files under their new digests still refuses on content, and the old pin stays.
    selection = write_generation(tmp_path / "other")
    damage(tmp_path / "other")
    for table in selection["tables"].values():
        body = (tmp_path / "other" / table["file"]).read_bytes()
        table.update(sha256=sha256(body).hexdigest(), bytes=len(body))
    with pytest.raises(RosterError, match="Incomplete IRS EO BMF snapshot|repeats an EIN"):
        write_pin(selection, pin_path)
    assert pin_path.read_bytes() == before and not pin_path.with_name(pin_path.name + ".pending").exists()


def test_production_build_refuses_without_a_roster_and_never_falls_back_to_the_example(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(irs_roster, "PIN_PATH", tmp_path / "absent.pin.json")
    for module in (bundles, build):
        monkeypatch.setattr(module, "load_pins", lambda *args, **kwargs: Pins({}, (str(tmp_path), "0" * 64)))
    with pytest.raises(RosterError, match="refuses an example-only import"):
        build._materialize_seed(tmp_path / "backing", {}, {}, backend=None, docspec_bin="",  # type: ignore[arg-type]
                                prior=build._PriorRelease(None, None, None), fixture_only=False)


def _release(tmp_path: Path, roster: irs_roster.Roster | None) -> Path:
    """A minimal compiled-release folder: manifest, retained originals and the roster table."""
    data = tmp_path / "release"
    (data / "sources").mkdir(parents=True)
    (data / "tables/source").mkdir(parents=True)
    sources = [{"system": "irs_eo", "provenance": "constructed_fixture", "path": "sources/irs_eo.json", "sha256": "e" * 64}]
    table = pa.Table.from_pylist([{**EXAMPLES[0], "source_sha256": "e" * 64}])
    if roster is not None:
        for name, body in roster.originals.items():
            (data / f"sources/{name}.parquet").write_bytes(body)
            sources.append({"system": name, "provenance": irs_roster.PROVENANCE, "path": f"sources/{name}.parquet",
                            "sha256": roster.files[name].sha256})
        rows = roster.rows(EXAMPLES, roster.files[ORGANIZATIONS].sha256)
        table = pa.concat_tables([table, rows.bulk], promote_options="default")
    pq.write_table(table, data / f"tables/{ALIAS}.parquet")
    (data / "seed-manifest.json").write_text(json.dumps({"sources": sources}))
    return data


def test_release_check_refuses_example_only_and_passes_the_retained_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(RosterError, match="Example-only IRS roster"):
        verify_release(_release(tmp_path / "example", None))
    roster = load_roster(pinned(tmp_path, monkeypatch))
    data = _release(tmp_path / "real", roster)
    assert verify_release(data) == {
        "snapshotRecords": 5, "exampleRows": 1, "regions": {"eo1": 2, "eo2": 1, "eo3": 1, "eo4": 1},
        "organizationsSha256": roster.files[ORGANIZATIONS].sha256, "regionFilesSha256": roster.files[REGION_FILES].sha256,
    }
    # A table that silently lost one region's rows no longer matches the inventory the release retained.
    path = data / f"tables/{ALIAS}.parquet"
    table = pq.read_table(path)
    keep = pc.invert(pc.starts_with(pc.fill_null(table["source_locator"], ""), "https://www.irs.gov/pub/irs-soi/eo4.csv"))
    pq.write_table(table.filter(keep), path)
    with pytest.raises(RosterError, match="differ from its retained regional inventory"):
        verify_release(data)


def test_roster_bulk_rows_never_feed_identifier_provenance_holders(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Obs 8: BulkRows IRS EO BMF rows never feed `holders`, even when an EIN hits `needed_bulk_keys`."""
    from spicyentities.ddk_backend import DdkSeedCatalogBackend
    from spicyentities.fixtures import FIXTURE_AGENCY_IDS, FIXTURE_SOURCE_SYSTEM, build_fixture_ledger, fixture_seed_rows
    from spicyentities.paths import CATALOG_PROJECT_PATH, DATAMAP_ROOT

    pin_path = pinned(tmp_path, monkeypatch)
    monkeypatch.setattr(irs_roster, "PIN_PATH", pin_path)
    for module in (bundles, build):
        monkeypatch.setattr(module, "load_pins", lambda *a, **kw: Pins({}, (str(tmp_path), "0" * 64)))
    monkeypatch.setattr(build, "load_ledger", build_fixture_ledger)
    monkeypatch.setattr(build, "precision_gate", lambda *a, **kw: None)
    monkeypatch.setattr(build, "DECIDING_INPUTS", {})

    real_backend = DdkSeedCatalogBackend()
    loaded = real_backend.load_project(CATALOG_PROJECT_PATH, permitted_roots=(DATAMAP_ROOT,))
    schemas = {
        alias: (art.effective, real_backend.odcs_schema_to_pyarrow(art.effective, pa))
        for alias, art in loaded.artifacts.items()
        if art.kind == "dataset"
    }

    class _NoopExecBackend:
        def compile_quality_counters(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"queries": [], "rules": []}

        def execute_job(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"status": "succeeded"}

    inject_orphan_ein = False

    def fake_seed_rows(sha_by_system, agencies, sam_row, ledger, pins=None, *, agency_view=None, fixture_only=False, as_of=None):
        rows = fixture_seed_rows(
            {**sha_by_system, FIXTURE_SOURCE_SYSTEM: sha_by_system["sam"]},
            [a for a in agencies if a["id"] in FIXTURE_AGENCY_IDS],
            sam_row, ledger, as_of=as_of or build.SEED_PARAMETERS["as_of"],
        )
        if inject_orphan_ein:
            org_id = rows["linked/organizations"][0]["org_id"]
            rows["linked/entity-identifiers"].append({
                "entity_kind": "organization",
                "source_system": "ein",
                "source_identifier": RECORDS[0][0],  # present in BulkRows roster, absent from bundle claims
                "person_id": None,
                "org_id": org_id,
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": rows["linked/organizations"][0]["audience"],
            })
        return rows

    monkeypatch.setattr(build, "_seed_rows_by_dataset", fake_seed_rows)

    # Normal run: passes the explicit `holders` assertion and never attaches irs-eo-bmf provenance to entity-identifiers.
    build._materialize_seed(
        tmp_path / "clean", schemas, {}, backend=_NoopExecBackend(), docspec_bin="",  # type: ignore[arg-type]
        prior=build._PriorRelease(None, None, None), fixture_only=False,
    )
    metadata = json.loads((tmp_path / "clean" / "metadata.json").read_bytes())
    roster_src_id = next(s["id"] for s in metadata["sources"] if s["reference"]["value"]["system"] == ORGANIZATIONS)
    id_ver = next(v for v in metadata["versions"] if v["dataset"] == "linked/entity-identifiers")
    assert roster_src_id not in id_ver["sources"]

    # Orphan EIN present ONLY in BulkRows roster must fail L1 provenance lookup instead of borrowing from BulkRows.
    inject_orphan_ein = True
    with pytest.raises(ValueError, match=f"Identifier ein:{RECORDS[0][0]} has no L1 record"):
        build._materialize_seed(
            tmp_path / "orphan", schemas, {}, backend=_NoopExecBackend(), docspec_bin="",  # type: ignore[arg-type]
            prior=build._PriorRelease(None, None, None), fixture_only=False,
        )


def test_missing_irs_roster_checks_presence_only_and_never_swallows_corrupt_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Held-branch W1: corrupt roster bytes must fail tests loudly instead of skipping via missing_irs_roster."""
    from tests._artifacts import missing_irs_roster

    pin_path = pinned(tmp_path, monkeypatch)
    monkeypatch.setattr(irs_roster, "PIN_PATH", pin_path)
    assert missing_irs_roster() is None

    # Corrupt bytes on disk: files still exist, so missing_irs_roster returns None and load_roster fails loudly.
    org_file = tmp_path / "generation" / "irs_eo_bmf.parquet"
    org_file.write_bytes(b"corrupt")
    assert missing_irs_roster() is None
    with pytest.raises(RosterError):
        irs_roster.load_roster(pin_path)

    # Absent file: missing_irs_roster reports the missing path so external-artifact tests skip cleanly.
    org_file.unlink()
    missing = missing_irs_roster()
    assert missing is not None and "irs_eo_bmf.parquet" in missing
