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
        ({"declared": 4}, "without a recorded determination"),  # fewer declared than read, unexplained
        ({"records": [*RECORDS, ("12345678", "SHORT EIN", "eo3", "AZ", "200001", "0000", "3")]}, "malformed record"),
    ],
)
def test_incomplete_or_unreconciled_snapshot_cannot_be_pinned(tmp_path: Path, generation: dict[str, Any], message: str) -> None:
    selection = write_generation(tmp_path / "generation", **generation)
    with pytest.raises(RosterError, match=message):
        write_pin(selection, tmp_path / "irs-eo-bmf.pin.json")
    assert not (tmp_path / "irs-eo-bmf.pin.json").exists()


def test_declared_count_difference_needs_its_recorded_determination(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    roster = load_roster(pinned(tmp_path, monkeypatch, declared=4, determination="Publisher count typo, reviewed."))
    assert (roster.pin["declaredRecordCount"], roster.pin["snapshotRecordCount"]) == (4, 5)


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
