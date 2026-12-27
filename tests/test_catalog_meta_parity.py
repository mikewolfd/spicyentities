"""Exact byte/value parity tests between datamap/catalog_meta/ and ddk_sidecar.py constants."""

from __future__ import annotations

from dataclasses import asdict, fields
import json
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from spicyentities import catalog_meta as cm
from spicyentities import ddk_sidecar as ds


def _reconstruct_sidecar_table_map(
    loaded: dict[str, cm.PublicTableMeta] | object,
) -> dict[str, ds.PublicTableMeta]:
    assert isinstance(loaded, dict)
    return {name: ds.PublicTableMeta(**{f.name: getattr(meta, f.name) for f in fields(meta)}) for name, meta in loaded.items()}


def test_public_table_meta_dataclass_shape_matches_sidecar() -> None:
    cm_fields = [(f.name, f.default) for f in fields(cm.PublicTableMeta)]
    ds_fields = [(f.name, f.default) for f in fields(ds.PublicTableMeta)]
    assert cm_fields == ds_fields
    assert cm.PublicTableMeta.__dataclass_params__.frozen is True
    assert ds.PublicTableMeta.__dataclass_params__.frozen is True
    assert hasattr(cm.PublicTableMeta, "__slots__")


def test_catalog_meta_expected_files_and_placeholders_present() -> None:
    meta_dir = cm.DEFAULT_CATALOG_META_DIR
    expected_json = {
        "tables.json",
        "publishers.json",
        "upstream_l1.json",
        "relationships.json",
        "derivations.json",
        "lookup_keys.json",
        "search_source_map.json",
        "read_presets.json",
        "recipes.json",
    }
    actual_json = {p.name for p in meta_dir.iterdir() if p.is_file() and p.suffix == ".json"}
    assert actual_json == expected_json

    tables_raw = json.loads((meta_dir / "tables.json").read_text(encoding="utf-8"))
    assert "${PUBLIC_BOUNDARIES}" in tables_raw["people"]["limitations"]
    assert "${PUBLIC_BOUNDARIES}" in tables_raw["government_units"]["limitations"]

    upstream_raw = json.loads((meta_dir / "upstream_l1.json").read_text(encoding="utf-8"))
    assert "${UPSTREAM_L1_NOT_REHOSTED}" in upstream_raw["sources"]["bioguide_members_ref"]["limitations"]
    assert "${PUBLIC_BOUNDARIES}" in upstream_raw["sources"]["bioguide_members_ref"]["limitations"]

    recipes_raw = json.loads((meta_dir / "recipes.json").read_text(encoding="utf-8"))
    expected_sql_files = {spec["filename"] for spec in ds._PUBLIC_RECIPE_SPECS}
    actual_sql_files = {p.name for p in (meta_dir / "recipes").iterdir() if p.is_file() and p.suffix == ".sql"}
    assert actual_sql_files == expected_sql_files
    for entry in recipes_raw:
        assert "sql_text" not in entry
        assert entry["sql_file"] == f"recipes/{entry['filename']}"


def test_statutory_boundaries_and_table_meta_exact_parity() -> None:
    loaded = cm.load_catalog_meta()

    assert cm.STATUTORY_BOUNDARIES_DISCLOSURE == ds.STATUTORY_BOUNDARIES_DISCLOSURE
    assert loaded.statutory_boundaries_disclosure == ds.STATUTORY_BOUNDARIES_DISCLOSURE
    assert cm.PUBLIC_BOUNDARIES == ds.PUBLIC_BOUNDARIES
    assert loaded.public_boundaries == ds.PUBLIC_BOUNDARIES

    assert list(loaded.public_table_meta.keys()) == list(ds.PUBLIC_TABLE_META.keys())
    assert {k: asdict(v) for k, v in loaded.public_table_meta.items()} == {
        k: asdict(v) for k, v in ds.PUBLIC_TABLE_META.items()
    }
    assert _reconstruct_sidecar_table_map(loaded.public_table_meta) == ds.PUBLIC_TABLE_META


def test_upstream_l1_and_combined_catalog_meta_exact_parity() -> None:
    loaded = cm.load_catalog_meta()

    assert loaded.upstream_l1_not_rehosted == ds._UPSTREAM_L1_NOT_REHOSTED
    assert list(loaded.public_l1_source_meta.keys()) == list(ds.PUBLIC_L1_SOURCE_META.keys())
    assert {k: asdict(v) for k, v in loaded.public_l1_source_meta.items()} == {
        k: asdict(v) for k, v in ds.PUBLIC_L1_SOURCE_META.items()
    }
    assert _reconstruct_sidecar_table_map(loaded.public_l1_source_meta) == ds.PUBLIC_L1_SOURCE_META

    assert loaded.allowed_public_l1_table_names == ds.ALLOWED_PUBLIC_L1_TABLE_NAMES
    assert list(loaded.all_public_catalog_meta.keys()) == list(ds.ALL_PUBLIC_CATALOG_META.keys())
    assert _reconstruct_sidecar_table_map(loaded.all_public_catalog_meta) == ds.ALL_PUBLIC_CATALOG_META
    assert loaded.all_public_catalog_table_names == ds.ALL_PUBLIC_CATALOG_TABLE_NAMES


def test_relationships_exact_parity() -> None:
    loaded = cm.load_catalog_meta()

    assert isinstance(loaded.public_relationships, tuple)
    assert isinstance(loaded.episode_relationships, tuple)
    assert loaded.public_relationships == ds._PUBLIC_RELATIONSHIPS
    assert loaded.episode_relationships == ds._EPISODE_RELATIONSHIPS
    assert loaded.government_relationships == ds._GOVERNMENT_RELATIONSHIPS


def test_recipes_and_sql_files_exact_byte_parity() -> None:
    loaded = cm.load_catalog_meta()
    recipes_dir = cm.DEFAULT_CATALOG_META_DIR / "recipes"

    assert isinstance(loaded.public_recipe_specs, tuple)
    assert loaded.public_recipe_specs == ds._PUBLIC_RECIPE_SPECS
    assert loaded.public_recipe_ids == ds.PUBLIC_RECIPE_IDS

    for loaded_spec, sidecar_spec in zip(loaded.public_recipe_specs, ds._PUBLIC_RECIPE_SPECS, strict=True):
        assert list(loaded_spec.keys()) == list(sidecar_spec.keys())
        sql_bytes = (recipes_dir / sidecar_spec["filename"]).read_bytes()
        assert sql_bytes == sidecar_spec["sql_text"].encode("utf-8")


def test_derivations_exact_parity() -> None:
    loaded = cm.load_catalog_meta()

    assert isinstance(loaded.public_derivations, tuple)
    assert isinstance(loaded.episode_derivations, tuple)
    assert loaded.public_derivations == ds._PUBLIC_DERIVATIONS
    assert loaded.episode_derivations == ds._EPISODE_DERIVATIONS


def test_lookup_keys_exact_parity() -> None:
    loaded = cm.load_catalog_meta()

    assert isinstance(loaded.public_lookup_keys, tuple)
    assert isinstance(loaded.episode_lookup_keys, tuple)
    assert loaded.public_lookup_keys == ds._PUBLIC_LOOKUP_KEYS
    assert loaded.episode_lookup_keys == ds._EPISODE_LOOKUP_KEYS


def test_search_source_map_and_read_presets_exact_parity() -> None:
    loaded = cm.load_catalog_meta()

    assert list(loaded.public_search_source_map.keys()) == list(ds._PUBLIC_SEARCH_SOURCE_MAP.keys())
    assert loaded.public_search_source_map == ds._PUBLIC_SEARCH_SOURCE_MAP

    assert isinstance(loaded.public_read_presets, tuple)
    assert loaded.public_read_presets == ds._PUBLIC_READ_PRESETS


def test_catalog_meta_does_not_import_ddk_sidecar() -> None:
    src_dir = Path(__file__).resolve().parents[1] / "src"
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; import spicyentities.catalog_meta as cm; "
                "cm.load_catalog_meta(); "
                "assert 'spicyentities.ddk_sidecar' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
        env={"PYTHONPATH": str(src_dir)},
    )
    assert proc.returncode == 0, proc.stderr


def test_placeholder_override_and_isolation() -> None:
    custom = "CUSTOM_PUBLIC_BOUNDARIES_NOTICE"
    loaded_a = cm.load_catalog_meta(public_boundaries=custom)
    assert loaded_a.public_table_meta["people"].limitations.endswith(custom)
    assert loaded_a.public_table_meta["government_units"].limitations.endswith(custom)
    assert loaded_a.public_l1_source_meta["bioguide_members_ref"].limitations.endswith(custom)

    # Fresh objects per call: mutating nested dict in one load does not pollute another.
    loaded_a.public_relationships[0]["meaning"] = "mutated"
    loaded_b = cm.load_catalog_meta()
    assert loaded_b.public_relationships[0]["meaning"] == ds._PUBLIC_RELATIONSHIPS[0]["meaning"]


def test_fail_closed_validation_errors(tmp_path: Path) -> None:
    def _copy_meta(name: str) -> Path:
        dest = tmp_path / name
        shutil.copytree(cm.DEFAULT_CATALOG_META_DIR, dest)
        return dest

    # Missing directory
    with pytest.raises(cm.CatalogMetaError, match="does not exist"):
        cm.load_catalog_meta(tmp_path / "missing")

    # Missing file
    d_missing = _copy_meta("missing_file")
    (d_missing / "read_presets.json").unlink()
    with pytest.raises(cm.CatalogMetaError, match="Missing catalog metadata file"):
        cm.load_catalog_meta(d_missing)

    # Unknown placeholder
    d_placeholder = _copy_meta("bad_placeholder")
    tables = json.loads((d_placeholder / "tables.json").read_text(encoding="utf-8"))
    tables["people"]["limitations"] = "Text ${UNKNOWN_PLACEHOLDER}"
    (d_placeholder / "tables.json").write_text(json.dumps(tables), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="Unknown placeholder"):
        cm.load_catalog_meta(d_placeholder)

    # Inline sql_text forbidden in recipes.json
    d_inline_sql = _copy_meta("inline_sql")
    recipes = json.loads((d_inline_sql / "recipes.json").read_text(encoding="utf-8"))
    recipes[0]["sql_text"] = "SELECT 1"
    (d_inline_sql / "recipes.json").write_text(json.dumps(recipes), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="inline sql_text"):
        cm.load_catalog_meta(d_inline_sql)

    # Path traversal in recipes.json sql_file
    d_traversal = _copy_meta("traversal")
    recipes = json.loads((d_traversal / "recipes.json").read_text(encoding="utf-8"))
    recipes[0]["sql_file"] = "../tables.json"
    (d_traversal / "recipes.json").write_text(json.dumps(recipes), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="sql_file"):
        cm.load_catalog_meta(d_traversal)

    # Orphan .sql file in recipes/
    d_orphan = _copy_meta("orphan_sql")
    (d_orphan / "recipes" / "stale_orphan.sql").write_text("SELECT 1\n", encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="Unexpected entries"):
        cm.load_catalog_meta(d_orphan)

    # Case-variant .SQL orphan in recipes/
    d_upper_sql = _copy_meta("upper_sql")
    (d_upper_sql / "recipes" / "EXTRA.SQL").write_text("SELECT 1\n", encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="Unexpected entries"):
        cm.load_catalog_meta(d_upper_sql)

    # Nested subdirectory / nested SQL file in recipes/
    d_nested = _copy_meta("nested_sql")
    nested_dir = d_nested / "recipes" / "nested"
    nested_dir.mkdir()
    (nested_dir / "extra.sql").write_text("SELECT 1\n", encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="Unexpected entries"):
        cm.load_catalog_meta(d_nested)

    # Unexpected non-SQL file in recipes/
    d_extra_file = _copy_meta("extra_file")
    (d_extra_file / "recipes" / "README.txt").write_text("unexpected\n", encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="Unexpected entries"):
        cm.load_catalog_meta(d_extra_file)

    # Symlink SQL file rejected
    d_symlink = _copy_meta("symlink_sql")
    target = tmp_path / "outside.sql"
    target.write_text("SELECT 1\n", encoding="utf-8")
    sql_path = d_symlink / "recipes" / "org_crosswalk.sql"
    sql_path.unlink()
    sql_path.symlink_to(target)
    with pytest.raises(cm.CatalogMetaError, match="symlink"):
        cm.load_catalog_meta(d_symlink)

    # Symlinked meta_dir leaf rejected
    d_real = _copy_meta("real_meta_dir")
    d_symlink_root = tmp_path / "symlink_meta_dir"
    d_symlink_root.symlink_to(d_real)
    with pytest.raises(cm.CatalogMetaError, match="Refusing symlink catalog metadata directory"):
        cm.load_catalog_meta(d_symlink_root)

    # Symlinked JSON file inside meta_dir rejected
    d_symlink_json = _copy_meta("symlink_json")
    outside_json = tmp_path / "outside_presets.json"
    outside_json.write_text((d_symlink_json / "read_presets.json").read_text(encoding="utf-8"), encoding="utf-8")
    (d_symlink_json / "read_presets.json").unlink()
    (d_symlink_json / "read_presets.json").symlink_to(outside_json)
    with pytest.raises(cm.CatalogMetaError, match="Refusing symlink metadata file"):
        cm.load_catalog_meta(d_symlink_json)

    # Symlinked recipes/ directory rejected
    d_symlink_recipes = _copy_meta("symlink_recipes")
    outside_recipes = tmp_path / "outside_recipes"
    shutil.copytree(d_symlink_recipes / "recipes", outside_recipes)
    shutil.rmtree(d_symlink_recipes / "recipes")
    (d_symlink_recipes / "recipes").symlink_to(outside_recipes)
    with pytest.raises(cm.CatalogMetaError, match="Missing or invalid recipes directory"):
        cm.load_catalog_meta(d_symlink_recipes)

    # Malformed JSON rejected
    d_malformed = _copy_meta("malformed_json")
    (d_malformed / "read_presets.json").write_text("{not valid json", encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="Failed to parse catalog metadata JSON"):
        cm.load_catalog_meta(d_malformed)

    # Duplicate JSON keys rejected
    d_dup_keys = _copy_meta("dup_json_keys")
    (d_dup_keys / "derivations.json").write_text(
        '{"base": [], "base": [], "episodes": []}\n',
        encoding="utf-8",
    )
    with pytest.raises(cm.CatalogMetaError, match="Duplicate JSON object key"):
        cm.load_catalog_meta(d_dup_keys)

    # NaN / Infinity JSON constants rejected
    for token in ("NaN", "Infinity", "-Infinity"):
        d_const = _copy_meta(f"json_const_{token}")
        (d_const / "read_presets.json").write_text(
            f'[{{"id": "preset-1", "limit": {token}}}]\n',
            encoding="utf-8",
        )
        with pytest.raises(cm.CatalogMetaError, match="Disallowed JSON constant"):
            cm.load_catalog_meta(d_const)

    # Unknown placeholder in upstream_l1.json.not_rehosted_notice rejected
    d_notice_ph = _copy_meta("bad_notice_placeholder")
    upstream_notice = json.loads((d_notice_ph / "upstream_l1.json").read_text(encoding="utf-8"))
    upstream_notice["not_rehosted_notice"] = "Notice ${UNDECLARED_VAR} "
    (d_notice_ph / "upstream_l1.json").write_text(json.dumps(upstream_notice), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="Unknown placeholder"):
        cm.load_catalog_meta(d_notice_ph)

    # Duplicate relationship ID within base and across base/episodes rejected
    d_dup_rel_base = _copy_meta("dup_rel_base")
    rels = json.loads((d_dup_rel_base / "relationships.json").read_text(encoding="utf-8"))
    rels["base"].append(dict(rels["base"][0]))
    (d_dup_rel_base / "relationships.json").write_text(json.dumps(rels), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="Duplicate relationship id"):
        cm.load_catalog_meta(d_dup_rel_base)

    d_dup_rel_cross = _copy_meta("dup_rel_cross")
    rels = json.loads((d_dup_rel_cross / "relationships.json").read_text(encoding="utf-8"))
    rels["episodes"][0]["id"] = rels["base"][0]["id"]
    (d_dup_rel_cross / "relationships.json").write_text(json.dumps(rels), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="Duplicate relationship id"):
        cm.load_catalog_meta(d_dup_rel_cross)

    d_empty_rel_id = _copy_meta("empty_rel_id")
    rels = json.loads((d_empty_rel_id / "relationships.json").read_text(encoding="utf-8"))
    rels["base"][0]["id"] = ""
    (d_empty_rel_id / "relationships.json").write_text(json.dumps(rels), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="must be a non-empty string"):
        cm.load_catalog_meta(d_empty_rel_id)

    # Flipped hosted_parquet rejected in both tables.json and upstream_l1.json
    d_flipped_table = _copy_meta("flipped_table_hosted")
    tables = json.loads((d_flipped_table / "tables.json").read_text(encoding="utf-8"))
    tables["people"]["hosted_parquet"] = False
    (d_flipped_table / "tables.json").write_text(json.dumps(tables), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="hosted_parquet=False, expected True"):
        cm.load_catalog_meta(d_flipped_table)

    d_flipped_l1 = _copy_meta("flipped_l1_hosted")
    upstream = json.loads((d_flipped_l1 / "upstream_l1.json").read_text(encoding="utf-8"))
    upstream["sources"]["bioguide_members_ref"]["hosted_parquet"] = True
    (d_flipped_l1 / "upstream_l1.json").write_text(json.dumps(upstream), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="hosted_parquet=True, expected False"):
        cm.load_catalog_meta(d_flipped_l1)

    # Non-boolean hosted_parquet rejected (int 1 is not bool)
    d_bool = _copy_meta("bad_bool")
    tables = json.loads((d_bool / "tables.json").read_text(encoding="utf-8"))
    tables["people"]["hosted_parquet"] = 1
    (d_bool / "tables.json").write_text(json.dumps(tables), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="hosted_parquet must be a boolean"):
        cm.load_catalog_meta(d_bool)

    # Overlap between tables.json and upstream_l1.json rejected
    d_overlap = _copy_meta("overlap")
    upstream = json.loads((d_overlap / "upstream_l1.json").read_text(encoding="utf-8"))
    dup = dict(upstream["sources"]["bioguide_members_ref"])
    dup["table_name"] = "people"
    dup["alias"] = "people-dup"
    dup["catalog_id"] = "urn:spicyentities:dataset:people-dup"
    upstream["sources"]["people"] = dup
    (d_overlap / "upstream_l1.json").write_text(json.dumps(upstream), encoding="utf-8")
    with pytest.raises(cm.CatalogMetaError, match="appear in both"):
        cm.load_catalog_meta(d_overlap)


def test_every_public_table_names_its_original_sources() -> None:
    for name, meta in ds.ALL_PUBLIC_CATALOG_META.items():
        assert 1 <= len(meta.publishers) <= cm.MAX_PUBLISHERS, name

    # Only tables of our own IDs may name nobody but us.
    ours = {name for name, meta in ds.ALL_PUBLIC_CATALOG_META.items() if [p.name for p in meta.publishers] == ["SpicyEntities"]}
    assert ours == {"entity_resolution", "entity_redirects"}


def test_unknown_or_missing_publishers_are_refused() -> None:
    known = {"fec": {"name": "Federal Election Commission", "url": "https://www.fec.gov/data/"}}
    assert cm._parse_publishers({"publishers": known, "tables": {"people": ["fec"]}})["people"][0].url
    for keys in ([], ["irs"], ["fec", "fec"]):
        with pytest.raises(cm.CatalogMetaError):
            cm._parse_publishers({"publishers": known, "tables": {"people": keys}})
