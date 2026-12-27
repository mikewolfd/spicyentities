"""Declarative loader for SpicyEntities public DDK sidecar catalog metadata.

Loads the static catalog definitions externalized under ``datamap/catalog_meta/``
(tables, upstream L1 provenance sources, relationships, derivations, lookup keys,
search source map, read presets, and DataFusion SQL recipes) with fail-closed
schema, placeholder, and path validation.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any

from spicyentities.paths import DATAMAP_ROOT

DEFAULT_CATALOG_META_DIR: Path = DATAMAP_ROOT / "catalog_meta"
# The site refuses a dataset that names more publishers than this.
MAX_PUBLISHERS = 20

STATUTORY_BOUNDARIES_DISCLOSURE = (
    "Strictly publishable-only public slice: private individuals (internal_evidence_only), "
    "unratified or quarantined witness appearances, negative or retracted identity judgements, "
    "and internal review queues are excluded and enforced fail-closed. Campaign contribution "
    "edges (52 U.S.C. 30111(a)(4)) and financial-disclosure edges (5 U.S.C. 13107) are strictly "
    "prohibited and excluded."
)

# The same boundaries in plain words, for readers of each dataset's page.
PUBLIC_BOUNDARIES = (
    "Only publishable records are here. Private individuals, hearing witnesses whose identity "
    "hasn't been approved, rejected or withdrawn matches, and records still being reviewed are left "
    "out. Campaign contributions (52 U.S.C. 30111(a)(4)) and personal financial disclosures "
    "(5 U.S.C. 13107) are never included."
)

_PLACEHOLDER_RE = re.compile(r"\$\{([A-Z0-9_]+)\}")
_SAFE_SQL_FILENAME_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}\.sql$")

_TABLE_META_REQUIRED_STR_FIELDS: tuple[str, ...] = (
    "table_name",
    "alias",
    "catalog_id",
    "layer",
    "role",
    "origin",
    "title",
    "purpose",
    "row_meaning",
    "usage",
    "limitations",
    "caution_summary",
    "technical_notes",
)
_TABLE_META_ALLOWED_FIELDS: frozenset[str] = frozenset(
    (*_TABLE_META_REQUIRED_STR_FIELDS, "hosted_parquet")
)


class CatalogMetaError(ValueError):
    """Raised fail-closed when declarative catalog metadata is missing or invalid."""


@dataclass(frozen=True, slots=True)
class Publisher:
    """An original source that a table's rows come from."""

    name: str
    url: str | None = None


@dataclass(frozen=True, slots=True)
class PublicTableMeta:
    """Metadata mapping one public SpicyEntities table to its DDK layer, role, origin, and title."""

    table_name: str
    alias: str
    catalog_id: str
    layer: str
    role: str
    origin: str
    title: str
    purpose: str
    row_meaning: str
    usage: str
    limitations: str
    caution_summary: str
    technical_notes: str
    publishers: tuple[Publisher, ...]
    hosted_parquet: bool = True


@dataclass(frozen=True, slots=True)
class CatalogMeta:
    """Loaded declarative metadata mirroring the public DDK sidecar catalog constants."""

    public_table_meta: Mapping[str, PublicTableMeta]
    upstream_l1_not_rehosted: str
    public_l1_source_meta: Mapping[str, PublicTableMeta]
    allowed_public_l1_table_names: frozenset[str]
    all_public_catalog_meta: Mapping[str, PublicTableMeta]
    all_public_catalog_table_names: frozenset[str]
    public_relationships: tuple[dict[str, Any], ...]
    episode_relationships: tuple[dict[str, Any], ...]
    government_relationships: tuple[dict[str, Any], ...]
    public_recipe_specs: tuple[dict[str, Any], ...]
    public_recipe_ids: frozenset[str]
    public_derivations: tuple[dict[str, str], ...]
    episode_derivations: tuple[dict[str, str], ...]
    public_lookup_keys: tuple[dict[str, Any], ...]
    episode_lookup_keys: tuple[dict[str, Any], ...]
    public_search_source_map: Mapping[str, dict[str, Any]]
    public_read_presets: tuple[dict[str, Any], ...]
    statutory_boundaries_disclosure: str
    public_boundaries: str


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise CatalogMetaError(f"Duplicate JSON object key: {key!r}")
        obj[key] = value
    return obj


def _reject_json_constant(token: str) -> Any:
    raise CatalogMetaError(f"Disallowed JSON constant: {token!r}")


def _read_json(path: Path, *, root_resolved: Path) -> Any:
    if path.is_symlink():
        raise CatalogMetaError(f"Refusing symlink metadata file: {path}")
    if not path.is_file():
        raise CatalogMetaError(f"Missing catalog metadata file: {path}")
    resolved = path.resolve()
    if not resolved.is_relative_to(root_resolved):
        raise CatalogMetaError(f"Metadata file escapes catalog_meta root: {path}")
    try:
        return json.loads(
            path.read_text(encoding="utf-8"),
            object_pairs_hook=_reject_duplicate_json_keys,
            parse_constant=_reject_json_constant,
        )
    except CatalogMetaError as exc:
        raise CatalogMetaError(f"Invalid catalog metadata JSON {path}: {exc}") from exc
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CatalogMetaError(f"Failed to parse catalog metadata JSON {path}: {exc}") from exc


def _expand_placeholders(value: str, variables: Mapping[str, str], *, context: str) -> str:
    def _replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in variables:
            raise CatalogMetaError(f"Unknown placeholder ${{{name}}} in {context}")
        return variables[name]

    return _PLACEHOLDER_RE.sub(_replace, value)


def _require_exact_keys(
    raw: Any,
    expected_keys: frozenset[str],
    *,
    context: str,
) -> Mapping[str, Any]:
    if not isinstance(raw, dict):
        raise CatalogMetaError(f"{context} must be a JSON object")
    actual = frozenset(raw.keys())
    if actual != expected_keys:
        raise CatalogMetaError(
            f"{context} keys {sorted(actual)} != expected {sorted(expected_keys)}"
        )
    return raw


def _parse_table_meta_map(
    raw: Any,
    *,
    variables: Mapping[str, str],
    publishers: Mapping[str, tuple[Publisher, ...]],
    expected_hosted_parquet: bool,
    expected_layer: str | None = None,
    context: str,
) -> dict[str, PublicTableMeta]:
    if not isinstance(raw, dict) or not raw:
        raise CatalogMetaError(f"{context} must be a non-empty JSON object")

    parsed: dict[str, PublicTableMeta] = {}
    seen_aliases: set[str] = set()
    seen_catalog_ids: set[str] = set()

    for table_key, entry in raw.items():
        if not isinstance(table_key, str) or not table_key:
            raise CatalogMetaError(f"{context} contains invalid table key: {table_key!r}")
        if not isinstance(entry, dict):
            raise CatalogMetaError(f"{context}[{table_key!r}] must be a JSON object")

        unknown = set(entry.keys()) - _TABLE_META_ALLOWED_FIELDS
        if unknown:
            raise CatalogMetaError(
                f"{context}[{table_key!r}] has unknown fields: {sorted(unknown)}"
            )
        missing = [f for f in _TABLE_META_REQUIRED_STR_FIELDS if f not in entry]
        if missing:
            raise CatalogMetaError(
                f"{context}[{table_key!r}] is missing required fields: {missing}"
            )

        str_values: dict[str, str] = {}
        for field_name in _TABLE_META_REQUIRED_STR_FIELDS:
            val = entry[field_name]
            if not isinstance(val, str) or not val:
                raise CatalogMetaError(
                    f"{context}[{table_key!r}].{field_name} must be a non-empty string"
                )
            str_values[field_name] = _expand_placeholders(
                val,
                variables,
                context=f"{context}[{table_key!r}].{field_name}",
            )

        if str_values["table_name"] != table_key:
            raise CatalogMetaError(
                f"{context}[{table_key!r}].table_name {str_values['table_name']!r} != key {table_key!r}"
            )
        if expected_layer is not None and str_values["layer"] != expected_layer:
            raise CatalogMetaError(
                f"{context}[{table_key!r}].layer {str_values['layer']!r} != expected {expected_layer!r}"
            )

        if table_key not in publishers:
            raise CatalogMetaError(f"publishers.json names no source for {table_key!r}")

        hosted_parquet = entry.get("hosted_parquet", expected_hosted_parquet)
        if not isinstance(hosted_parquet, bool):
            raise CatalogMetaError(
                f"{context}[{table_key!r}].hosted_parquet must be a boolean"
            )
        if hosted_parquet is not expected_hosted_parquet:
            raise CatalogMetaError(
                f"{context}[{table_key!r}].hosted_parquet={hosted_parquet!r}, "
                f"expected {expected_hosted_parquet!r}"
            )

        if str_values["alias"] in seen_aliases:
            raise CatalogMetaError(f"{context} has duplicate alias {str_values['alias']!r}")
        if str_values["catalog_id"] in seen_catalog_ids:
            raise CatalogMetaError(
                f"{context} has duplicate catalog_id {str_values['catalog_id']!r}"
            )
        seen_aliases.add(str_values["alias"])
        seen_catalog_ids.add(str_values["catalog_id"])

        parsed[table_key] = PublicTableMeta(
            table_name=str_values["table_name"],
            alias=str_values["alias"],
            catalog_id=str_values["catalog_id"],
            layer=str_values["layer"],
            role=str_values["role"],
            origin=str_values["origin"],
            title=str_values["title"],
            purpose=str_values["purpose"],
            row_meaning=str_values["row_meaning"],
            usage=str_values["usage"],
            limitations=str_values["limitations"],
            caution_summary=str_values["caution_summary"],
            technical_notes=str_values["technical_notes"],
            publishers=publishers[table_key],
            hosted_parquet=hosted_parquet,
        )

    return parsed


def _parse_publishers(raw: Any) -> dict[str, tuple[Publisher, ...]]:
    """Read ``publishers.json``: each source once, then the sources of each table."""
    context = "publishers.json"
    raw = _require_exact_keys(raw, frozenset({"publishers", "tables"}), context=context)
    known: dict[str, Publisher] = {}
    for key, entry in raw["publishers"].items():
        if not isinstance(entry, dict) or not {"name"} <= set(entry) <= {"name", "url"}:
            raise CatalogMetaError(f"{context}.publishers[{key!r}] must have a name and may have a url")
        name, url = entry["name"], entry.get("url")
        if not isinstance(name, str) or not name.strip():
            raise CatalogMetaError(f"{context}.publishers[{key!r}].name must be a non-empty string")
        if "url" in entry and (not isinstance(url, str) or not url.startswith("https://")):
            raise CatalogMetaError(f"{context}.publishers[{key!r}].url must be an https address")
        known[key] = Publisher(name, url)

    tables: dict[str, tuple[Publisher, ...]] = {}
    for table, keys in raw["tables"].items():
        if not isinstance(keys, list) or not 1 <= len(keys) <= MAX_PUBLISHERS:
            raise CatalogMetaError(
                f"{context}.tables[{table!r}] must name 1 to {MAX_PUBLISHERS} publishers"
            )
        unknown = [key for key in keys if key not in known]
        if unknown or len(set(keys)) != len(keys):
            raise CatalogMetaError(
                f"{context}.tables[{table!r}] has unknown or repeated publishers: {unknown or keys}"
            )
        tables[table] = tuple(known[key] for key in keys)
    return tables


def _parse_dict_tuple(raw: Any, *, context: str) -> tuple[dict[str, Any], ...]:
    if not isinstance(raw, list):
        raise CatalogMetaError(f"{context} must be a JSON array")
    items: list[dict[str, Any]] = []
    for idx, item in enumerate(raw):
        if not isinstance(item, dict):
            raise CatalogMetaError(f"{context}[{idx}] must be a JSON object")
        items.append(item)
    return tuple(items)


def _parse_str_dict_tuple(raw: Any, *, context: str) -> tuple[dict[str, str], ...]:
    items = _parse_dict_tuple(raw, context=context)
    for idx, item in enumerate(items):
        for key, value in item.items():
            if not isinstance(key, str) or not isinstance(value, str):
                raise CatalogMetaError(
                    f"{context}[{idx}] must map strings to strings, got {key!r}: {type(value).__name__}"
                )
    return items


def _parse_recipes(
    raw: Any,
    *,
    meta_dir: Path,
    meta_dir_resolved: Path,
) -> tuple[dict[str, Any], ...]:
    if not isinstance(raw, list):
        raise CatalogMetaError("recipes.json must be a JSON array")

    recipes_dir = meta_dir / "recipes"
    if recipes_dir.is_symlink() or not recipes_dir.is_dir():
        raise CatalogMetaError(f"Missing or invalid recipes directory: {recipes_dir}")
    recipes_dir_resolved = recipes_dir.resolve()
    if not recipes_dir_resolved.is_relative_to(meta_dir_resolved):
        raise CatalogMetaError(f"Recipes directory escapes catalog_meta root: {recipes_dir}")

    specs: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_filenames: set[str] = set()

    for idx, entry in enumerate(raw):
        if not isinstance(entry, dict):
            raise CatalogMetaError(f"recipes.json[{idx}] must be a JSON object")
        if "sql_text" in entry:
            raise CatalogMetaError(
                f"recipes.json[{idx}] must reference sql_file rather than inline sql_text"
            )

        recipe_id = entry.get("id")
        if not isinstance(recipe_id, str) or not recipe_id:
            raise CatalogMetaError(f"recipes.json[{idx}].id must be a non-empty string")
        if recipe_id in seen_ids:
            raise CatalogMetaError(f"Duplicate recipe id in recipes.json: {recipe_id!r}")
        seen_ids.add(recipe_id)

        filename = entry.get("filename")
        if not isinstance(filename, str) or not _SAFE_SQL_FILENAME_RE.fullmatch(filename):
            raise CatalogMetaError(f"recipes.json[{idx}].filename is invalid: {filename!r}")
        if filename in seen_filenames:
            raise CatalogMetaError(f"Duplicate recipe filename in recipes.json: {filename!r}")
        seen_filenames.add(filename)

        sql_file = entry.get("sql_file")
        expected_sql_file = f"recipes/{filename}"
        if sql_file != expected_sql_file:
            raise CatalogMetaError(
                f"recipes.json[{idx}].sql_file {sql_file!r} != expected {expected_sql_file!r}"
            )

        sql_path = meta_dir / sql_file
        if sql_path.is_symlink():
            raise CatalogMetaError(f"Refusing symlink SQL recipe file: {sql_path}")
        if not sql_path.is_file():
            raise CatalogMetaError(f"Missing SQL recipe file: {sql_path}")
        sql_resolved = sql_path.resolve()
        if not sql_resolved.is_relative_to(recipes_dir_resolved):
            raise CatalogMetaError(f"SQL recipe path escapes recipes directory: {sql_path}")

        try:
            sql_text = sql_path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            raise CatalogMetaError(f"Failed to read SQL recipe {sql_path}: {exc}") from exc
        if not sql_text.strip():
            raise CatalogMetaError(f"SQL recipe file is empty: {sql_path}")

        reconstructed: dict[str, Any] = {}
        for key, value in entry.items():
            if key == "sql_file":
                reconstructed["sql_text"] = sql_text
            else:
                reconstructed[key] = value
        specs.append(reconstructed)

    unexpected_entries = sorted(
        child.name
        for child in recipes_dir.iterdir()
        if child.is_symlink() or not child.is_file() or child.name not in seen_filenames
    )
    if unexpected_entries:
        raise CatalogMetaError(
            f"Unexpected entries in {recipes_dir}: {unexpected_entries}"
        )

    return tuple(specs)


def load_catalog_meta(
    meta_dir: Path | str | None = None,
    *,
    statutory_boundaries_disclosure: str = STATUTORY_BOUNDARIES_DISCLOSURE,
    public_boundaries: str = PUBLIC_BOUNDARIES,
) -> CatalogMeta:
    """Load and validate all declarative catalog metadata from ``meta_dir``.

    Defaults to ``datamap/catalog_meta`` in the repository checkout. Expands
    ``${PUBLIC_BOUNDARIES}`` and ``${STATUTORY_BOUNDARIES_DISCLOSURE}`` (plus
    ``${UPSTREAM_L1_NOT_REHOSTED}`` in ``upstream_l1.json``) fail-closed and
    loads each recipe's verbatim SQL from ``recipes/*.sql``.
    """
    if not isinstance(statutory_boundaries_disclosure, str) or not statutory_boundaries_disclosure:
        raise CatalogMetaError("statutory_boundaries_disclosure must be a non-empty string")
    if not isinstance(public_boundaries, str) or not public_boundaries:
        raise CatalogMetaError("public_boundaries must be a non-empty string")

    root = DEFAULT_CATALOG_META_DIR if meta_dir is None else Path(meta_dir)
    if root.is_symlink():
        raise CatalogMetaError(f"Refusing symlink catalog metadata directory: {root}")
    if not root.is_dir():
        raise CatalogMetaError(f"Catalog metadata directory does not exist: {root}")
    root_resolved = root.resolve()

    base_vars = {
        "STATUTORY_BOUNDARIES_DISCLOSURE": statutory_boundaries_disclosure,
        "PUBLIC_BOUNDARIES": public_boundaries,
    }

    publishers = _parse_publishers(
        _read_json(root / "publishers.json", root_resolved=root_resolved)
    )
    tables_raw = _read_json(root / "tables.json", root_resolved=root_resolved)
    public_table_meta = _parse_table_meta_map(
        tables_raw,
        variables=base_vars,
        publishers=publishers,
        expected_hosted_parquet=True,
        context="tables.json",
    )

    upstream_raw = _require_exact_keys(
        _read_json(root / "upstream_l1.json", root_resolved=root_resolved),
        frozenset({"not_rehosted_notice", "sources"}),
        context="upstream_l1.json",
    )
    not_rehosted_notice = upstream_raw["not_rehosted_notice"]
    if not isinstance(not_rehosted_notice, str) or not not_rehosted_notice:
        raise CatalogMetaError("upstream_l1.json.not_rehosted_notice must be a non-empty string")
    not_rehosted_notice = _expand_placeholders(
        not_rehosted_notice,
        base_vars,
        context="upstream_l1.json.not_rehosted_notice",
    )
    upstream_vars = {
        **base_vars,
        "UPSTREAM_L1_NOT_REHOSTED": not_rehosted_notice,
    }
    public_l1_source_meta = _parse_table_meta_map(
        upstream_raw["sources"],
        variables=upstream_vars,
        publishers=publishers,
        expected_hosted_parquet=False,
        expected_layer="source",
        context="upstream_l1.json.sources",
    )

    undeclared = set(publishers) - set(public_table_meta) - set(public_l1_source_meta)
    if undeclared:
        raise CatalogMetaError(f"publishers.json names unknown tables: {sorted(undeclared)}")

    overlap_tables = set(public_table_meta) & set(public_l1_source_meta)
    if overlap_tables:
        raise CatalogMetaError(
            f"Tables appear in both tables.json and upstream_l1.json: {sorted(overlap_tables)}"
        )
    overlap_aliases = {m.alias for m in public_table_meta.values()} & {
        m.alias for m in public_l1_source_meta.values()
    }
    if overlap_aliases:
        raise CatalogMetaError(
            f"Aliases overlap between tables.json and upstream_l1.json: {sorted(overlap_aliases)}"
        )
    overlap_catalog_ids = {m.catalog_id for m in public_table_meta.values()} & {
        m.catalog_id for m in public_l1_source_meta.values()
    }
    if overlap_catalog_ids:
        raise CatalogMetaError(
            f"catalog_id values overlap between tables.json and upstream_l1.json: "
            f"{sorted(overlap_catalog_ids)}"
        )

    all_public_catalog_meta: dict[str, PublicTableMeta] = {
        **public_table_meta,
        **public_l1_source_meta,
    }

    relationships_raw = _require_exact_keys(
        _read_json(root / "relationships.json", root_resolved=root_resolved),
        frozenset({"base", "episodes", "government"}),
        context="relationships.json",
    )
    public_relationships = _parse_dict_tuple(
        relationships_raw["base"], context="relationships.json.base"
    )
    episode_relationships = _parse_dict_tuple(
        relationships_raw["episodes"], context="relationships.json.episodes"
    )
    government_relationships = _parse_dict_tuple(
        relationships_raw["government"], context="relationships.json.government"
    )
    seen_relationship_ids: set[str] = set()
    for section, rels in (
        ("relationships.json.base", public_relationships),
        ("relationships.json.episodes", episode_relationships),
        ("relationships.json.government", government_relationships),
    ):
        for idx, rel in enumerate(rels):
            rel_id = rel.get("id")
            if not isinstance(rel_id, str) or not rel_id:
                raise CatalogMetaError(f"{section}[{idx}].id must be a non-empty string")
            if rel_id in seen_relationship_ids:
                raise CatalogMetaError(f"Duplicate relationship id in {section}: {rel_id!r}")
            seen_relationship_ids.add(rel_id)

    derivations_raw = _require_exact_keys(
        _read_json(root / "derivations.json", root_resolved=root_resolved),
        frozenset({"base", "episodes"}),
        context="derivations.json",
    )
    public_derivations = _parse_str_dict_tuple(
        derivations_raw["base"], context="derivations.json.base"
    )
    episode_derivations = _parse_str_dict_tuple(
        derivations_raw["episodes"], context="derivations.json.episodes"
    )

    lookup_keys_raw = _require_exact_keys(
        _read_json(root / "lookup_keys.json", root_resolved=root_resolved),
        frozenset({"base", "episodes"}),
        context="lookup_keys.json",
    )
    public_lookup_keys = _parse_dict_tuple(
        lookup_keys_raw["base"], context="lookup_keys.json.base"
    )
    episode_lookup_keys = _parse_dict_tuple(
        lookup_keys_raw["episodes"], context="lookup_keys.json.episodes"
    )

    search_source_map_raw = _read_json(root / "search_source_map.json", root_resolved=root_resolved)
    if not isinstance(search_source_map_raw, dict) or not search_source_map_raw:
        raise CatalogMetaError("search_source_map.json must be a non-empty JSON object")
    public_search_source_map: dict[str, dict[str, Any]] = {}
    for source_name, spec in search_source_map_raw.items():
        if not isinstance(source_name, str) or not source_name:
            raise CatalogMetaError(f"Invalid search source key: {source_name!r}")
        if not isinstance(spec, dict):
            raise CatalogMetaError(f"search_source_map.json[{source_name!r}] must be a JSON object")
        public_search_source_map[source_name] = spec

    read_presets_raw = _read_json(root / "read_presets.json", root_resolved=root_resolved)
    public_read_presets = _parse_dict_tuple(read_presets_raw, context="read_presets.json")
    seen_preset_ids: set[str] = set()
    for idx, preset in enumerate(public_read_presets):
        preset_id = preset.get("id")
        if not isinstance(preset_id, str) or not preset_id:
            raise CatalogMetaError(f"read_presets.json[{idx}].id must be a non-empty string")
        if preset_id in seen_preset_ids:
            raise CatalogMetaError(f"Duplicate read preset id: {preset_id!r}")
        seen_preset_ids.add(preset_id)

    recipes_raw = _read_json(root / "recipes.json", root_resolved=root_resolved)
    public_recipe_specs = _parse_recipes(
        recipes_raw,
        meta_dir=root,
        meta_dir_resolved=root_resolved,
    )

    return CatalogMeta(
        public_table_meta=public_table_meta,
        upstream_l1_not_rehosted=not_rehosted_notice,
        public_l1_source_meta=public_l1_source_meta,
        allowed_public_l1_table_names=frozenset(public_l1_source_meta),
        all_public_catalog_meta=all_public_catalog_meta,
        all_public_catalog_table_names=frozenset(all_public_catalog_meta),
        public_relationships=public_relationships,
        episode_relationships=episode_relationships,
        government_relationships=government_relationships,
        public_recipe_specs=public_recipe_specs,
        public_recipe_ids=frozenset(spec["id"] for spec in public_recipe_specs),
        public_derivations=public_derivations,
        episode_derivations=episode_derivations,
        public_lookup_keys=public_lookup_keys,
        episode_lookup_keys=episode_lookup_keys,
        public_search_source_map=public_search_source_map,
        public_read_presets=public_read_presets,
        statutory_boundaries_disclosure=statutory_boundaries_disclosure,
        public_boundaries=public_boundaries,
    )
