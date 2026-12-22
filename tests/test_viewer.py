"""Unit and live-viewer tests for Option 1 Entity Profile UI (discovery, theme, viewer config)."""

from __future__ import annotations

from hashlib import sha256
import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import time
from types import SimpleNamespace
from typing import Any
from urllib.error import HTTPError
from urllib.parse import unquote, urlparse
from urllib.request import ProxyHandler, Request, build_opener

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.build import (
    CATALOG_URN,
    MATERIALIZED_RECIPE_IDS,
    SEED_OBSERVED_AT,
    build_seed_release,
    write_catalog_declarations,
)
from spicyentities.discovery import (
    DISCOVERY_EXTENSION,
    GUIDE_ID,
    PROFILE_RECIPE_IDS,
    PROFILE_WORKFLOW_SPECS,
    VERSION_ROW_ACTIONS,
    DatasetDiscoveryMeta,
    build_discovery,
    profile_recipes,
)
from spicyentities.paths import DATAMAP_ROOT
from spicyentities.viewer import VIEWER_DOCSPEC_LIMITS, VIEWER_THEME_PATH, configure_viewer, main as viewer_main

HEX_COLOR_RE = re.compile(r"^#[0-9a-fA-F]{6}$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
PLACEHOLDER_RE = re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)")
DECAYING_PROSE_PATTERNS = (
    re.compile(r"\b\d{1,3}(?:,\d{3})+\s+(?:rows|records|hearings|bills|documents|filings|dockets)\b", re.IGNORECASE),
    re.compile(r"\b[0-9a-f]{64}\b"),
    re.compile(r"\b(?:as of|measured on)\s+\d{4}-\d{2}-\d{2}\b", re.IGNORECASE),
)

EXPECTED_ROW_ACTION_COUNTS: dict[str, int] = {
    "linked/people": 8,
    "answers/person-crosswalk": 8,
    "linked/organizations": 8,
    "answers/organization-crosswalk": 8,
    "linked/entity-identifiers": 2,
    "answers/projected-relationships": 4,
    "answers/entity-resolution": 5,
    "linked/entity-lifecycle-events": 5,
    "linked/review-queue": 1,
}


def _load_datamap_schemas() -> tuple[dict[str, DatasetDiscoveryMeta], dict[str, dict[str, dict]]]:
    """Read all 38 datasets and their ODCS property maps directly from datamap/."""
    root = json.loads((DATAMAP_ROOT / "project.ddk.json").read_bytes())
    metas: dict[str, DatasetDiscoveryMeta] = {}
    props_by_alias: dict[str, dict[str, dict]] = {}
    for layer, entry in sorted(root["imports"].items()):
        sub_path = DATAMAP_ROOT / entry["path"]
        sub_doc = json.loads(sub_path.read_bytes())
        for name, art in sorted(sub_doc["artifacts"].items()):
            if art.get("kind") != "dataset":
                continue
            alias = f"{layer}/{name}"
            contract_path = sub_path.parent / art["path"]
            contract_bytes = contract_path.read_bytes()
            contract = json.loads(contract_bytes)
            table, = (obj for obj in contract["schema"] if obj["id"] == art["object"])
            digest = sha256(alias.encode("utf-8")).hexdigest()[:16]
            metas[alias] = DatasetDiscoveryMeta(
                alias=alias,
                dataset_id=art["catalogId"],
                contract_id=contract["id"],
                contract_version=contract["version"],
                object_id=art["object"],
                source_sha256=sha256(contract_bytes).hexdigest(),
                version_id=f"urn:spicyentities:version:{alias.replace('/', ':')}:{digest}",
                representation_id=f"urn:spicyentities:representation:{alias.replace('/', ':')}:{digest}",
            )
            props_by_alias[alias] = {prop["name"]: prop for prop in table["properties"]}
    return metas, props_by_alias


def _resolve_ref(ref: str, namespace: str) -> str:
    return ref[1:] if ref.startswith("/") else f"{namespace}/{ref}" if namespace else ref


def _iter_strings(node):
    if isinstance(node, str):
        yield node
    elif isinstance(node, dict):
        for value in node.values():
            yield from _iter_strings(value)
    elif isinstance(node, list):
        for item in node:
            yield from _iter_strings(item)


# ---------------------------------------------------------------------------
# Fast Offline Unit Tests
# ---------------------------------------------------------------------------


def test_viewer_theme_matches_ddk_schema() -> None:
    """viewer/theme.json adheres strictly to data-design-kit parseViewerTheme() constraints."""
    assert VIEWER_THEME_PATH.is_file()
    theme = json.loads(VIEWER_THEME_PATH.read_bytes())
    assert set(theme) == {"brand", "colors", "fonts", "layout"}

    brand = theme["brand"]
    assert set(brand) == {"name", "mark", "tagline"}
    assert brand["name"] == "SpicyEntities"
    assert brand["mark"] == "s/e"
    assert 1 <= len(brand["name"]) <= 64
    assert 1 <= len(brand["mark"]) <= 8
    assert 1 <= len(brand["tagline"]) <= 100
    assert all(not re.search(r"[\u0000-\u001f\u007f]", val) for val in brand.values())

    colors = theme["colors"]
    assert set(colors) == {
        "accent",
        "accentHover",
        "ink",
        "muted",
        "line",
        "paper",
        "sidebar",
        "surface",
        "soft",
        "selected",
    }
    for key, val in colors.items():
        assert isinstance(val, str) and HEX_COLOR_RE.fullmatch(val), f"Invalid hex color for {key}: {val!r}"

    assert set(theme["fonts"]) == {"ui", "reading"}
    assert theme["fonts"]["ui"] in {"system", "inter", "humanist"}
    assert theme["fonts"]["reading"] in {"serif", "ui"}

    assert set(theme["layout"]) == {"sidebarWidth"}
    assert isinstance(theme["layout"]["sidebarWidth"], int)
    assert 220 <= theme["layout"]["sidebarWidth"] <= 320


def test_profile_recipes_declared_in_answers_and_sql_exists() -> None:
    """All 16 profile recipes live in answers/project.ddk.json with string-only params and valid SQL."""
    root_doc = json.loads((DATAMAP_ROOT / "project.ddk.json").read_bytes())
    assert DISCOVERY_EXTENSION not in root_doc.get("extensions", {})
    assert "recipes" not in root_doc.get("catalog", {})

    answers_doc = json.loads((DATAMAP_ROOT / "answers/project.ddk.json").read_bytes())
    declared = answers_doc["catalog"]["recipes"]
    assert len(declared) == 6 + 16
    assert declared[6:] == profile_recipes()

    extracted_doc = json.loads((DATAMAP_ROOT / "extracted/project.ddk.json").read_bytes())
    all_ids = [r["id"] for r in extracted_doc["catalog"]["recipes"]] + [r["id"] for r in declared]
    assert len(all_ids) == 23
    assert set(all_ids) == MATERIALIZED_RECIPE_IDS | PROFILE_RECIPE_IDS

    for spec, recipe in zip(PROFILE_WORKFLOW_SPECS, declared[6:], strict=True):
        assert recipe["id"] == spec.recipe_id
        assert recipe["dialect"] == "datafusion"
        sql_path = DATAMAP_ROOT / "answers" / recipe["sql"]
        assert sql_path.is_file(), f"Missing SQL file: {sql_path}"
        sql_text = sql_path.read_text(encoding="utf-8")
        assert sql_text.strip()

        params = recipe["parameters"]
        assert params["type"] == "object"
        assert params["additionalProperties"] is False
        props = params["properties"]
        assert "as_of" not in props
        assert list(props) == recipe["parameterOrder"] == params["required"]
        for name, prop in props.items():
            assert prop["type"] == "string", f"Recipe {recipe['id']} param {name} must be string"

        placeholders = set(PLACEHOLDER_RE.findall(sql_text))
        assert placeholders == set(props), f"SQL placeholders {placeholders} != declared params {set(props)} in {recipe['id']}"

        result_alias = _resolve_ref(recipe["resultDataset"], "answers")
        input_aliases = [_resolve_ref(ref, "answers") for ref in recipe["inputs"].values()]
        assert input_aliases.count(result_alias) == 1, (
            f"Recipe {recipe['id']} must bind resultDataset {result_alias!r} exactly once in inputs for workflowResultBinding"
        )


def test_witness_default_requires_a_public_decision_and_a_public_person() -> None:
    from spicyentities.discovery import _derive_workflow_defaults

    rows = {
        "linked/people": [
            {"person_id": key, "canonical_name": key, "audience": "internal_evidence_only" if key == "p2" else "publishable"}
            for key in ("p0", "p1", "p2", "p3")
        ],
        "linked/entity-identifiers": [
            {"entity_kind": "person", "source_system": "ct_witness_appearance", "source_identifier": key, "person_id": key}
            for key in ("p0", "p1", "p2", "p3")
        ],
        "answers/witness-appearance-decisions": [
            {"witness_key": "p1", "audience": "internal_evidence_only"},
            {"witness_key": "p2", "audience": "publishable"},
            {"witness_key_current": "p3", "audience": "publishable"},
        ],
    }
    assert _derive_workflow_defaults(rows)["entity-witness-appearances-by-id"] == {"entity_id": "p3"}


def test_history_example_uses_an_agency_with_a_local_event() -> None:
    from spicyentities.discovery import _derive_workflow_defaults

    rows = {
        "linked/entity-identifiers": [
            {"entity_kind": "organization", "source_system": "federal_agencies", "source_identifier": slug, "org_id": key}
            for key, slug in (("epa", "environmental-protection-agency"), ("cms", "centers-for-medicare-medicaid-services"))
        ],
        "linked/organization-history": [{"org_id": "cms"}],
    }
    defaults = _derive_workflow_defaults(rows)
    assert defaults["organization-history-by-id"] == {"entity_id": "cms"}
    assert defaults["organization-by-id"] == {"entity_id": "epa"}


def test_discovery_extension_satisfies_ddk_viewer_invariants() -> None:
    """Offline parity check mirroring DDK viewer schema.ts, index.ts, and validWorkflows()."""
    metas, props_by_alias = _load_datamap_schemas()
    assert len(metas) == 44

    owner_record = {"uri": "file:///var/empty/seed-manifest.json", "sha256": "a" * 64}
    sample_rows = {
        "linked/people": [{"person_id": "person:2d5a62b3d50d73fa", "canonical_name": "Charles E. Schumer", "audience": "publishable"}],
        "linked/organizations": [{"org_id": "org:a8f7781fd854b9f5", "canonical_name": "Environmental Protection Agency", "audience": "publishable"}],
        "linked/entity-identifiers": [
            {"entity_kind": "person", "source_system": "bioguide", "source_identifier": "S000148", "person_id": "person:2d5a62b3d50d73fa", "org_id": None},
            {"entity_kind": "organization", "source_system": "federal_agencies", "source_identifier": "environmental-protection-agency", "person_id": None, "org_id": "org:a8f7781fd854b9f5"},
        ],
        "linked/entity-lifecycle-events": [{"entity_id": "org:eb644693988cf89b"}],
        "linked/entity-redirects": [{"superseded_id": "org:1111111111111111", "current_id": "org:eb644693988cf89b"}],
        "linked/review-queue": [{"entity_kind": "organization", "left_source_system": "federal_agencies", "left_source_identifier": "environmental-protection-agency", "disposition": "held"}],
        "original/acquisitions": [{"sha256": "b" * 64}],
    }
    discovery = build_discovery(
        metas,
        owner_record=owner_record,
        reviewed_on=SEED_OBSERVED_AT[:10],
        rows_by_alias=sample_rows,
    )

    assert set(discovery) == {"schemaVersion", "records", "workflows", "guides"}
    assert discovery["schemaVersion"] == 1

    encoded = json.dumps(discovery).encode("utf-8")
    assert len(encoded) < 512 * 1024, f"Discovery payload exceeds 512 KiB viewer cap: {len(encoded)} bytes"

    # Workflows checks (<= 16 cap, entry lookups first, #1 single-param for search handoff)
    workflows = discovery["workflows"]
    assert len(workflows) == 16 <= 16
    assert [w["id"].rsplit(":", 1)[1] for w in workflows[:4]] == [
        "find-people-by-name",
        "find-organizations-by-name",
        "find-by-identifier",
        "find-by-system-and-id",
    ]
    recipes_by_id = {r["id"]: r for r in profile_recipes()}
    first_recipe = recipes_by_id[workflows[0]["recipeId"]]
    assert list(first_recipe["parameters"]["properties"]) == ["name_query"]

    seen_wf_ids: set[str] = set()
    wf_by_id: dict[str, dict] = {}
    dataset_by_id = {meta.dataset_id: meta for meta in metas.values()}
    version_by_id = {meta.version_id: meta for meta in metas.values()}
    for wf in workflows:
        assert wf["id"] not in seen_wf_ids
        seen_wf_ids.add(wf["id"])
        wf_by_id[wf["id"]] = wf
        recipe = recipes_by_id[wf["recipeId"]]
        assert set(wf["bindings"]) == set(recipe["inputs"])
        for input_name, binding in wf["bindings"].items():
            expected_alias = _resolve_ref(recipe["inputs"][input_name], "answers")
            meta = metas[expected_alias]
            assert binding == {
                "datasetId": meta.dataset_id,
                "versionId": meta.version_id,
                "representationId": meta.representation_id,
            }
        result_meta = metas[_resolve_ref(recipe["resultDataset"], "answers")]
        result_matches = [b for b in wf["bindings"].values() if b["datasetId"] == result_meta.dataset_id]
        assert len(result_matches) == 1
        param_props = recipe["parameters"]["properties"]
        for k, v in wf.get("defaults", {}).items():
            assert k in param_props and isinstance(v, str) and v.strip()

    # Records checks (dataset and version targets, unique target keys, rowAction caps & ODCS string columns)
    records = discovery["records"]
    assert len(records) == 44 + 9 <= 1024
    seen_targets: set[tuple[str, str]] = set()
    version_action_counts: dict[str, int] = {}
    for rec in records:
        target = rec["target"]
        kind = target["kind"]
        key = target["datasetId"] if kind == "dataset" else target["versionId"]
        assert (kind, key) not in seen_targets, f"Duplicate target record: {(kind, key)}"
        seen_targets.add((kind, key))

        if kind == "dataset":
            meta = dataset_by_id[target["datasetId"]]
            assert target["definition"] == {
                "contractId": meta.contract_id,
                "version": meta.contract_version,
                "object": meta.object_id,
                "sourceSha256": meta.source_sha256,
            }
            assert "rowActions" not in rec
        else:
            assert kind == "version"
            meta = version_by_id[target["versionId"]]
            assert target["datasetId"] == meta.dataset_id
            actions = rec["rowActions"]
            assert 1 <= len(actions) <= 8
            version_action_counts[meta.alias] = len(actions)
            props = props_by_alias[meta.alias]
            seen_action_ids: set[str] = set()
            for action in actions:
                assert action["id"] not in seen_action_ids
                seen_action_ids.add(action["id"])
                assert action["kind"] == "recipe"
                if "when" in action:
                    when_field = action["when"]["field"]
                    assert when_field in props
                    assert "items" not in props[when_field] and "properties" not in props[when_field]
                wf = wf_by_id[action["workflowId"]]
                recipe = recipes_by_id[wf["recipeId"]]
                assert isinstance(action["parameters"], dict) and action["parameters"]
                required_params = set(recipe["parameters"]["required"])
                assert required_params <= set(action["parameters"])
                assert set(action["parameters"]) <= set(recipe["parameters"]["properties"])
                for param_name, col_name in action["parameters"].items():
                    assert col_name in props, f"{meta.alias}.{action['id']} maps missing column {col_name!r}"
                    col_def = props[col_name]
                    assert col_def.get("logicalType") == "string", (
                        f"{meta.alias}.{action['id']} column {col_name!r} must be string, got {col_def.get('logicalType')!r}"
                    )
                    assert "items" not in col_def and "properties" not in col_def

    assert version_action_counts == EXPECTED_ROW_ACTION_COUNTS
    assert sum(version_action_counts.values()) == 49
    assert set(VERSION_ROW_ACTIONS) == set(EXPECTED_ROW_ACTION_COUNTS)

    # Guide checks
    guides = discovery["guides"]
    assert len(guides) == 1
    guide = guides[0]
    assert guide["id"] == GUIDE_ID
    assert DATE_RE.fullmatch(guide["reviewedOn"])
    assert guide["evidence"] == [{"label": "Release manifest and input pins", "record": owner_record}]
    assert len(guide["links"]) == 16
    for link in guide["links"]:
        assert link["target"]["kind"] == "recipe"
        assert link["target"]["recipeId"] in recipes_by_id

    # Prose policy hygiene: no decaying-fact counts/digests/dates in prose text fields
    for text in _iter_strings({"guides": guides, "cautions": [r.get("cautions") for r in records]}):
        if re.fullmatch(r"[0-9a-f]{64}", text):
            continue  # record.sha256 field
        for pattern in DECAYING_PROSE_PATTERNS:
            assert not pattern.search(text), f"Decaying-fact prose pattern matched: {text!r}"


class _DiscoveryStubBackend:
    """Minimal backend double that verifies staged project discovery without DocSpec."""

    def check_project(self, *_args, **_kwargs):
        return {"decision": "passed"}

    def load_project(self, project_path: Path, **_kwargs):
        projects, artifacts = {}, {}

        def load(path: Path, namespace: str = "") -> None:
            value = json.loads(path.read_bytes())
            projects[namespace] = SimpleNamespace(path=path, value=value)
            for name, registration in value["artifacts"].items():
                if registration["kind"] == "dataset":
                    contract = json.loads((path.parent / registration["path"]).read_bytes())
                    schema, = (obj for obj in contract["schema"] if obj["id"] == registration["object"])
                    alias = f"{namespace}/{name}" if namespace else name
                    artifacts[alias] = SimpleNamespace(alias=alias, kind="dataset", selected=schema, effective=schema)
            for name, entry in value["imports"].items():
                load(path.parent / entry["path"], f"{namespace}/{name}" if namespace else name)

        def resolve(reference: str, namespace: str, kind: str):
            alias = _resolve_ref(reference, namespace)
            artifact = artifacts[alias]
            assert artifact.kind == kind
            return artifact

        load(project_path)
        return SimpleNamespace(projects=projects, artifacts=artifacts, resolve=resolve)

    def odcs_schema_to_pyarrow(self, schema, pa_module):
        return pa_module.schema([("probe", pa_module.int64())])

    def compile_quality_counters(self, schema, table_name):
        return {"queries": [], "rules": []}

    def execute_job(self, *args, job_spec, **kwargs):
        for output in job_spec["outputs"]:
            pq.write_table(pa.table({"probe": [1]}), output["path"])
        return {"status": "succeeded"}

    def build_catalog(self, project_path: Path, *, metadata: Path, output: Path, **_kwargs):
        output.mkdir()
        inventory = self.load_project(project_path)
        root_doc = inventory.projects[""].value
        recipes, files = [], []
        for namespace, document in inventory.projects.items():
            for declaration in document.value.get("catalog", {}).get("recipes", ()):
                digest = sha256((document.path.parent / declaration["sql"]).read_bytes()).hexdigest()
                recipes.append({
                    "id": declaration["id"],
                    "sql": digest,
                    "resultDataset": inventory.resolve(declaration["resultDataset"], namespace, "dataset").alias,
                    "inputs": {
                        name: inventory.resolve(ref, namespace, "dataset").alias
                        for name, ref in declaration["inputs"].items()
                    },
                })
                files.append({"path": digest, "sha256": digest})
        payload = {
            "id": root_doc.get("catalog", {}).get("id"),
            "recipes": recipes,
            "files": files,
            "rootExtensions": root_doc.get("extensions", {}),
        }
        (output / "catalog.ddk.json").write_text(json.dumps(payload), encoding="utf-8")
        (output / "catalog.lock.json").write_bytes(metadata.read_bytes())
        return {"decision": "passed"}

    def export_frozen_catalog_release(self, catalog_dir: Path, **kwargs):
        return SimpleNamespace(
            lock_sha256=kwargs["expected_lock_sha256"],
            catalog_sha256=sha256((catalog_dir / "catalog.ddk.json").read_bytes()).hexdigest(),
            catalog=json.loads((catalog_dir / "catalog.ddk.json").read_bytes()),
        )


def test_staged_project_receives_discovery_without_mutating_source_datamap(tmp_path: Path) -> None:
    """build_seed_release stages a copy of datamap/ and injects discovery only into the staged root project."""
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    source_project = write_catalog_declarations(tmp_path / "source-datamap")
    before_bytes = source_project.read_bytes()

    result = build_seed_release(
        tmp_path / "catalog",
        data_dir=tmp_path / "data",
        project_path=source_project,
        backend=_DiscoveryStubBackend(),
        docspec=fake_docspec,
        first_release=True,
        fixture_only=True,
    )

    assert source_project.read_bytes() == before_bytes
    assert DISCOVERY_EXTENSION not in json.loads(before_bytes).get("extensions", {})

    staged_project = result.data_dir / "project/project.ddk.json"
    assert staged_project.is_file()
    staged_doc = json.loads(staged_project.read_bytes())
    discovery = staged_doc["extensions"][DISCOVERY_EXTENSION]
    assert discovery["schemaVersion"] == 1
    assert len(discovery["workflows"]) == 16
    assert len(discovery["records"]) == 44 + 9
    assert len(discovery["guides"]) == 1

    manifest_path = result.data_dir / "seed-manifest.json"
    expected_record = {
        "uri": manifest_path.as_uri(),
        "sha256": sha256(manifest_path.read_bytes()).hexdigest(),
    }
    assert discovery["guides"][0]["evidence"] == [{"label": "Release manifest and input pins", "record": expected_record}]

    # Verify version bindings in discovery match the exact built release bindings
    find_people = discovery["workflows"][0]
    assert find_people["id"] == "urn:spicyentities:workflow:find-people-by-name"
    assert find_people["bindings"]["people"]["versionId"] == result.bindings["linked/people"]


def test_build_refuses_missing_profile_recipe_before_staging(tmp_path: Path) -> None:
    """Removing any required profile recipe fails validation before touching output directories."""
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    project = write_catalog_declarations(tmp_path / "inputs")
    answers = project.parent / "answers/project.ddk.json"
    doc = json.loads(answers.read_bytes())
    doc["catalog"]["recipes"] = [
        r for r in doc["catalog"]["recipes"] if r["id"] != "urn:spicyentities:recipe:find-people-by-name"
    ]
    answers.write_text(json.dumps(doc), encoding="utf-8")

    with pytest.raises(ValueError, match="Missing profile recipes.*find-people-by-name"):
        build_seed_release(
            tmp_path / "catalog",
            project_path=project,
            backend=_DiscoveryStubBackend(),
            docspec=fake_docspec,
            first_release=True,
        )
    assert not (tmp_path / "catalog").exists()


def _make_stub_viewer_release(
    root: Path,
    *,
    catalog_id: str = CATALOG_URN,
    summary_overrides: dict[str, Any] | None = None,
    write_summary: bool = True,
    manifest_scope: str = "Selected example rows.",
) -> dict[str, Any]:
    """Create a minimal stub generation directory (catalog/, data/, docspec) for offline viewer tests."""
    gen = root / "generation"
    catalog_dir = gen / "catalog"
    data_dir = gen / "data"
    catalog_dir.mkdir(parents=True)
    data_dir.mkdir(parents=True)

    lock_bytes = b'{"catalog":"stub"}\n'
    (catalog_dir / "catalog.lock.json").write_bytes(lock_bytes)
    lock_sha = sha256(lock_bytes).hexdigest()

    manifest_path = data_dir / "seed-manifest.json"
    manifest_bytes = json.dumps({"scope": manifest_scope}).encode("utf-8")
    manifest_path.write_bytes(manifest_bytes)
    manifest_sha = sha256(manifest_bytes).hexdigest()

    if write_summary:
        summary: dict[str, Any] = {
            "catalogId": CATALOG_URN,
            "lockSha256": lock_sha,
            "generationCatalogDir": str(catalog_dir.resolve()),
            "generationDataDir": str(data_dir.resolve()),
        }
        if summary_overrides:
            summary.update(summary_overrides)
        (data_dir / "release-summary.json").write_text(json.dumps(summary), encoding="utf-8")

    fake_docspec = root / "fake-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    captured_catalog = {
        "id": catalog_id,
        "releases": [
            {
                "id": "urn:spicyentities:release:stub",
                "record": {"uri": manifest_path.resolve().as_uri(), "sha256": manifest_sha},
            }
        ],
    }

    def fake_load_catalog_artifacts(path: Path, *, expected_lock_sha256: str, audience: str):
        assert Path(path) == catalog_dir.resolve()
        assert expected_lock_sha256 == lock_sha
        assert audience == "local"
        return SimpleNamespace(catalog=captured_catalog)

    return {
        "catalog_dir": catalog_dir,
        "data_dir": data_dir,
        "lock_sha": lock_sha,
        "manifest_path": manifest_path,
        "manifest_sha": manifest_sha,
        "docspec": fake_docspec,
        "docspec_sha": sha256(fake_docspec.read_bytes()).hexdigest(),
        "loader": fake_load_catalog_artifacts,
    }


def test_configure_viewer_offline_happy_path_and_python_symlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """configure_viewer validates pins, resolves catalog/data symlinks, and keeps venv python symlink un-dereferenced."""
    stub = _make_stub_viewer_release(tmp_path)
    monkeypatch.setattr("ddk.catalog_delivery.load_catalog_artifacts", stub["loader"])

    cat_link = tmp_path / "catalog-selector"
    data_link = tmp_path / "data-selector"
    cat_link.symlink_to(stub["catalog_dir"], target_is_directory=True)
    data_link.symlink_to(stub["data_dir"], target_is_directory=True)

    real_python = tmp_path / "real-python"
    real_python.write_text("#!/bin/sh\n", encoding="utf-8")
    venv_dir = tmp_path / "venv/bin"
    venv_dir.mkdir(parents=True)
    venv_python = venv_dir / "python"
    venv_python.symlink_to(real_python)
    ddk_src = tmp_path / "ddk-src"
    ddk_src.mkdir()

    out_path = tmp_path / "out/owners.json"
    evidence_dir = tmp_path / "evidence"
    result = configure_viewer(
        cat_link,
        data_link,
        out_path,
        docspec=stub["docspec"],
        evidence=evidence_dir,
        python=venv_dir / "../bin/python",
        ddk_source=ddk_src,
        catalog_id="custom-entities",
        expected_lock_sha256=stub["lock_sha"],
    )

    assert result == {
        "status": "passed",
        "owner_config": str(out_path.resolve()),
        "catalog_lock_sha256": stub["lock_sha"],
        "docspec_sha256": stub["docspec_sha"],
        "theme": str(VIEWER_THEME_PATH),
    }
    assert (evidence_dir / "native-receipts").is_dir()

    entries = json.loads(out_path.read_bytes())
    assert len(entries) == 1
    entry = entries[0]
    assert entry["id"] == "custom-entities"
    assert entry["directory"] == str(stub["catalog_dir"].resolve())
    assert entry["lockSha256"] == stub["lock_sha"]
    assert entry["docspecBinary"] == str(stub["docspec"].resolve())
    assert entry["docspecSha256"] == stub["docspec_sha"]
    assert entry["docspecLimits"] == VIEWER_DOCSPEC_LIMITS
    assert entry["permittedRoots"] == sorted({
        str(stub["catalog_dir"].resolve()),
        str(stub["data_dir"].resolve()),
        str(evidence_dir.resolve()),
    })
    assert entry["retainReceiptsDir"] == str((evidence_dir / "native-receipts").resolve())
    # os.path.abspath normalizes `..` without dereferencing the venv python symlink to real_python.
    assert entry["localSql"]["python"] == os.path.abspath(venv_python)
    assert entry["localSql"]["python"] != os.path.abspath(real_python)
    assert entry["localSql"]["pythonPath"] == [str(ddk_src.resolve())]


def test_configure_viewer_offline_defaults_data_dir_to_sibling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When data_dir is None, configure_viewer resolves sibling catalog.parent / 'data'."""
    stub = _make_stub_viewer_release(tmp_path)
    monkeypatch.setattr("ddk.catalog_delivery.load_catalog_artifacts", stub["loader"])

    cat_link = tmp_path / "selected-catalog"
    cat_link.symlink_to(stub["catalog_dir"], target_is_directory=True)

    out_path = tmp_path / "owners.json"
    result = configure_viewer(
        cat_link,
        None,
        out_path,
        docspec=stub["docspec"],
        evidence=tmp_path / "evidence",
    )
    assert result["status"] == "passed"
    entry, = json.loads(out_path.read_bytes())
    assert str(stub["data_dir"].resolve()) in entry["permittedRoots"]
    assert "python" not in entry["localSql"]
    assert "pythonPath" not in entry["localSql"]


def test_configure_viewer_offline_refusals(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """configure_viewer refuses lock mismatch, release-summary mismatches, wrong catalog.id, and manifest drift."""
    # 1. Expected lock pin mismatch
    stub = _make_stub_viewer_release(tmp_path / "case-lock")
    monkeypatch.setattr("ddk.catalog_delivery.load_catalog_artifacts", stub["loader"])
    with pytest.raises(ValueError, match="Catalog lock SHA-256 differs from expected pin"):
        configure_viewer(
            stub["catalog_dir"], stub["data_dir"], tmp_path / "case-lock/owners.json",
            docspec=stub["docspec"], evidence=tmp_path / "case-lock/ev", expected_lock_sha256="0" * 64,
        )

    # 2. release-summary.json mismatches
    other_dir = tmp_path / "other-dir"
    other_dir.mkdir()
    summary_cases = (
        ({"catalogId": "urn:other:catalog"}, f"Release summary catalogId must be {CATALOG_URN}"),
        ({"lockSha256": "f" * 64}, "Release summary lockSha256 differs from catalog.lock.json"),
        ({"generationCatalogDir": str(other_dir)}, "Release summary catalog directory differs from catalog_dir"),
        ({"generationDataDir": str(other_dir)}, "Release summary data directory differs from data_dir"),
    )
    for idx, (override, match) in enumerate(summary_cases):
        case_dir = tmp_path / f"case-summary-{idx}"
        case_stub = _make_stub_viewer_release(case_dir, summary_overrides=override)
        monkeypatch.setattr("ddk.catalog_delivery.load_catalog_artifacts", case_stub["loader"])
        with pytest.raises(ValueError, match=match):
            configure_viewer(
                case_stub["catalog_dir"], case_stub["data_dir"], case_dir / "owners.json",
                docspec=case_stub["docspec"], evidence=case_dir / "ev",
            )

    # 3. Wrong catalog.id from load_catalog_artifacts
    wrong_id_stub = _make_stub_viewer_release(tmp_path / "case-id", catalog_id="urn:wrong:catalog")
    monkeypatch.setattr("ddk.catalog_delivery.load_catalog_artifacts", wrong_id_stub["loader"])
    with pytest.raises(ValueError, match=f"Catalog id must be {CATALOG_URN}"):
        configure_viewer(
            wrong_id_stub["catalog_dir"], wrong_id_stub["data_dir"], tmp_path / "case-id/owners.json",
            docspec=wrong_id_stub["docspec"], evidence=tmp_path / "case-id/ev",
        )

    # 4. Seed manifest tampered after catalog lock
    tampered_stub = _make_stub_viewer_release(tmp_path / "case-manifest")
    monkeypatch.setattr("ddk.catalog_delivery.load_catalog_artifacts", tampered_stub["loader"])
    tampered_stub["manifest_path"].write_bytes(b'{"scope":"tampered"}')
    with pytest.raises(ValueError, match="Seed manifest differs from pinned catalog provenance"):
        configure_viewer(
            tampered_stub["catalog_dir"], tampered_stub["data_dir"], tmp_path / "case-manifest/owners.json",
            docspec=tampered_stub["docspec"], evidence=tmp_path / "case-manifest/ev",
        )


def test_viewer_cli_main_writes_owner_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """python -m spicyentities.viewer CLI delegates to configure_viewer and prints JSON status."""
    stub = _make_stub_viewer_release(tmp_path)
    monkeypatch.setattr("ddk.catalog_delivery.load_catalog_artifacts", stub["loader"])
    out_path = tmp_path / "cli-owners.json"
    evidence_dir = tmp_path / "cli-evidence"

    rc = viewer_main([
        "--catalog", str(stub["catalog_dir"]),
        "--output", str(out_path),
        "--docspec", str(stub["docspec"]),
        "--evidence", str(evidence_dir),
        "--lock-sha256", stub["lock_sha"],
    ])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "passed"
    assert payload["catalog_lock_sha256"] == stub["lock_sha"]
    assert out_path.is_file()


# ---------------------------------------------------------------------------
# Live Generic DDK Viewer Integration Tests
# ---------------------------------------------------------------------------


_LOCAL_OPENER = build_opener(ProxyHandler({}))


def _http_request(url: str, body=None, headers=None) -> tuple[int, bytes, dict[str, str]]:
    req = Request(
        url,
        data=None if body is None else json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    try:
        with _LOCAL_OPENER.open(req, timeout=30) as response:
            return response.status, response.read(), dict(response.headers.items())
    except HTTPError as error:
        return error.code, error.read(), dict(error.headers.items())


@pytest.fixture(scope="module")
def live_viewer(tmp_path_factory: pytest.TempPathFactory):
    from spicyentities.ddk_backend import DdkSeedCatalogBackend

    binary = os.environ.get("DDK_DOCSPEC_BINARY")
    viewer_dir = os.environ.get("SPICYENTITIES_VIEWER_BUILD")
    assert binary and viewer_dir, "DDK_DOCSPEC_BINARY and SPICYENTITIES_VIEWER_BUILD are required"
    viewer_path = Path(viewer_dir).resolve(strict=True)
    entry = viewer_path / "dist/server/entry.mjs"
    assert entry.is_file(), f"Built Node viewer entry missing: {entry}"

    root = tmp_path_factory.mktemp("spicyentities-viewer")
    release = build_seed_release(
        root / "catalog",
        data_dir=root / "data",
        backend=DdkSeedCatalogBackend(),
        docspec=binary,
        first_release=True,
    )
    owner_config = root / "owners.json"
    configured = configure_viewer(
        release.catalog_selector,
        release.data_selector,
        owner_config,
        docspec=binary,
        evidence=root / "queries",
        python=sys.executable,
    )
    assert configured["status"] == "passed"
    assert configured["catalog_lock_sha256"] == release.lock_sha256

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    env = {k: v for k, v in os.environ.items() if not k.startswith("DDK_VIEWER_")}
    env.update(
        HOST="127.0.0.1",
        PORT=str(port),
        DDK_VIEWER_AUDIENCE="local",
        DDK_VIEWER_INCLUDE_EXAMPLES="0",
        DDK_VIEWER_APPLICATIONS="spicyentities",
        DDK_VIEWER_OWNER_CONFIG=str(owner_config),
        DDK_VIEWER_THEME_CONFIG=str(VIEWER_THEME_PATH),
    )
    node_bin = viewer_path / "node_modules/.bin/node"
    node_exe = str(node_bin) if node_bin.exists() else "node"
    log_path = root / "server.log"
    log = log_path.open("w", encoding="utf-8")
    process = subprocess.Popen(
        [node_exe, "dist/server/entry.mjs"],
        cwd=str(viewer_path),
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 45
        snapshot = None
        last_probe = ""
        while time.monotonic() < deadline:
            try:
                status, body, _ = _http_request(url + "/api/catalogs/spicyentities")
                last_probe = f"HTTP {status}: {body[:300].decode('utf-8', errors='replace')}"
                if status == 200:
                    snapshot = json.loads(body)
                    break
            except OSError as exc:
                last_probe = repr(exc)
            assert process.poll() is None, log_path.read_text(encoding="utf-8")
            time.sleep(0.15)
        assert snapshot is not None, (
            f"Viewer failed to become ready (last probe: {last_probe}):\n{log_path.read_text(encoding='utf-8')}"
        )
        project_exts = snapshot["catalog"]["extensions"]["urn:ddk:catalog:assembly"]["projectExtensions"]
        root_ext, = (row["extensions"] for row in project_exts if row["namespace"] == "")
        discovery = root_ext[DISCOVERY_EXTENSION]
        yield {
            "url": url,
            "snapshot": snapshot,
            "discovery": discovery,
            "root": root,
            "release": release,
            "viewer_path": viewer_path,
            "context": {
                "catalogId": "spicyentities",
                "catalogSha256": snapshot["identity"]["catalogSha256"],
            },
        }
    finally:
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
        log.close()


def _workflow_query(live_viewer: dict, name: str, parameters: dict[str, str], limit: int = 25) -> dict:
    workflow = next(w for w in live_viewer["discovery"]["workflows"] if w["id"] == f"urn:spicyentities:workflow:{name}")
    status, body, _ = _http_request(
        live_viewer["url"] + "/api/query",
        {
            **live_viewer["context"],
            "recipeId": workflow["recipeId"],
            "bindings": workflow["bindings"],
            "parameters": parameters,
            "limit": limit,
        },
    )
    assert status == 200, f"Workflow {name} returned HTTP {status}: {body.decode('utf-8', errors='replace')}"
    return json.loads(body)


@pytest.mark.ddk_integration("DDK_DOCSPEC_BINARY", "SPICYENTITIES_VIEWER_BUILD")
def test_live_viewer_theme_capabilities_and_zero_publisher_metadata_refusals(live_viewer: dict) -> None:
    status, body, headers = _http_request(live_viewer["url"])
    assert status == 200 and b"SpicyEntities" in body
    lower_headers = {k.lower(): v for k, v in headers.items()}
    assert "frame-ancestors 'none'" in lower_headers["content-security-policy"]
    assert lower_headers["x-content-type-options"] == "nosniff"

    status, cat_body, _ = _http_request(live_viewer["url"] + "/api/catalogs")
    assert status == 200
    assert [item["id"] for item in json.loads(cat_body)["catalogs"]] == ["spicyentities"]

    snapshot = live_viewer["snapshot"]
    assert snapshot["capabilities"]["query"] is True
    assert snapshot["capabilities"]["sql"] is True
    assert snapshot["capabilities"]["read"] is True
    assert len(snapshot["catalog"]["recipes"]) == 23

    # Run the viewer's own TypeScript publisherMetadata() and workflowResultBinding() on the live snapshot
    tsx_bin = live_viewer["viewer_path"] / "node_modules/.bin/tsx"
    if tsx_bin.exists():
        check_script = (
            "import { publisherMetadata } from './src/features/publisher-metadata/index.ts';"
            "import { workflowResultBinding } from './src/features/publisher-metadata/row-actions.ts';"
            "import { readFileSync } from 'node:fs';"
            "const snapshot = JSON.parse(readFileSync(0, 'utf8'));"
            "snapshot.definitions = snapshot.definitions ?? snapshot.catalog.extensions?.['urn:ddk:catalog:assembly']?.datasetDefinitions ?? {};"
            "const meta = publisherMetadata(snapshot);"
            "const bound = meta.workflows.map(w => ({ id: w.id, bound: Boolean(workflowResultBinding(snapshot, w)) }));"
            "const versionActions = Object.fromEntries([...meta.versions.entries()].map(([id, rec]) => [id, (rec.rowActions ?? []).length]));"
            "console.log(JSON.stringify({ refusals: meta.refusals, workflows: meta.workflows.length, guides: meta.guides.length, datasets: meta.datasets.size, versions: meta.versions.size, bound, versionActions }));"
        )
        proc = subprocess.run(
            [str(tsx_bin), "-e", check_script],
            cwd=str(live_viewer["viewer_path"]),
            input=json.dumps(snapshot).encode("utf-8"),
            capture_output=True,
            check=True,
        )
        verdict = json.loads(proc.stdout.decode("utf-8"))
        assert verdict["refusals"] == [], f"publisherMetadata refusals: {verdict['refusals']}"
        assert verdict["workflows"] == 16
        assert verdict["guides"] == 1
        assert verdict["datasets"] == 44
        assert verdict["versions"] == 9
        assert all(item["bound"] for item in verdict["bound"]), verdict["bound"]
        assert sum(verdict["versionActions"].values()) == 49


@pytest.mark.ddk_integration("DDK_DOCSPEC_BINARY", "SPICYENTITIES_VIEWER_BUILD")
def test_live_viewer_all_15_profile_workflows_and_hops(live_viewer: dict) -> None:
    # 1. Execute every single workflow with its publisher-supplied defaults
    for wf in live_viewer["discovery"]["workflows"]:
        name = wf["id"].rsplit(":", 1)[1]
        answer = _workflow_query(live_viewer, name, wf["defaults"], limit=25)
        assert answer["status"] == "ok", f"Workflow {name} failed: {answer}"
        assert len(answer["rows"]) >= 1, f"Workflow {name} returned 0 rows with default params {wf['defaults']}"

    # 2. Entry lookup -> profile section hops for Sen. Schumer (bioguide S000148)
    by_id = _workflow_query(live_viewer, "find-by-system-and-id", {"source_system": "bioguide", "source_identifier": "S000148"})
    assert len(by_id["rows"]) == 1
    schumer_id = by_id["rows"][0]["person_id"]
    assert schumer_id.startswith("person:")

    person = _workflow_query(live_viewer, "person-by-id", {"entity_id": schumer_id})
    assert [r["person_id"] for r in person["rows"]] == [schumer_id]

    ids = _workflow_query(live_viewer, "entity-identifiers-by-id", {"entity_id": schumer_id})
    assert any(r["source_system"] == "bioguide" and r["source_identifier"] == "S000148" for r in ids["rows"])

    labels = _workflow_query(live_viewer, "entity-labels-by-id", {"entity_id": schumer_id})
    assert len(labels["rows"]) >= 1

    judgements = _workflow_query(live_viewer, "entity-judgements-by-id", {"entity_id": schumer_id})
    assert len(judgements["rows"]) >= 1

    connections = _workflow_query(live_viewer, "entity-connections-by-id", {"entity_id": schumer_id})
    assert len(connections["rows"]) >= 1

    # 3. Entry lookup -> lifecycle/resolution/label hops for CMS (HCFA -> CMS rename)
    cms_lookup = _workflow_query(
        live_viewer,
        "find-by-system-and-id",
        {"source_system": "federal_agencies", "source_identifier": "centers-for-medicare-medicaid-services"},
    )
    assert len(cms_lookup["rows"]) == 1
    cms_id = cms_lookup["rows"][0]["org_id"]
    cms_lifecycle = _workflow_query(live_viewer, "entity-lifecycle-by-id", {"entity_id": cms_id})
    assert any(r["event_kind"] == "renamed" and r["effective_on"] == "2001-06-29" for r in cms_lifecycle["rows"])
    cms_resolution = _workflow_query(live_viewer, "entity-resolution-by-id", {"entity_id": cms_id})
    assert any(r["entity_id"] == cms_id and r["resolution_status"] == "current" for r in cms_resolution["rows"])

    # 4. Review queue -> acquisition custody hop
    review_wf = next(w for w in live_viewer["discovery"]["workflows"] if w["id"].endswith(":entity-review-queue-by-id"))
    queue_rows = _workflow_query(live_viewer, "entity-review-queue-by-id", review_wf["defaults"])["rows"]
    assert queue_rows
    acq = _workflow_query(live_viewer, "source-acquisitions-by-sha256", {"source_sha256": queue_rows[0]["source_sha256"]})
    assert acq["status"] == "ok" and len(acq["rows"]) >= 1
    assert acq["rows"][0]["sha256"] == queue_rows[0]["source_sha256"]

    # 5. Unknown keys, LIKE wildcards (STRPOS literal matching), & SQL-injection payloads stay safely empty
    for name, params in (
        ("find-people-by-name", {"name_query": "NO_SUCH_PERSON_ZZZ_99999"}),
        ("find-people-by-name", {"name_query": "%"}),
        ("find-organizations-by-name", {"name_query": "NO_SUCH_ORG_%_ZZZ"}),
        ("find-by-identifier", {"source_identifier": "S000148' OR '1'='1"}),
        ("person-by-id", {"entity_id": "person:0000000000000000"}),
    ):
        empty = _workflow_query(live_viewer, name, params)
        assert empty["status"] == "ok" and empty["rows"] == [], (name, empty)


@pytest.mark.ddk_integration("DDK_DOCSPEC_BINARY", "SPICYENTITIES_VIEWER_BUILD")
def test_live_viewer_existing_answer_recipes_preserve_date_columns(live_viewer: dict) -> None:
    catalog = live_viewer["snapshot"]["catalog"]
    recipe = next(r for r in catalog["recipes"] if r["id"] == "urn:spicyentities:recipe:person-crosswalk")
    datasets = {d["alias"]: d for d in catalog["datasets"]}
    versions = {v["dataset"]: v for v in catalog["versions"]}
    reps = {r["version"]: r for r in catalog["representations"]}
    bindings = {}
    for input_name, alias in recipe["inputs"].items():
        ds = datasets[alias]
        ver = versions[alias]
        bindings[input_name] = {
            "datasetId": ds["id"],
            "versionId": ver["id"],
            "representationId": reps[ver["id"]]["id"],
        }
    status, body, _ = _http_request(
        live_viewer["url"] + "/api/query",
        {
            **live_viewer["context"],
            "recipeId": recipe["id"],
            "bindings": bindings,
            "parameters": {"as_of": SEED_OBSERVED_AT[:10]},
            "limit": 5,
        },
    )
    assert status == 200, body.decode("utf-8", errors="replace")
    answer = json.loads(body)
    assert answer["status"] == "ok" and len(answer["rows"]) == 5
    assert all(row["as_of"] == SEED_OBSERVED_AT[:10] for row in answer["rows"])


@pytest.mark.ddk_integration("DDK_DOCSPEC_BINARY", "SPICYENTITIES_VIEWER_BUILD")
def test_live_viewer_evidence_manifest_and_retained_query_receipt(live_viewer: dict) -> None:
    manifest_record = live_viewer["discovery"]["guides"][0]["evidence"][0]["record"]
    status, body, _ = _http_request(
        live_viewer["url"] + "/api/evidence",
        {**live_viewer["context"], "record": manifest_record},
    )
    assert status == 200, body.decode("utf-8", errors="replace")
    ev = json.loads(body)
    assert ev["document"]["releaseId"] == live_viewer["release"].release_id

    bad_status, _, _ = _http_request(
        live_viewer["url"] + "/api/evidence",
        {**live_viewer["context"], "record": {**manifest_record, "sha256": "0" * 64}},
    )
    assert bad_status in {404, 409}

    # Retained native execution receipt from a parameterized lookup
    answer = _workflow_query(live_viewer, "find-by-system-and-id", {"source_system": "bioguide", "source_identifier": "S000148"})
    receipt_record = answer["execution"]["record"]
    receipt_path = Path(unquote(urlparse(receipt_record["uri"]).path))
    assert receipt_path.is_relative_to(live_viewer["root"] / "queries/native-receipts")
    assert sha256(receipt_path.read_bytes()).hexdigest() == receipt_record["sha256"]

    r_status, r_body, _ = _http_request(
        live_viewer["url"] + "/api/evidence",
        {**live_viewer["context"], "record": receipt_record},
    )
    assert r_status == 200, r_body.decode("utf-8", errors="replace")
    r_ev = json.loads(r_body)
    assert r_ev["scope"] == "new-consumer-read"
    assert r_ev["record"] == receipt_record


@pytest.mark.ddk_integration("DDK_DOCSPEC_BINARY", "SPICYENTITIES_VIEWER_BUILD")
def test_configure_viewer_refuses_tampered_manifest(live_viewer: dict, tmp_path: Path) -> None:
    manifest = live_viewer["release"].data_dir / "seed-manifest.json"
    original = manifest.read_bytes()
    try:
        manifest.write_bytes(original + b" ")
        with pytest.raises(ValueError, match="Seed manifest differs from pinned catalog provenance"):
            configure_viewer(
                live_viewer["release"].catalog_dir,
                live_viewer["release"].data_dir,
                tmp_path / "refused-owners.json",
                docspec=os.environ["DDK_DOCSPEC_BINARY"],
                evidence=tmp_path / "refused-evidence",
            )
    finally:
        manifest.write_bytes(original)
