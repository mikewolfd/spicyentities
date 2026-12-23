"""Offline unit tests for compact synthetic fixture mode (`fixture_only=True`)."""

from __future__ import annotations

from datetime import date
from hashlib import sha256
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from refspec.registry.uei_cage_identifiers import SAM_ENTITY_3M_PUBLIC_PIN, parse_sam_entity_public_response

from spicyentities import build as seed_build
from spicyentities._seed_data import _seed_source_payloads
from spicyentities.agencies import load_agency_view, seed_agencies
from spicyentities.build import (
    CATALOG_URN,
    build_seed_release,
    resolve_docspec_binary,
    write_catalog_declarations,
)
from spicyentities.fixtures import (
    FIXTURE_AGENCY_IDS,
    FIXTURE_SOURCE_SYSTEM,
    FIXTURE_WITNESS_EXPECTED,
    build_fixture_ledger,
    fixture_seed_rows,
    fixture_source_bytes,
    write_fixture_ledger,
)
from spicyentities.ledger import ID_PATTERN, issue, load_ledger
from spicyentities.paths import FIXTURES_DIR
from spicyentities.witnesses import replay_problems


def test_fixture_ledger_is_deterministic_opaque_and_artifact_free(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")

    ledger = build_fixture_ledger()
    assert ledger == build_fixture_ledger()
    assert len(ledger.by_anchor) == len(set(ledger.by_anchor.values()))
    assert 35 <= len(ledger.by_anchor) <= 60
    assert all(ID_PATTERN.fullmatch(entity_id) for entity_id in ledger.by_anchor.values())
    # Key anchors used by guard failcases and constructed fixtures are present.
    assert ledger.id_for("person", "bioguide", "X999991").startswith("person:")
    assert ledger.id_for("person", "bioguide", "J000013").startswith("person:")
    assert ledger.id_for("person", "bioguide", "C001054").startswith("person:")
    assert ledger.id_for("organization", "house_committee", "hsbu00").startswith("org:")
    assert ledger.id_for("organization", "courtlistener_court", "akd").startswith("org:")
    assert ledger.id_for("person", "lda_lobbyist", "99000001").startswith("person:")


def test_write_fixture_ledger_roundtrips_through_load_and_issue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")

    tail = write_fixture_ledger(tmp_path / "ledger")
    loaded = load_ledger(tail)
    assert loaded.by_anchor == build_fixture_ledger().by_anchor
    new_id, = issue([("organization", "sec", "9999999977")], tail)
    assert ID_PATTERN.fullmatch(new_id)
    assert load_ledger(tail).id_for("organization", "sec", "9999999977") == new_id


def test_fixture_seed_rows_cover_all_domains_and_valid_witness_chain(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")

    view = load_agency_view()
    agencies = seed_agencies(view, FIXTURE_AGENCY_IDS)
    sam_raw = (FIXTURES_DIR / "sam-entity-3m-public.json").read_bytes()
    sam = parse_sam_entity_public_response(sam_raw, pin=SAM_ENTITY_3M_PUBLIC_PIN)
    uei, = sam.ueis
    cage, = sam.cages

    sha_by_system = {
        "federal_agencies": view.organizations_sha256,
        "sam": sha256(sam_raw).hexdigest(),
        FIXTURE_SOURCE_SYSTEM: sha256(fixture_source_bytes()).hexdigest(),
        **{system: sha256(system.encode()).hexdigest() for system in _seed_source_payloads()},
    }
    sam_row = {
        "uei": uei.identifier.value,
        "legal_business_name": uei.legal_business_name,
        "cage_code": cage.identifier.value,
        "ein": None,
        "registration_status": uei.registration_status,
        "source_sha256": sha_by_system["sam"],
    }
    rows = fixture_seed_rows(sha_by_system, agencies, sam_row, build_fixture_ledger())

    assert len(rows["linked/people"]) == 11
    assert len(rows["linked/organizations"]) == 38
    # CISA is under DHS and has no FR identity of its own. The statutory rename is one identity.
    orgs = {row["org_id"]: row for row in rows["linked/organizations"]}
    cisa, = [row for row in orgs.values() if row["canonical_name"] == "Cybersecurity and Infrastructure Security Agency"]
    assert orgs[cisa["parent_org_id"]]["canonical_name"] == "Homeland Security Department"
    assert (cisa["org_kind"], cisa["status"], cisa["audience"]) == ("federal_agency", "active", "publishable")
    key = cisa["org_id"]
    assert {(r["source_system"], r["source_identifier"], r["is_primary"])
            for r in rows["linked/entity-identifiers"] if r["org_id"] == key} == {
        ("federal_hierarchy_org", "500044551", True), ("regulations_gov_agency", "CISA", False)}
    labels = {r["label"]: (r["valid_from"], r["valid_through"])
              for r in rows["linked/entity-labels"] if r["entity_id"] == key}
    assert labels["National Protection and Programs Directorate"] == (None, date(2018, 11, 15))
    assert labels["CISA"] == labels[cisa["canonical_name"]] == (date(2018, 11, 16), None)
    assert len(rows["linked/entity-identifiers"]) > 50
    assert len(rows["linked/entity-judgements"]) > 40
    assert len(rows["linked/entity-redirects"]) >= 3
    assert len(rows["linked/entity-lifecycle-events"]) >= 8
    assert len(rows["linked/entity-relationships"]) >= 5
    assert any(r["audience"] == "publishable" for r in rows["linked/entity-relationships"])
    assert all(
        r["audience"] == "internal_evidence_only"
        for r in rows["linked/entity-relationships"]
        if r["asserted_by"] == "seed:constructed"
    )
    assert len(rows["source/relationship-mentions"]) >= 1
    assert len(rows["source/identity-review-events"]) == FIXTURE_WITNESS_EXPECTED["events"]
    assert sum(r["category"] == "identity-review-quarantine" for r in rows["linked/review-queue"]) == (
        FIXTURE_WITNESS_EXPECTED["quarantined"]
    )
    assert len(rows["source/ct-witness-appearances"]) == 3
    assert len(rows["source/ct-meetings"]) == 2
    assert len(rows["linked/identifier-attributes"]) >= 1
    assert len(rows["source/irs527-ein-attributes"]) >= 1
    assert {r["namespace"] for r in rows["source/agency-fiscal-codes"]} == {"cgac", "frec", "fpds-agency-code"}
    # Witness hash chain is genuinely valid.
    assert replay_problems(rows["source/identity-review-events"]) == []
    # Both publishable and internal hearing_witness people exist.
    witness_audiences = {r["audience"] for r in rows["linked/people"] if r["primary_role"] == "hearing_witness"}
    assert witness_audiences == {"publishable", "internal_evidence_only"}


class _FixtureStubBackend:
    """Offline stub backend verifying fixture_only build wiring without invoking DocSpec."""

    def __init__(self) -> None:
        self.compiled_witness_rules: list[dict[str, Any]] = []

    def check_project(self, project_path: Path, *, permitted_roots: tuple[Path, ...]) -> dict[str, Any]:
        return {"decision": "passed", "checks": []}

    def load_project(self, project_path: Path, *, permitted_roots: tuple[Path, ...]) -> Any:
        root = project_path.parent
        root_doc = json.loads(project_path.read_bytes())
        projects: dict[str, Any] = {"": SimpleNamespace(path=project_path, value=root_doc)}
        artifacts: dict[str, Any] = {}
        for ns, imp in root_doc.get("imports", {}).items():
            sub_path = root / imp["path"]
            sub_doc = json.loads(sub_path.read_bytes())
            projects[ns] = SimpleNamespace(path=sub_path, value=sub_doc)
            contracts: dict[str, dict[str, Any]] = {}
            for name, reg in sub_doc.get("artifacts", {}).items():
                if reg.get("kind") != "dataset":
                    continue
                cpath = sub_path.parent / reg["path"]
                if str(cpath) not in contracts:
                    contracts[str(cpath)] = json.loads(cpath.read_bytes())
                obj, = (t for t in contracts[str(cpath)]["schema"] if t["id"] == reg["object"])
                artifacts[f"{ns}/{name}"] = SimpleNamespace(kind="dataset", effective=obj, selected=obj)

        def resolve(ref: str, namespace: str, kind: str) -> Any:
            alias = ref[1:] if ref.startswith("/") else f"{namespace}/{ref}"
            return SimpleNamespace(alias=alias)

        return SimpleNamespace(projects=projects, artifacts=artifacts, resolve=resolve)

    def odcs_schema_to_pyarrow(self, schema: dict[str, Any], pa_module: Any) -> Any:
        type_map = {
            "string": pa_module.string(),
            "integer": pa_module.int64(),
            "number": pa_module.float64(),
            "boolean": pa_module.bool_(),
            "date": pa_module.date32(),
            "timestamp": pa_module.timestamp("us", tz="UTC"),
        }
        fields = []
        for p in schema["properties"]:
            if p["logicalType"] == "array":
                item_meta = p["items"]
                item_type = type_map[item_meta["logicalType"]]
                fields.append((p["name"], pa_module.list_(pa_module.field("item", item_type, nullable=not item_meta.get("required", False)))))
            else:
                fields.append((p["name"], type_map[p["logicalType"]]))
        return pa_module.schema(fields)

    def compile_quality_counters(self, schema: dict[str, Any], table_name: str) -> dict[str, Any]:
        if table_name == "witness_appearance_decisions":
            self.compiled_witness_rules = list(schema.get("quality", ()))
        return {"queries": [], "rules": []}

    def execute_job(
        self,
        docspec_bin: str,
        limits: dict[str, int],
        *,
        evidence_dir: Path,
        timeout: int,
        job_spec: dict[str, Any],
        input_digests: dict[str, str],
        spec_path: Path,
    ) -> dict[str, Any]:
        for out in job_spec["outputs"]:
            cols = out["settings"]["columns"]
            out_path = Path(out["path"])
            out_path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.table({c: pa.array([], type=pa.string()) for c in cols}), out_path)
        return {"status": "succeeded", "queries": []}

    def build_catalog(
        self,
        project_path: Path,
        *,
        metadata: Path,
        metadata_adapter: str,
        required_groups: tuple[str, ...],
        exports: tuple[str, ...],
        output: Path,
        current_selection: tuple[str, str],
        permitted_roots: tuple[Path, ...],
        docspec: str,
        docspec_limits: dict[str, int],
        docspec_evidence_dir: Path,
    ) -> dict[str, Any]:
        output.mkdir(parents=True, exist_ok=True)
        root = project_path.parent
        recipes: list[dict[str, Any]] = []
        files: list[dict[str, Any]] = []
        root_doc = json.loads(project_path.read_bytes())
        for ns, imp in root_doc.get("imports", {}).items():
            sub_path = root / imp["path"]
            sub_doc = json.loads(sub_path.read_bytes())
            for r in sub_doc.get("catalog", {}).get("recipes", ()):
                rel_sql = f"{ns}/{r['sql']}"
                sql_bytes = (sub_path.parent / r["sql"]).read_bytes()
                files.append({"path": rel_sql, "sha256": sha256(sql_bytes).hexdigest()})
                res = r["resultDataset"]
                res_alias = res[1:] if res.startswith("/") else f"{ns}/{res}"
                inputs = {
                    k: (v[1:] if v.startswith("/") else f"{ns}/{v}")
                    for k, v in r["inputs"].items()
                }
                recipes.append({"id": r["id"], "resultDataset": res_alias, "inputs": inputs, "sql": rel_sql})
        catalog = {"id": CATALOG_URN, "recipes": recipes, "files": files, "versions": []}
        (output / "catalog.ddk.json").write_text(json.dumps(catalog), encoding="utf-8")
        (output / "catalog.lock.json").write_text(json.dumps({"catalog": CATALOG_URN}), encoding="utf-8")
        return {"decision": "passed", "checks": []}

    def export_frozen_catalog_release(
        self, catalog_dir: Path, *, expected_lock_sha256: str, audience: str,
    ) -> Any:
        cat_bytes = (catalog_dir / "catalog.ddk.json").read_bytes()
        return SimpleNamespace(
            lock_sha256=expected_lock_sha256,
            catalog_sha256=sha256(cat_bytes).hexdigest(),
            catalog=json.loads(cat_bytes),
        )


def test_build_seed_release_fixture_only_runs_without_artifacts_or_real_ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setattr(seed_build, "load_ledger", lambda *a, **kw: pytest.fail("must not read production ledger"))
    monkeypatch.setattr(seed_build, "load_pins", lambda *a, **kw: pytest.fail("must not read Phase 2 pins"))
    monkeypatch.setattr(seed_build, "precision_gate", lambda *a, **kw: pytest.fail("must not run Phase 2 precision gate"))

    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    project = write_catalog_declarations(tmp_path / "datamap")
    backend = _FixtureStubBackend()

    result = build_seed_release(
        tmp_path / "catalog",
        backend=backend,
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    assert len(result.bindings) == 44
    manifest = json.loads((result.data_dir / "seed-manifest.json").read_bytes())
    assert manifest["fixtureOnly"] is True
    assert "fixture_only=True" in manifest["scope"]
    summary = json.loads((result.data_dir / "release-summary.json").read_bytes())
    assert summary["fixtureOnly"] is True

    import_guard, = (r for r in backend.compiled_witness_rules if r["name"] == "guard:identity-review-import-complete")
    assert f"- {FIXTURE_WITNESS_EXPECTED['events']})" in import_guard["query"]
    assert f"- {FIXTURE_WITNESS_EXPECTED['quarantined']})" in import_guard["query"]


def test_resolve_docspec_binary_accepts_spicyentities_env_var(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    bin_a = tmp_path / "docspec-a"
    bin_b = tmp_path / "docspec-b"
    for p in (bin_a, bin_b):
        p.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        p.chmod(0o700)

    monkeypatch.delenv("DDK_DOCSPEC_BINARY", raising=False)
    monkeypatch.delenv("DDK_DOCSPEC_BIN", raising=False)
    monkeypatch.setenv("SPICYENTITIES_DOCSPEC_BIN", str(bin_a))
    assert resolve_docspec_binary() == str(bin_a.resolve())

    monkeypatch.setenv("DDK_DOCSPEC_BINARY", str(bin_b))
    assert resolve_docspec_binary() == str(bin_b.resolve())


def test_guard_entity_kind_id_column_accepts_tier2_ref_prefixes() -> None:
    import duckdb
    from spicyentities.guards import entity_resolution_guards

    rule, = (r for r in entity_resolution_guards() if r["name"] == "guard:entity-kind-id-column")
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE MACRO regexp_like(s, p) AS regexp_matches(s, p)")
        con.execute("CREATE TABLE people (person_id VARCHAR)")
        con.execute("CREATE TABLE organizations (org_id VARCHAR)")
        con.execute("CREATE TABLE entity_identifiers (entity_kind VARCHAR, person_id VARCHAR, org_id VARCHAR)")
        con.execute("CREATE TABLE entity_labels (entity_kind VARCHAR, entity_id VARCHAR)")
        con.execute("CREATE TABLE entity_lifecycle_events (entity_kind VARCHAR, event_kind VARCHAR, entity_id VARCHAR, related_entity_id VARCHAR)")
        con.execute("CREATE TABLE entity_redirects (entity_kind VARCHAR, reason VARCHAR, superseded_id VARCHAR, current_id VARCHAR)")

        # Valid 16-hex Tier-1 + Tier-2 prefixes produce 0 violations.
        con.execute("INSERT INTO people VALUES ('person:0123456789abcdef'), ('ref_person:0123456789abcdef')")
        con.execute("INSERT INTO organizations VALUES ('org:0123456789abcdef'), ('ref_org:0123456789abcdef')")
        con.execute(
            "INSERT INTO entity_identifiers VALUES "
            "('person', 'person:0123456789abcdef', NULL), "
            "('person', 'ref_person:0123456789abcdef', NULL), "
            "('organization', NULL, 'org:0123456789abcdef'), "
            "('organization', NULL, 'ref_org:0123456789abcdef')"
        )
        con.execute(
            "INSERT INTO entity_labels VALUES "
            "('person', 'person:0123456789abcdef'), "
            "('person', 'ref_person:0123456789abcdef'), "
            "('organization', 'org:0123456789abcdef'), "
            "('organization', 'ref_org:0123456789abcdef')"
        )
        con.execute(
            "INSERT INTO entity_redirects VALUES "
            "('organization', 'tier2_promotion', 'ref_org:0123456789abcdef', 'org:0123456789abcdef')"
        )
        assert con.execute(rule["query"]).fetchone()[0] == 0

        # Non-16-hex, uppercase/non-hex, cross-kind entity_identifiers, and bad spine IDs ALL fail closed.
        con.execute("INSERT INTO entity_labels VALUES ('organization', 'ref_org:short'), ('person', 'ref_person:NOTHEX0000000000')")
        assert con.execute(rule["query"]).fetchone()[0] == 2

        con.execute("INSERT INTO entity_identifiers VALUES ('person', 'ref_org:0123456789abcdef', NULL)")
        assert con.execute(rule["query"]).fetchone()[0] == 3

        con.execute("INSERT INTO people VALUES ('person:short')")
        con.execute("INSERT INTO organizations VALUES ('org:NOTHEX0000000000')")
        assert con.execute(rule["query"]).fetchone()[0] == 5
    finally:
        con.close()


def test_write_catalog_declarations_refuses_catalog_meta_symlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import shutil
    from spicyentities.paths import DATAMAP_ROOT

    fake_datamap = tmp_path / "fake_datamap"
    shutil.copytree(DATAMAP_ROOT, fake_datamap)
    outside = tmp_path / "secret.json"
    outside.write_text('{"leak": true}\n', encoding="utf-8")
    (fake_datamap / "catalog_meta" / "escape.json").symlink_to(outside)

    monkeypatch.setattr(seed_build, "DATAMAP_ROOT", fake_datamap)
    with pytest.raises(ValueError, match="symlink"):
        write_catalog_declarations(tmp_path / "emitted")


def test_build_seed_release_base_snapshot_and_connectors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ddk.catalog import build_catalog as ddk_build_catalog
    from spicyentities.base_snapshot import freeze_base_snapshot
    from spicyentities.ddk_backend import DdkSeedCatalogBackend

    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")

    class _OfflineDdk(DdkSeedCatalogBackend):
        def compile_quality_counters(self, schema: Any, table_name: str) -> dict[str, Any]:
            return {"queries": [], "rules": []}

        def execute_job(
            self, docspec_bin: str, limits: Any, *, evidence_dir: Path, timeout: int,
            job_spec: Any, input_digests: Any, spec_path: Path,
        ) -> dict[str, Any]:
            for out in job_spec["outputs"]:
                cols = out["settings"]["columns"]
                out_path = Path(out["path"])
                out_path.parent.mkdir(parents=True, exist_ok=True)
                pq.write_table(pa.table({c: pa.array([], type=pa.string()) for c in cols}), out_path)
            return {"status": "succeeded", "queries": []}

        def build_catalog(
            self, project_path: Path, *, metadata: Path, metadata_adapter: str,
            required_groups: tuple[str, ...], exports: tuple[str, ...], output: Path,
            current_selection: tuple[str, str], permitted_roots: tuple[Path, ...],
            docspec: str, docspec_limits: Any, docspec_evidence_dir: Path,
        ) -> Any:
            return ddk_build_catalog(
                project_path, metadata=metadata, metadata_adapter=metadata_adapter,
                required_groups=(), exports=exports, output=output,
                current_selection=current_selection, permitted_roots=permitted_roots,
            )

    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    project = write_catalog_declarations(tmp_path / "datamap")
    ledger_tail = write_fixture_ledger(tmp_path / "ledger")

    # --connectors without --base-snapshot refuses fail-closed.
    with pytest.raises(ValueError, match="--connectors requires --base-snapshot"):
        build_seed_release(
            tmp_path / "bad-cat",
            backend=_OfflineDdk(),
            docspec=fake_docspec,
            project_path=project,
            connectors=["spicyentities.connector_engine"],
        )

    # Build a fixture release, freeze as a base snapshot with custom as_of, and rebuild via --base-snapshot.
    base_res = build_seed_release(
        tmp_path / "base-cat",
        backend=_OfflineDdk(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = tmp_path / "frozen-snap"
    freeze_base_snapshot(
        catalog_dir=base_res.catalog_dir,
        data_dir=base_res.data_dir,
        output_dir=snap_dir,
        expected_lock_sha256=base_res.lock_sha256,
        ledger_path=ledger_tail,
        as_of="2026-12-19",
    )

    # --base-snapshot combined with --previous-output refuses fail-closed (prevents split comparands).
    with pytest.raises(ValueError, match="--previous-output"):
        build_seed_release(
            tmp_path / "split-cat",
            backend=_OfflineDdk(),
            docspec=fake_docspec,
            project_path=project,
            base_snapshot=snap_dir,
            previous_output=base_res.catalog_selector,
        )

    incr_res = build_seed_release(
        tmp_path / "incr-cat",
        backend=_OfflineDdk(),
        docspec=fake_docspec,
        project_path=project,
        base_snapshot=snap_dir,
        connectors=[],
        ledger_path=ledger_tail,
    )
    assert len(incr_res.bindings) == 44
    summary = json.loads((incr_res.data_dir / "release-summary.json").read_bytes())
    assert summary["baseSnapshot"] is True
    manifest = json.loads((incr_res.data_dir / "seed-manifest.json").read_bytes())
    assert manifest["baseSnapshot"]["lockSha256"] == base_res.lock_sha256
    meta_doc = json.loads((incr_res.data_dir / "metadata.json").read_bytes())
    assert meta_doc["selections"][0]["observedAt"] == "2026-12-19T00:00:00Z"
