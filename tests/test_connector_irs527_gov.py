"""Unit and Stage 4 connector_engine integration tests for Wave 2B IRS Section 527 (`connectors/irs527_gov.py`)."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities import connector_engine, connector_spec, guards, rulings
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    EngineOptions,
    StatutoryWallViolationError,
    _validate_connector_output_duckdb,
    run_connectors,
)
from spicyentities.connector_spec import (
    CONNECTOR_SCHEMAS,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
    validate_arrow_table_schema,
)
from spicyentities.connectors.irs527_gov import (
    IRS527_AFFILIATED_REL_TYPE,
    IRS527_CONNECTED_REL_TYPE,
    IRS527_DIRECTOR_REL_TYPE,
    IRS527_DIRECTORS_ASSERTER,
    IRS527_NAMESAKE_CATEGORY,
    IRS527_NAMESAKE_RULING,
    IRS527_RELATED_ASSERTER,
    Irs527GovernanceConnector,
    clean_irs527_text,
    parse_527_person_name,
    parse_safe_irs527_date,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.names import normalize_name
from spicyentities.rulings import PUBLIC_FEDERAL_RECORDS, Ruling

AS_OF = date(2026, 12, 23)


class _OfflineDdkBackend(DdkSeedCatalogBackend):
    def compile_quality_counters(self, schema: Any, table_name: str) -> dict[str, Any]:
        return {"queries": [], "rules": []}

    def execute_job(
        self,
        docspec_bin: str,
        limits: Any,
        *,
        evidence_dir: Path,
        timeout: int,
        job_spec: Any,
        input_digests: Any,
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
        docspec_limits: Any,
        docspec_evidence_dir: Path,
    ) -> Any:
        return ddk_build_catalog(
            project_path,
            metadata=metadata,
            metadata_adapter=metadata_adapter,
            required_groups=(),
            exports=exports,
            output=output,
            current_selection=current_selection,
            permitted_roots=permitted_roots,
        )


def _load_stream_2b_fragment() -> dict[str, Any]:
    frag_path = (
        Path(__file__).resolve().parents[1]
        / "src/spicyentities/connectors/fragments/stream_2b.json"
    )
    return json.loads(frag_path.read_text(encoding="utf-8"))


def _apply_stream_2b_registry_patch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Apply stream_2b.json's declarative guards + rulings additions for pre-2-INT engine tests."""
    frag = _load_stream_2b_fragment()
    patched_rel_types = dict(guards.RELATIONSHIP_TYPES)
    for rtype, spec in frag["guards_py"]["relationship_types_add"].items():
        patched_rel_types[rtype] = (tuple(spec["subjects"]), tuple(spec["objects"]))
    for rtype, ext in frag["guards_py"]["relationship_types_extend"].items():
        orig_s, orig_o = patched_rel_types[rtype]
        patched_rel_types[rtype] = (
            tuple(dict.fromkeys((*orig_s, *ext.get("subjects_add", ())))),
            tuple(dict.fromkeys((*orig_o, *ext.get("objects_add", ())))),
        )
    patched_asserters = {
        **guards.RELATIONSHIP_ASSERTERS,
        **frag["guards_py"]["relationship_asserters_add"],
    }
    patched_aud = {
        **guards.RELATIONSHIP_AUDIENCE_RULES,
        **{
            k: PUBLIC_FEDERAL_RECORDS
            for k in frag["guards_py"]["relationship_audience_rules_add"]
        },
    }
    patched_contrib = tuple(
        dict.fromkeys((*guards.CONTRIBUTION_TABLE_PATTERNS, *frag["guards_py"]["contribution_table_patterns_add"]))
    )
    patched_rulings = dict(rulings.RULINGS)
    for rid, spec in frag["rulings_py"]["rulings_add"].items():
        patched_rulings[rid] = Ruling(spec["section"], spec["disposition"], spec["text"])

    for mod in (guards, connector_spec, connector_engine):
        monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", patched_rel_types)
        monkeypatch.setattr(mod, "RELATIONSHIP_ASSERTERS", patched_asserters)
    monkeypatch.setattr(guards, "RELATIONSHIP_AUDIENCE_RULES", patched_aud)
    monkeypatch.setattr(connector_engine, "RELATIONSHIP_AUDIENCE_RULES", patched_aud)
    monkeypatch.setattr(guards, "CONTRIBUTION_TABLE_PATTERNS", patched_contrib)
    monkeypatch.setattr(connector_engine, "CONTRIBUTION_TABLE_PATTERNS", patched_contrib)
    monkeypatch.setattr(rulings, "RULINGS", patched_rulings)
    monkeypatch.setattr(connector_engine, "RULINGS", patched_rulings)


def _pin_parquet(tmp_dir: Path, rel_path: str, table: pa.Table, *, system: str) -> ConnectorInputPin:
    path = tmp_dir / rel_path
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope=f"Synthetic IRS 527 pin ({system})",
    )


def _write_base_tables(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)

    orgs = pa.table(
        {
            "org_id": [
                "org:pac_527",     # Unique EIN 451234567 -> corroborated 527 filer!
                "org:sponsor_org", # Corroborated connected target org!
                "org:affil_org",   # Corroborated affiliated target org!
                "org:shared_1",    # Shared EIN 888888888 -> rejected!
                "org:shared_2",    # Shared EIN 888888888 -> rejected!
            ],
            "canonical_name": [
                "Civic Action 527 Fund",
                "National Civic Alliance Inc",
                "State Policy Network Corp",
                "Shared 527 Alpha",
                "Shared 527 Beta",
            ],
            "org_kind": ["political_committee", "nonprofit", "nonprofit", "political_committee", "political_committee"],
            "parent_org_id": [None] * 5,
            "state": ["DC", "DC", "VA", "TX", "TX"],
            "country": ["US"] * 5,
            "status": ["active"] * 5,
            "audience": ["publishable"] * 5,
        },
        schema=pa.schema([
            ("org_id", pa.string()),
            ("canonical_name", pa.string()),
            ("org_kind", pa.string()),
            ("parent_org_id", pa.string()),
            ("state", pa.string()),
            ("country", pa.string()),
            ("status", pa.string()),
            ("audience", pa.string()),
        ]),
    )

    people = pa.table(
        {
            "person_id": [
                "person:leg_pub",   # Exact full middle name -> corroborated!
                "person:ambig_a",   # Ambiguous namesake #1
                "person:ambig_b",   # Ambiguous namesake #2
                "person:judge_fjc", # Daniel Anderl judge -> STRICTLY EXCLUDED!
            ],
            "canonical_name": [
                "Jordan Alexander Reid",
                "Taylor M Grant",
                "Taylor M Grant",
                "Walter Henry Stone",
            ],
            "normalized_name": [
                normalize_name(n)
                for n in (
                    "Jordan Alexander Reid",
                    "Taylor M Grant",
                    "Taylor M Grant",
                    "Walter Henry Stone",
                )
            ],
            "birth_year": [1972, 1975, 1982, 1959],
            "primary_role": ["legislator", "lobbyist", "hearing_witness", "judge"],
            "status": ["active"] * 4,
            "audience": ["publishable"] * 4,
        },
        schema=pa.schema([
            ("person_id", pa.string()),
            ("canonical_name", pa.string()),
            ("normalized_name", pa.string()),
            ("birth_year", pa.int64()),
            ("primary_role", pa.string()),
            ("status", pa.string()),
            ("audience", pa.string()),
        ]),
    )

    ids = pa.table(
        {
            "entity_kind": [
                "organization", "organization", "organization", "organization",
                "organization", "organization", "organization", "organization",
                "person", "person", "person", "person",
            ],
            "source_system": [
                "fec_committee", "ein", "sam", "sam",
                "fec_committee", "ein", "fec_committee", "ein",
                "bioguide", "lda_lobbyist", "ct_witness_appearance", "fjc",
            ],
            "source_identifier": [
                "C00527001", "451234567", "AAA111111111", "BBB222222222",
                "C00527002", "888888888", "C00527003", "888888888",
                "R000501", "700001", "3333333333333333", "1399001",
            ],
            "person_id": [
                None, None, None, None, None, None, None, None,
                "person:leg_pub", "person:ambig_a", "person:ambig_b", "person:judge_fjc",
            ],
            "org_id": [
                "org:pac_527", "org:pac_527", "org:sponsor_org", "org:affil_org",
                "org:shared_1", "org:shared_1", "org:shared_2", "org:shared_2",
                None, None, None, None,
            ],
            "is_primary": [
                True, False, True, True, True, False, True, False,
                True, True, True, True,
            ],
            "valid_from": [None] * 12,
            "valid_through": [None] * 12,
            "audience": ["publishable"] * 12,
        },
        schema=pa.schema([
            ("entity_kind", pa.string()),
            ("source_system", pa.string()),
            ("source_identifier", pa.string()),
            ("person_id", pa.string()),
            ("org_id", pa.string()),
            ("is_primary", pa.bool_()),
            ("valid_from", pa.date32()),
            ("valid_through", pa.date32()),
            ("audience", pa.string()),
        ]),
    )

    paths: dict[str, Path] = {}
    for alias, tbl in (
        ("linked/organizations", orgs),
        ("linked/people", people),
        ("linked/entity-identifiers", ids),
    ):
        p = base_dir / f"{alias}.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(tbl, p)
        paths[alias] = p
    return paths


def _directors_table(rows: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
                "form_id_number": r["form_id"],
                "director_id": r["dir_id"],
                "org_name": r["org_name"],
                "ein": r["ein"],
                "entity_name": r["entity_name"],
                "entity_title": r.get("title", "Director"),
                "entity_address_1": r.get("addr", "999 Private Home Ave"),
                "observed_at": r.get("observed_at", "2026-11-25T00:00:00Z"),
            }
            for r in rows
        ],
        schema=pa.schema([
            ("form_id_number", pa.string()),
            ("director_id", pa.string()),
            ("org_name", pa.string()),
            ("ein", pa.string()),
            ("entity_name", pa.string()),
            ("entity_title", pa.string()),
            ("entity_address_1", pa.string()),
            ("observed_at", pa.string()),
        ]),
    )


def _related_table(rows: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
                "form_id_number": r["form_id"],
                "entity_id": r["ent_id"],
                "org_name": r["org_name"],
                "ein": r["ein"],
                "entity_name": r["entity_name"],
                "entity_relationship": r.get("rel", "Affiliated"),
                "entity_address_1": "100 Street",
                "observed_at": r.get("observed_at", "2026-11-25T00:00:00Z"),
            }
            for r in rows
        ],
        schema=pa.schema([
            ("form_id_number", pa.string()),
            ("entity_id", pa.string()),
            ("org_name", pa.string()),
            ("ein", pa.string()),
            ("entity_name", pa.string()),
            ("entity_relationship", pa.string()),
            ("entity_address_1", pa.string()),
            ("observed_at", pa.string()),
        ]),
    )


def _form8871_table(rows: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
                "form_id_number": r["form_id"],
                "ein": r["ein"],
                "organization_name": r["org_name"],
                "established_date": r.get("est_date"),
                "material_change_date": r.get("mat_date"),
                "related_entity_bypass": r.get("bypass", "0"),
                "observed_at": r.get("observed_at", "2026-11-25T00:00:00Z"),
            }
            for r in rows
        ],
        schema=pa.schema([
            ("form_id_number", pa.string()),
            ("ein", pa.string()),
            ("organization_name", pa.string()),
            ("established_date", pa.date32()),
            ("material_change_date", pa.date32()),
            ("related_entity_bypass", pa.string()),
            ("observed_at", pa.string()),
        ]),
    )


def test_irs527_spec_placeholders_and_stream_2b_manifest() -> None:
    conn = Irs527GovernanceConnector()
    assert isinstance(conn, ConnectorSpec)

    for bad in (
        "same", "SAME", "Same as above", "same as mailing", "no@email",
        "no@email.com", "NONE", "N/A", "See Attached", "not applicable",
        "test@example.org", "  ",
    ):
        assert clean_irs527_text(bad) is None, f"Placeholder {bad!r} must strip to None"
    assert clean_irs527_text("  Executive   Director ") == "Executive Director"

    # P2: Trailing credentials (MBA, CFA, DO, Esq.) parsed cleanly!
    for raw in ("Jordan Alexander Reid, MBA", "Jordan Alexander Reid, CFA", "Jordan Alexander Reid, DO"):
        p = parse_527_person_name(raw)
        assert p is not None and (p.first, p.middle, p.last) == ("jordan", "alexander", "reid")

    for bad_date in (None, "", "00000000", "0000-00-00", "9999-12-31", "1900-01-01", "same", "2099-01-01"):
        assert parse_safe_irs527_date(bad_date, max_valid_date=date(2027, 12, 31)) is None
    assert parse_safe_irs527_date("20240115", max_valid_date=date(2027, 12, 31)) == date(2024, 1, 15)
    assert parse_safe_irs527_date("2025-06-30T12:00:00Z", max_valid_date=date(2027, 12, 31)) == date(2025, 6, 30)

    frag = _load_stream_2b_fragment()
    contrib_pats = set(frag["guards_py"]["contribution_table_patterns_add"])
    assert {"irs527_contribution%", "irs527_form8872%", "%8872%"} <= contrib_pats
    assert IRS527_DIRECTOR_REL_TYPE in frag["guards_py"]["relationship_types_add"]
    assert frag["guards_py"]["relationship_asserters_add"][IRS527_DIRECTORS_ASSERTER] == "irs527_directors"
    assert frag["guards_py"]["relationship_asserters_add"][IRS527_RELATED_ASSERTER] == "irs527_related_entities"


@pytest.mark.parametrize(
    ("pin_key", "filename", "system"),
    [
        ("irs527-contributions", "irs527_contributions.parquet", "irs527_contributions"),
        ("irs527-directors", "irs527_contribution_2024.parquet", "irs527_directors"),
        ("irs527-form8872", "irs527_form8872.parquet", "irs527_form8872"),
        ("irs527-related-entities", "irs527_form8872_sched_a.parquet", "irs527_related_entities"),
        ("irs527-expenditures", "irs527_expenditures.parquet", "irs527_expenditures"),
    ],
)
def test_irs527_hard_statutory_wall_refuses_contributions_and_form8872(
    tmp_path: Path,
    pin_key: str,
    filename: str,
    system: str,
) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    dummy_tbl = pa.table({"form_id_number": ["F1"]})
    forbidden_pin = _pin_parquet(tmp_path / "pins", filename, dummy_tbl, system=system)
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={pin_key: forbidden_pin},
    )
    with pytest.raises(StatutoryWallViolationError, match="52 U.S.C. 30111"):
        Irs527GovernanceConnector().extract(ctx)


def test_irs527_hard_statutory_wall_refuses_smuggled_contributor_columns(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    smuggled = pa.table({
        "form_id_number": ["F1"],
        "director_id": ["D1"],
        "org_name": ["Civic Action 527 Fund"],
        "ein": ["451234567"],
        "entity_name": ["Jordan Alexander Reid"],
        "entity_title": ["Treasurer"],
        "contributor_name": ["Small Donor"],
        "sched_a_id": ["SA1"],
        "observed_at": ["2026-11-25T00:00:00Z"],
    })
    pin = _pin_parquet(tmp_path / "pins", "irs527_directors.parquet", smuggled, system="irs527_directors")
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"irs527-directors": pin},
    )
    with pytest.raises(StatutoryWallViolationError, match="contribution/8872 columns"):
        Irs527GovernanceConnector().extract(ctx)


def test_irs527_directors_related_entities_and_placeholder_hygiene(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _apply_stream_2b_registry_patch(monkeypatch)
    base_tables = _write_base_tables(tmp_path / "base")

    form8871 = _form8871_table([
        {"form_id": "F100", "ein": "451234567", "org_name": "Civic Action 527 Fund", "est_date": date(2022, 3, 1), "mat_date": None, "bypass": "0"},
        {"form_id": "F101", "ein": "451234567", "org_name": "Civic Action 527 Fund", "est_date": date(2022, 3, 1), "mat_date": date(2024, 5, 10), "bypass": "0"},
        {"form_id": "F102", "ein": "451234567", "org_name": "Civic Action 527 Fund", "est_date": date(2023, 1, 1), "bypass": "1"},
    ])
    directors = _directors_table([
        {"form_id": "F100", "dir_id": "1", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "Jordan Alexander Reid, Esq.", "title": "Chair"},
        {"form_id": "F101", "dir_id": "2", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "Reid, Jordan Alexander", "title": "same"},
        {"form_id": "F999", "dir_id": "10", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "Jordan Alexander Reid", "title": "Chair", "observed_at": "00000000"},
        {"form_id": "F100", "dir_id": "3", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "same", "title": "Treasurer"},
        {"form_id": "F100", "dir_id": "4", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "no@email", "title": "Secretary"},
        {"form_id": "F100", "dir_id": "5", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "Unvetted Private Person", "title": "Director"},
        {"form_id": "F100", "dir_id": "6", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "Walter Henry Stone", "title": "Director"},
        {"form_id": "F100", "dir_id": "7", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "Taylor M Grant", "title": "Director"},
        {"form_id": "F200", "dir_id": "8", "org_name": "Mismatched Org Name", "ein": "451234567", "entity_name": "Jordan Alexander Reid", "title": "Chair"},
        {"form_id": "F201", "dir_id": "9", "org_name": "Shared 527 Alpha", "ein": "888888888", "entity_name": "Jordan Alexander Reid", "title": "Chair"},
    ])
    related = _related_table([
        {"form_id": "F100", "ent_id": "R1", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "National Civic Alliance Inc", "rel": "Connected Organization"},
        {"form_id": "F101", "ent_id": "R2", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "National Civic Alliance Inc", "rel": "Connected Organization"},
        {"form_id": "F100", "ent_id": "R3", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "State Policy Network Corp", "rel": "Affiliated"},
        {"form_id": "F100", "ent_id": "R4", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "Unregistered Grassroots Coalition", "rel": "Related"},
        {"form_id": "F100", "ent_id": "R5", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "same", "rel": "Affiliated"},
        {"form_id": "F100", "ent_id": "R6", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "SEE ATTACHED", "rel": "Affiliated"},
        {"form_id": "F100", "ent_id": "R7", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "Civic Action 527 Fund", "rel": "Affiliated"},
        {"form_id": "F102", "ent_id": "R8", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "Bypassed Should Not Appear Org", "rel": "Affiliated"},
    ])

    dir_pin = _pin_parquet(tmp_path / "pins", "irs527_directors.parquet", directors, system="irs527_directors")
    rel_pin = _pin_parquet(tmp_path / "pins", "irs527_related_entities.parquet", related, system="irs527_related_entities")
    f8871_pin = _pin_parquet(tmp_path / "pins", "irs527_form8871.parquet", form8871, system="irs527_form8871")

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={
            "irs527-directors": dir_pin,
            "irs527-related-entities": rel_pin,
            "irs527-form8871": f8871_pin,
        },
    )
    conn = Irs527GovernanceConnector()
    out = conn.extract(ctx)

    for attr, schema in CONNECTOR_SCHEMAS.items():
        validate_arrow_table_schema(getattr(out, attr), schema, label=f"irs527_gov.{attr}")

    # Full DuckDB contract & statutory Layer 1/2 check!
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset({dir_pin.sha256, rel_pin.sha256, f8871_pin.sha256}),
        allow_tier2_mint=True,
    )

    assert out.entity_obs.num_rows == 0
    assert out.id_claim.num_rows == 0
    assert out.label_claim.num_rows == 0

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 4
    assert all("999 Private Home Ave" not in str(r) for r in rels)

    dir_edges = [r for r in rels if r["relationship_type"] == IRS527_DIRECTOR_REL_TYPE]
    assert len(dir_edges) == 1
    d0 = dir_edges[0]
    assert d0["subject_system"] == "bioguide"
    assert d0["subject_identifier"] == "R000501"
    assert d0["object_system"] == "fec_committee"
    assert d0["object_identifier"] == "C00527001"
    assert d0["observation_count"] == 2
    assert d0["role_detail"] == "Chair"
    assert d0["valid_from"] == date(2022, 3, 1)
    assert d0["audience"] == "publishable"

    conn_edges = [r for r in rels if r["relationship_type"] == IRS527_CONNECTED_REL_TYPE]
    assert len(conn_edges) == 1
    assert conn_edges[0]["object_system"] == "sam"
    assert conn_edges[0]["object_identifier"] == "AAA111111111"
    assert conn_edges[0]["object_mention_text"] is None
    assert conn_edges[0]["observation_count"] == 2
    assert conn_edges[0]["audience"] == "publishable"

    affil_edges = [r for r in rels if r["relationship_type"] == IRS527_AFFILIATED_REL_TYPE]
    assert len(affil_edges) == 2
    affil_by_sys = {r["object_system"]: r for r in affil_edges}
    assert affil_by_sys["sam"]["object_identifier"] == "BBB222222222"
    assert affil_by_sys["sam"]["audience"] == "publishable"
    assert affil_by_sys["org_mention"]["object_identifier"].startswith("irs527-related-org:")
    assert affil_by_sys["org_mention"]["object_mention_text"] == "Unregistered Grassroots Coalition"
    assert affil_by_sys["org_mention"]["audience"] == "internal_evidence_only"

    # P1-2: Ambiguous namesake MUST have right_source_system=None, right_source_identifier=None!
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["record_kind"] == "review_queue"
    assert jq[0]["left_source_system"] == "person_mention"
    assert jq[0]["right_source_system"] is None
    assert jq[0]["right_source_identifier"] is None
    assert jq[0]["category"] == IRS527_NAMESAKE_CATEGORY
    assert jq[0]["ruling"] == IRS527_NAMESAKE_RULING
    assert jq[0]["disposition"] == "held"


def test_irs527_glob_metacharacters_in_parquet_paths(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base[glob?]")
    directors = _directors_table([
        {"form_id": "F100", "dir_id": "1", "org_name": "Civic Action 527 Fund", "ein": "451234567", "entity_name": "Jordan Alexander Reid", "title": "Chair"},
    ])
    dir_pin = _pin_parquet(tmp_path / "dir[1]", "irs527_directors?v1.parquet", directors, system="irs527_directors")
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"irs527-directors": dir_pin},
    )
    out = Irs527GovernanceConnector().extract(ctx)
    assert out.rel_claim.num_rows == 1


def test_irs527_full_stage4_connector_engine_integration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end Stage 1-4 connector_engine.run_connectors() verification for Irs527GovernanceConnector."""
    _apply_stream_2b_registry_patch(monkeypatch)
    root = tmp_path.resolve()
    project = write_catalog_declarations(root / "datamap")
    ledger_tail = write_fixture_ledger(root / "ledger")
    fake_docspec = root / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    res = build_seed_release(
        root / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = root / "base-snapshot"
    manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # Attach unique EIN `777123456` onto publishable fixture PAC `org:88ae4247cabeeacf`
    # ("JERRY CARL FOR CONGRESS", `fec_committee:C00697789`).
    orig_ids = pq.read_table(base.tables["linked/entity-identifiers"])
    extra_id = pa.Table.from_pylist(
        [{
            "entity_kind": "organization",
            "source_system": "ein",
            "source_identifier": "777123456",
            "person_id": None,
            "org_id": "org:88ae4247cabeeacf",
            "is_primary": False,
            "valid_from": None,
            "valid_through": None,
            "audience": "publishable",
        }],
        schema=orig_ids.schema,
    )
    enriched_ids_path = root / "enriched_entity_identifiers.parquet"
    pq.write_table(pa.concat_tables([orig_ids, extra_id]), enriched_ids_path)
    test_base = replace(base, tables={**base.tables, "linked/entity-identifiers": enriched_ids_path})

    directors = _directors_table([
        {
            "form_id": "F8871-1",
            "dir_id": "D1",
            "org_name": "JERRY CARL FOR CONGRESS",
            "ein": "777123456",
            "entity_name": "Jordan Fixture Witness",
            "title": "Treasurer",
        }
    ])
    related = _related_table([
        {
            "form_id": "F8871-1",
            "ent_id": "R1",
            "org_name": "JERRY CARL FOR CONGRESS",
            "ein": "777123456",
            "entity_name": "Example Public Holdings Inc.",
            "rel": "Connected Organization",
        },
        {
            "form_id": "F8871-1",
            "ent_id": "R2",
            "org_name": "JERRY CARL FOR CONGRESS",
            "ein": "777123456",
            "entity_name": "Unlisted Local Political Club",
            "rel": "Affiliated",
        },
    ])
    d_pin = _pin_parquet(root / "pins", "irs527_directors.parquet", directors, system="irs527_directors")
    r_pin = _pin_parquet(root / "pins", "irs527_related_entities.parquet", related, system="irs527_related_entities")

    conn = Irs527GovernanceConnector(
        input_pins={"irs527-directors": d_pin, "irs527-related-entities": r_pin}
    )
    build_res = run_connectors(
        test_base,
        [conn],
        output_dir=root / "engine-out",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
    )

    con = duckdb.connect(":memory:")
    try:
        con.register("rel", con.read_parquet(str(build_res.tables_dir / "linked/entity-relationships.parquet")))
        con.register("m", con.read_parquet(str(build_res.tables_dir / "source/relationship-mentions.parquet")))

        rows = sorted(
            con.execute(
                "SELECT relationship_type, subject_system, subject_identifier, object_system, "
                "object_identifier, audience FROM rel WHERE asserted_by IN (?, ?)",
                [IRS527_DIRECTORS_ASSERTER, IRS527_RELATED_ASSERTER],
            ).fetchall()
        )
        assert len(rows) == 3
        assert ("political_org_director_of", "lda_lobbyist", "99000001", "fec_committee", "C00697789", "publishable") in rows
        assert ("connected_organization", "fec_committee", "C00697789", "sec", "0000999901", "publishable") in rows
        affil = [r for r in rows if r[0] == "affiliated_organization"]
        assert len(affil) == 1 and affil[0][3] == "org_mention" and affil[0][5] == "internal_evidence_only"

        # Uncorroborated org_mention recorded cleanly in source/relationship-mentions!
        m_rows = con.execute(
            "SELECT mention_text FROM m WHERE mention_family = 'irs527-related-org'"
        ).fetchall()
        assert m_rows == [("Unlisted Local Political Club",)]
    finally:
        con.close()
