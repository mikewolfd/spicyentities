"""Integration tests for `urn:spicyentities:catalog` (5-layer DDK peer catalog & live SQL)."""

from __future__ import annotations

import json
import os
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import unquote, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from refspec.registry.uei_cage_identifiers import SAM_ENTITY_3M_PUBLIC_PIN

from spicyentities import build as seed_build
from spicyentities._seed_data import _seed_source_payloads
from spicyentities.agencies import load_agency_view
from functools import partial

from spicyentities.bundles import OWNER_FILES, load_pins
from spicyentities.irs_roster import PROVENANCE as ROSTER_PROVENANCE
from spicyentities.irs_roster import load_roster, verify_release
from spicyentities.fixtures import _constructed_and_agency_specs
from spicyentities.build import (
    CATALOG_URN,
    DEFAULT_DOCSPEC_LIMITS,
    LAYERS,
    SEED_OBSERVED_AT,
    SEED_RELEASE_ID,
    SEED_VERSION,
    build_seed_release as _build_seed_release,
    read_seed_match_coverage,
    require_complete_match_coverage,
    resolve_docspec_binary,
    write_catalog_declarations,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.ledger import load_ledger
from spicyentities.paths import CATALOG_PROJECT_PATH, DATAMAP_ROOT, FIXTURES_DIR, REPO_ROOT
from spicyentities.rulings import SETTLED_RECORDS, WITHDRAWN_QUEUE_ROWS
from tests._artifacts import require_external_artifacts

# These tests bootstrap judgement history where no accepted release carries one;
# an accepted release's history is still verified when one exists.
build_seed_release = partial(_build_seed_release, first_release=True)

_PREVIEW_ENV = os.environ.get("DDK_PREVIEW_SPICYENTITIES_DIR", "").strip()
PREVIEW_PEER_DIR: Path | None = Path(_PREVIEW_ENV) if _PREVIEW_ENV else None
PREVIEW_PEER_PIN = os.environ.get("DDK_PREVIEW_SPICYENTITIES_LOCK_SHA256", "")


def _load_ddk_seed_backend() -> Any:
    return DdkSeedCatalogBackend()

EXPECTED_DATASETS = {
    # L0 original
    "original/originals",
    "original/acquisitions",
    # L1 source registries
    "source/bioguide-members-ref",
    "source/fjc-judges-ref",
    "source/federal-agencies",
    "source/sam-entities-ref",
    "source/sec-issuers-ref",
    "source/irs-exempt-organizations-ref",
    "source/nppes-providers-ref",
    "source/fec-candidates-ref",
    "source/fec-committees-ref",
    "source/lda-registrants-ref",
    "source/lda-clients-ref",
    "source/bundle-identifier-claims",
    "source/irs527-ein-attributes",
    "source/agency-fiscal-codes",
    "source/relationship-mentions",
    "source/identity-review-events",
    "source/ct-witness-appearances",
    "source/ct-meetings",
    "source/witness-public-mint-admissions",
    # L2 extracted
    "extracted/normalized-entity-names",
    # L3 linked
    "linked/government-units",
    "linked/government-unit-codes",
    "linked/government-unit-events",
    "linked/organization-history",
    "linked/people",
    "linked/organizations",
    "linked/entity-relationships",
    "linked/entity-identifiers",
    "linked/entity-matches",
    "linked/entity-overrides",
    "linked/review-queue",
    "linked/identifier-attributes",
    "linked/entity-judgements",
    "linked/entity-redirects",
    "linked/entity-labels",
    "linked/entity-lifecycle-events",
    # L4 answers
    "answers/person-crosswalk",
    "answers/organization-crosswalk",
    "answers/entity-resolution",
    "answers/relationship-episodes",
    "answers/projected-relationships",
    "answers/witness-appearance-decisions",
}


@pytest.fixture(scope="module")
def docspec_bin() -> str:
    return resolve_docspec_binary()


@pytest.mark.ddk_integration
def test_offline_check_project_passes_with_zero_errors_or_warnings() -> None:
    from ddk.core import check_project

    report = check_project(CATALOG_PROJECT_PATH, permitted_roots=(DATAMAP_ROOT,))
    assert report["decision"] == "passed", json.dumps(report, indent=2)
    assert report.get("operationalErrors", []) == []

    diagnostics = [
        (chk["subject"], diag["severity"], diag["code"], diag["message"])
        for chk in report.get("checks", ())
        for diag in chk.get("diagnostics", ())
    ]
    assert diagnostics == [], f"Unexpected check diagnostics: {diagnostics}"


@pytest.mark.ddk_integration
def test_catalog_structure_pks_zero_isolated_nodes_and_docspec_recipe_gate(
    tmp_path: Path,
    docspec_bin: str,
) -> None:
    from ddk.catalog import build_catalog

    out_dir = tmp_path / "catalog_defs_gate"
    evidence_dir = tmp_path / "gate_evidence"
    evidence_dir.mkdir(parents=True)

    report = build_catalog(
        CATALOG_PROJECT_PATH,
        output=out_dir,
        required_groups=("catalog.recipes",),
        permitted_roots=(DATAMAP_ROOT, tmp_path),
        docspec=docspec_bin,
        docspec_limits=DEFAULT_DOCSPEC_LIMITS,
        docspec_evidence_dir=evidence_dir,
    )
    assert report["decision"] == "passed", json.dumps(report, indent=2)

    catalog = json.loads((out_dir / "catalog.ddk.json").read_text(encoding="utf-8"))
    assert catalog["id"] == CATALOG_URN

    datasets = {ds["alias"]: ds for ds in catalog["datasets"]}
    assert set(datasets) == EXPECTED_DATASETS

    # Verify epistemic origins and dataset roles
    assert datasets["original/originals"]["role"] == "original"
    assert datasets["original/originals"]["origin"] == "third_party"
    assert datasets["source/federal-agencies"]["role"] == "source_record"
    assert datasets["extracted/normalized-entity-names"]["origin"] == "rule"
    assert datasets["linked/entity-matches"]["origin"] == "rule"
    assert datasets["linked/entity-overrides"]["origin"] == "human"
    assert datasets["linked/entity-overrides"]["role"] == "evidence"
    assert datasets["answers/person-crosswalk"]["role"] == "application"
    assert datasets["answers/organization-crosswalk"]["role"] == "application"

    # 100% declared primary keys (0 missing PKs) + composite PK verification
    key_identities = {
        ident["dataset"]: [f["path"][0]["field"] for f in ident["fields"]]
        for ident in catalog.get("identities", ())
        if ident.get("kind") == "key"
    }
    missing_pks = sorted(EXPECTED_DATASETS - set(key_identities))
    assert missing_pks == [], f"Datasets missing primary keys: {missing_pks}"
    assert key_identities["linked/entity-relationships"] == ["relationship_id"]
    assert key_identities["answers/projected-relationships"] == ["relationship_key"]
    assert key_identities["linked/entity-identifiers"] == [
        "entity_kind",
        "source_system",
        "source_identifier",
    ]

    # 0 isolated datasets: every dataset participates in at least one declared relationship
    connected: set[str] = set()
    for rel in catalog.get("relationships", ()):
        for side in ("source", "target"):
            endpoint = rel.get(side, {})
            if "dataset" in endpoint and "catalog" not in endpoint:
                connected.add(endpoint["dataset"])
    isolated = sorted(EXPECTED_DATASETS - connected)
    assert isolated == [], f"Isolated datasets with zero relationships: {isolated}"

    # Grounded RefSpec agency authority schema check
    defs_ext = catalog["extensions"]["urn:ddk:catalog:assembly"]["datasetDefinitions"]
    agency_cols = {p["name"] for p in defs_ext["source/federal-agencies"]["properties"]}
    assert {
        "agency_id",
        "fr_numeric_id",
        "canonical_name",
        "short_name",
        "parent_agency_id",
        "treasury_cgac",
        "sam_fhorg_id",
        "fpds_agency_code",
        "start_date",
        "end_date",
    } <= agency_cols

    # Verify all 23 SQL recipes (7 materialized + 16 profile/lookup) passed DocSpec's native recipe gate
    recipe_checks = [c for c in report["checks"] if c["group"] == "catalog.recipes"]
    assert len(recipe_checks) == 23
    assert all(c["status"] == "passed" and c["evidence"] == "executed" for c in recipe_checks)

    # Verify all 13 `when`-discriminated relationships on linked/entity-matches compiled cleanly
    when_rels = {
        rel["id"]: rel
        for rel in catalog.get("relationships", ())
        if rel["source"].get("dataset") == "linked/entity-matches" and "when" in rel["source"]
    }
    assert len(when_rels) == 13
    assert when_rels["urn:spicyentities:relationship:entity-matches-bioguide"]["source"]["when"] == {
        "field": "source_system",
        "equals": "bioguide",
    }
    assert when_rels["urn:spicyentities:relationship:entity-matches-sam"]["target"]["dataset"] == "source/sam-entities-ref"
    assert when_rels["urn:spicyentities:relationship:entity-matches-fec-committee"]["target"]["dataset"] == "source/fec-committees-ref"
    assert when_rels["urn:spicyentities:relationship:entity-matches-lda-registrant"]["target"]["dataset"] == "source/lda-registrants-ref"
    assert when_rels["urn:spicyentities:relationship:entity-matches-fjc"]["target"]["dataset"] == "source/fjc-judges-ref"


@pytest.fixture(scope="module")
def seed_release(tmp_path_factory, docspec_bin):
    require_external_artifacts("Production seed_release fixture")
    root = tmp_path_factory.mktemp("seed-release")
    return build_seed_release(root / "catalog", backend=_load_ddk_seed_backend(), docspec=docspec_bin)


@pytest.mark.ddk_integration
def test_seed_release_frozen_export_peer_binding_and_live_sql(
    tmp_path: Path,
    docspec_bin: str,
    seed_release,
) -> None:
    from ddk.adapters.docspec import DocSpecAdapter
    from ddk.catalog import assemble_catalog
    from ddk.catalog_access import CatalogError, match_relationship_rows
    from ddk.catalog_delivery import export_frozen_catalog_release, load_catalog_artifacts
    from ddk.catalog_query import execute_catalog_sql
    from spicyentities.history import catalog as history

    release = seed_release
    cat_dir, data_dir = release.catalog_dir, release.data_dir
    assert not cat_dir.is_symlink() and not data_dir.is_symlink()
    assert release.catalog_selector.resolve(strict=True) == cat_dir
    assert release.data_selector.resolve(strict=True) == data_dir
    assert release.report["decision"] == "passed"
    assert len(release.bindings) == len(EXPECTED_DATASETS)
    metadata = json.loads((data_dir / "metadata.json").read_bytes())
    assert metadata["illustrative"] is True
    assert metadata["runs"][0]["inputCoverage"]["status"] == "partial"
    for rep in metadata["representations"]:
        assert rep["location"].startswith(data_dir.resolve().as_uri() + "/")
    acquisitions = pq.read_table(data_dir / "tables/original/acquisitions.parquet").to_pylist()
    bundle_pins = load_pins()
    roster = load_roster()
    sam_capture = datetime(2026, 8, 3, 22, 19, 50, tzinfo=UTC)
    originals = pq.read_table(data_dir / "tables/original/originals.parquet").to_pylist()
    first_seen = {row["sha256"]: row["first_seen_at"] for row in originals}
    provenance = {}
    for row in acquisitions:
        system = row["publisher_system"]
        provenance[system] = row["provenance"]
        assert row["http_status"] is None
        if system == "sam":
            assert row["fetched_at"] == first_seen[row["sha256"]] == sam_capture
            assert row["source_url"] == SAM_ENTITY_3M_PUBLIC_PIN.url
        elif system in bundle_pins:
            # A Phase 2 bundle file: its pinned bytes, with the capture time and URL its receipts record. G7: the
            # owner memo was never fetched: no fetched_at; its adjudication/retention time is when it was first seen.
            pinned = bundle_pins[system]
            assert row["sha256"] == pinned.sha256
            pinned_at = datetime.fromisoformat(pinned.fetched_at.replace("Z", "+00:00"))
            assert first_seen[row["sha256"]] == pinned_at
            assert row["fetched_at"] == (None if system in OWNER_FILES else pinned_at)
            assert row["source_url"] == pinned.source_url
        elif system in roster.files:
            # ss-c56x: the pinned IRS roster snapshot, with the capture time and publisher page its pin records.
            pinned = roster.files[system]
            assert row["sha256"] == pinned.sha256 and row["source_url"] == pinned.source_url
            assert row["fetched_at"] == first_seen[row["sha256"]] == datetime.fromisoformat(pinned.fetched_at)
        else:
            assert row["fetched_at"] is None
            assert first_seen[row["sha256"]] == datetime.fromisoformat(SEED_OBSERVED_AT)
    assert provenance.pop("federal_agencies") == "retained_refspec_agency_registry_view"
    assert provenance.pop("federal_agency_events") == "retained_refspec_agency_registry_view"
    for member in ("federal_agency_bridges", "federal_agency_fiscal_codes", "federal_agency_lcnaf_links",
                   "federal_agency_components"):
        assert provenance.pop(member) == "retained_refspec_agency_registry_view"
    assert provenance.pop("federal_agency_history") == "retained_refspec_agency_history"
    assert provenance.pop("sam") == "retained_sam_public_pin"
    # F5: the owner memo is an adjudication file with no publisher URL, not an acquisition.
    # ss-scgs: the Heffernan memo is one too; the precision gate's estimate and labels are estimation artifacts.
    for name, kind in OWNER_FILES.items():
        assert provenance.pop(name) == kind and bundle_pins[name].source_url is None, name
    assert {provenance.pop(name) for name in bundle_pins if name not in OWNER_FILES} == {"retained_phase2_bundle"}
    assert {provenance.pop(name) for name in roster.files} == {ROSTER_PROVENANCE}
    # The seed records its limited history coverage even without a private manifest.
    assert provenance.pop(history.SOURCE) == "local_organization_history"
    event_source = next(row for row in acquisitions if row["publisher_system"] == history.SOURCE)
    assert event_source["source_url"] is None and event_source["fetched_at"] is None
    assert event_source["sha256"] == sha256(history.payload(None, None)).hexdigest()
    assert set(provenance.values()) == {"constructed_fixture"}
    assert verify_release(data_dir)["snapshotRecords"] == roster.pin["snapshotRecordCount"]

    # Verify releases[] and selections[] in catalog.ddk.json
    captured = load_catalog_artifacts(cat_dir, expected_lock_sha256=release.lock_sha256, audience="local")
    cat = captured.catalog
    versions = {row["id"]: row for row in cat["versions"]}
    sam_source = next(row for row in metadata["sources"] if row["reference"]["value"]["system"] == "sam")
    assert sam_source["reference"]["value"]["observedAt"] == "2026-08-03T22:19:50Z"
    assert sam_source["outcome"] == "retained"
    bundle_sources = [src for src in metadata["sources"] if src["reference"]["value"]["system"] in bundle_pins]
    assert len(bundle_sources) == len(bundle_pins)
    assert all(src["outcome"] == "retained" and src["reference"]["value"]["observedAt"] for src in bundle_sources)
    roster_sources = [src for src in metadata["sources"] if src["reference"]["value"]["system"] in roster.files]
    assert len(roster_sources) == len(roster.files)
    assert all(src["outcome"] == "retained" and src["reference"]["value"]["observedAt"] for src in roster_sources)
    assert all(src["outcome"] == "unknown" and "observedAt" not in src["reference"]["value"]
               for src in metadata["sources"]
               if src != sam_source and src not in bundle_sources and src not in roster_sources)
    agency_source = next(row for row in metadata["sources"] if row["reference"]["value"]["system"] == "federal_agencies")
    assert {agency_source["id"], sam_source["id"]} <= set(versions[release.bindings["linked/organizations"]]["sources"])
    assert {agency_source["id"], sam_source["id"]} <= set(versions[release.bindings["answers/organization-crosswalk"]]["sources"])
    assert versions[release.bindings["answers/person-crosswalk"]]["sources"]
    # F5: the owner memo reaches every dataset version whose rows it decides.
    memo_source = next(src for src in metadata["sources"] if src["reference"]["value"]["system"] == "est-a-reverify")
    memo = memo_source["id"]
    # G7: observed at the adjudication, described as the owner's memo, not as a fetched capture.
    assert memo_source["reference"]["value"]["observedAt"] == "2026-12-05T12:00:00Z"
    assert memo_source["scope"].startswith("Owner adjudication memo est-a-reverify (EST/A-REVERIFY.md)")
    assert "receipts" not in memo_source["scope"]
    for alias in ("linked/entity-judgements", "linked/organizations", "linked/entity-lifecycle-events"):
        assert memo in versions[release.bindings[alias]]["sources"], alias

    # The saved request, its input pins and the catalog version pins all name retained files.
    job_path = data_dir / "seed-materialize-entities.job.json"
    job = json.loads(job_path.read_bytes())
    receipt_path, = (data_dir / "evidence/job").glob("job-*/receipt.json")
    receipt = json.loads(receipt_path.read_bytes())
    assert sha256(job_path.read_bytes()).hexdigest() == receipt["request"]["sha256"]
    assert Path(receipt["request"]["path"]).read_bytes() == job_path.read_bytes()
    assert Path(job["scratch"]).is_relative_to(data_dir.resolve())
    assert Path(job["scratch"]).is_dir()
    pinned_inputs = {row["path"]: row["sha256"] for row in receipt["inputs"]}
    version_pins = {row["reference"]["value"]["location"]: row["reference"]["value"]["sha256"]
                    for row in metadata["versions"]}
    for binding in (*job["inputs"], *job["outputs"]):
        path = Path(binding["path"])
        assert path.is_relative_to(data_dir.resolve())
        digest = sha256(path.read_bytes()).hexdigest()
        comparand = {"prior_entity_judgements": "priorJudgements", "prior_review_queue": "priorReviewQueue"}
        if binding.get("name") in comparand:
            # The history guards' comparands are retained and pinned in the manifest, not catalog versions.
            assert digest == pinned_inputs[str(path)] == json.loads(
                (data_dir / "seed-manifest.json").read_bytes())[comparand[binding["name"]]]["sha256"]
            continue
        assert digest == version_pins[path.as_uri()]
        if binding in job["inputs"]:
            assert digest == pinned_inputs[str(path)]
    assert len(cat["versions"]) == len(EXPECTED_DATASETS)
    assert len(cat["releases"]) == 1
    assert cat["releases"][0]["id"] == release.release_id
    assert release.release_id.startswith(f"{SEED_RELEASE_ID}:")
    membership = cat["releases"][0]["reference"]["value"]
    assert membership["seedRevision"] == SEED_VERSION
    assert len(membership["membershipSha256"]) == 64
    assert release.release_id.endswith(membership["membershipSha256"][:12])
    assert cat["releases"][0]["membership"] == "partial"
    assert len(cat["releases"][0]["members"]) == len(EXPECTED_DATASETS)
    assert len(cat["selections"]) == 1
    assert cat["selections"][0]["purpose"] == "illustrative"
    assert cat["selections"][0]["release"] == release.release_id
    assert cat["selections"][0]["observedAt"] == SEED_OBSERVED_AT
    for name in ("seed-manifest.json", "release-summary.json"):
        assert json.loads((data_dir / name).read_bytes())["releaseId"] == release.release_id
    episodes_version = release.bindings["answers/relationship-episodes"]
    relationship_version = release.bindings["answers/projected-relationships"]
    person_cw_version = release.bindings["answers/person-crosswalk"]
    org_cw_version = release.bindings["answers/organization-crosswalk"]
    assert len(cat["runs"]) == 5
    run, = (entry for entry in cat["runs"] if release.bindings["answers/witness-appearance-decisions"] in entry["outputs"])
    episodes_run, = (entry for entry in cat["runs"] if episodes_version in entry["outputs"])
    proj_run, = (entry for entry in cat["runs"] if relationship_version in entry["outputs"])
    person_cw_run, = (entry for entry in cat["runs"] if person_cw_version in entry["outputs"])
    org_cw_run, = (entry for entry in cat["runs"] if org_cw_version in entry["outputs"])
    assert episodes_version in proj_run["inputs"]
    assert relationship_version in person_cw_run["inputs"]
    assert relationship_version in org_cw_run["inputs"]
    ep_receipt, = (data_dir / "evidence/episodes-job").glob("job-*/receipt.json")
    ep_rec = json.loads(ep_receipt.read_bytes())
    assert episodes_run["reference"]["value"]["requestSha256"] == ep_rec["request"]["sha256"]
    assert sha256((data_dir / "seed-materialize-episodes.job.json").read_bytes()).hexdigest() == ep_rec["request"]["sha256"]
    proj_receipt, = (data_dir / "evidence/projection-job").glob("job-*/receipt.json")
    proj = json.loads(proj_receipt.read_bytes())
    assert proj_run["reference"]["value"]["requestSha256"] == proj["request"]["sha256"]
    assert sha256((data_dir / "seed-projections.job.json").read_bytes()).hexdigest() == proj["request"]["sha256"]
    person_cw_receipt, = (data_dir / "evidence/person-crosswalk-job").glob("job-*/receipt.json")
    person_cw = json.loads(person_cw_receipt.read_bytes())
    assert person_cw_run["reference"]["value"]["requestSha256"] == person_cw["request"]["sha256"]
    assert sha256((data_dir / "seed-crosswalk-people.job.json").read_bytes()).hexdigest() == person_cw["request"]["sha256"]
    counts_receipt, = (data_dir / "evidence/crosswalk-job").glob("job-*/receipt.json")
    counts = json.loads(counts_receipt.read_bytes())
    assert org_cw_run["reference"]["value"]["requestSha256"] == counts["request"]["sha256"]
    assert sha256((data_dir / "seed-crosswalk-orgs.job.json").read_bytes()).hexdigest() == counts["request"]["sha256"]
    derived = data_dir / "tables/answers/projected-relationships.parquet"
    assert {entry["path"]: entry["sha256"] for entry in counts["inputs"]}[str(derived)] == version_pins[derived.as_uri()]
    assert datetime.fromisoformat(run["endedAt"]) <= datetime.fromisoformat(episodes_run["startedAt"])
    assert datetime.fromisoformat(episodes_run["endedAt"]) <= datetime.fromisoformat(proj_run["startedAt"])
    assert datetime.fromisoformat(proj_run["endedAt"]) <= datetime.fromisoformat(person_cw_run["startedAt"])
    assert datetime.fromisoformat(person_cw_run["endedAt"]) <= datetime.fromisoformat(org_cw_run["startedAt"])
    started_at, ended_at = (datetime.fromisoformat(run[field]) for field in ("startedAt", "endedAt"))
    assert started_at <= ended_at <= datetime.now(UTC)
    assert started_at != datetime.fromisoformat(SEED_OBSERVED_AT)
    assert run["observedAt"] == run["endedAt"]
    assert run["id"].startswith("urn:spicyentities:run:")
    assert run["id"] != f"urn:spicyentities:run:{SEED_VERSION}"
    assert run["reference"]["value"] == {
        "requestSha256": receipt["request"]["sha256"], "startedAt": run["startedAt"],
    }

    # Verify export_frozen_catalog_release and tamper/wrong-pin rejection
    frozen = export_frozen_catalog_release(cat_dir, expected_lock_sha256=release.lock_sha256, audience="local")
    assert frozen.lock_sha256 == release.lock_sha256
    with pytest.raises(CatalogError):
        export_frozen_catalog_release(cat_dir, expected_lock_sha256="0" * 64)

    # Evaluate `when`-discriminated relationships on materialized seed Parquet rows
    rels_by_id = {rel["id"]: rel for rel in cat["relationships"]}
    em_rows = pq.read_table(data_dir / "tables/linked/entity-matches.parquet").to_pylist()
    bio_rows = pq.read_table(data_dir / "tables/source/bioguide-members-ref.parquet").to_pylist()
    sam_rows = pq.read_table(data_dir / "tables/source/sam-entities-ref.parquet").to_pylist()
    fjc_rows = pq.read_table(data_dir / "tables/source/fjc-judges-ref.parquet").to_pylist()
    fec_comm_rows = pq.read_table(data_dir / "tables/source/fec-committees-ref.parquet").to_pylist()
    people_rows = pq.read_table(data_dir / "tables/linked/people.parquet").to_pylist()
    org_rows = pq.read_table(data_dir / "tables/linked/organizations.parquet").to_pylist()

    bio_matches = match_relationship_rows(rels_by_id["urn:spicyentities:relationship:entity-matches-bioguide"], em_rows, bio_rows)
    assert {m["targetRow"]["bioguide_id"] for m in bio_matches} == {"X999991", "X999992"}
    assert all(m["sourceRow"]["source_system"] == "bioguide" for m in bio_matches)

    sam_matches = match_relationship_rows(rels_by_id["urn:spicyentities:relationship:entity-matches-sam"], em_rows, sam_rows)
    sam_row, = (m["targetRow"] for m in sam_matches)
    assert (sam_row["uei"], sam_row["legal_business_name"], sam_row["cage_code"]) == (
        "YLQMY5SGNE55", "3M COMPANY", "76381",
    )
    assert sam_row["ein"] is None
    assert sam_row["registration_status"] == "active"
    sam_digest = SAM_ENTITY_3M_PUBLIC_PIN.sha256.removeprefix("sha256:")
    assert sam_row["source_sha256"] == sam_digest
    assert len(sam_rows) == 1

    fjc_matches = match_relationship_rows(rels_by_id["urn:spicyentities:relationship:entity-matches-fjc"], em_rows, fjc_rows)
    assert {m["targetRow"]["fjc_nid"] for m in fjc_matches} == {"999999991", "999999992"}

    fec_comm_matches = match_relationship_rows(
        rels_by_id["urn:spicyentities:relationship:entity-matches-fec-committee"],
        em_rows,
        fec_comm_rows,
    )
    assert [m["targetRow"]["committee_id"] for m in fec_comm_matches] == ["C99999993"]
    ledger = load_ledger()
    pac = ledger.id_for("organization", "fec_committee", "C99999993")
    sponsor = ledger.id_for("organization", "ein", "999999902")
    assert fec_comm_matches[0]["sourceRow"]["entity_id"] == pac
    assert fec_comm_matches[0]["sourceRow"]["override_id"] is None
    identifiers = pq.read_table(data_dir / "tables/linked/entity-identifiers.parquet").to_pylist()
    assert {row["org_id"] for row in identifiers if row["source_identifier"] == "C99999993"} == {pac}
    assert {row["entity_id"] for row in em_rows if row["source_key"] == "999999902"} == {sponsor}
    # The sponsor is an edge, not a column: FEC names the PAC's connected organization by name only, and
    # that mention resolves to the association only through the seed's positive judgement (no name matching).
    projected = pq.read_table(data_dir / "tables/answers/projected-relationships.parquet").to_pylist()
    sponsor_edge, = (row for row in projected if row["relationship_type"] == "connected_organization"
                     and row["subject_identifier"] == "C99999993")
    assert (sponsor_edge["subject_entity_id"], sponsor_edge["object_entity_id"]) == (pac, sponsor)
    assert sponsor_edge["object_system"] == "org_mention" and sponsor_edge["audience"] == "internal_evidence_only"
    # The LDA self-filer's representation edge joins one entity to itself, the self-loop guard's one exception.
    self_filer, = (row for row in projected if row["relationship_type"] == "lobbies_for"
                   and row["subject_identifier"] == "999999901")
    assert (self_filer["subject_entity_id"], self_filer["object_entity_id"], self_filer["role_detail"]) == (
        sponsor, sponsor, "in_house")
    assert "org_mention" not in {row["source_system"] for row in identifiers}

    person_target_matches = match_relationship_rows(
        rels_by_id["urn:spicyentities:relationship:entity-matches-person-target"],
        em_rows,
        people_rows,
    )
    assert len(person_target_matches) == 7
    assert all(m["sourceRow"]["entity_kind"] == "person" for m in person_target_matches)

    org_target_matches = match_relationship_rows(
        rels_by_id["urn:spicyentities:relationship:entity-matches-org-target"],
        em_rows,
        org_rows,
    )
    assert len(org_target_matches) == 4
    assert all(m["sourceRow"]["entity_kind"] == "organization" for m in org_target_matches)

    # Execute live SQL recipes & queries against the materialized seed release via DocSpec!
    query_ev = tmp_path / "query_ev"
    query_ev.mkdir(parents=True, exist_ok=True)
    adapter = DocSpecAdapter(docspec_bin, DEFAULT_DOCSPEC_LIMITS, evidence_dir=query_ev, timeout=30)
    # The query evidence root is separate from the generation and its data.
    permitted = (cat_dir, data_dir, tmp_path)

    as_of = f"'{SEED_OBSERVED_AT[:10]}'"
    # Resolve the original fixtures and selected agencies through the production ledger.
    # Subtracting known landings from the ledger puts every new source in the SQL filter.
    from spicyentities.agencies import seed_agencies

    agencies = seed_agencies(load_agency_view(), (19, 45, 49, 145, 159, 221, 268, 492, 559))
    specs = _constructed_and_agency_specs(agencies, sam_row["uei"], sam_row["legal_business_name"])
    fixture_ids = sorted(ledger.id_for(spec["kind"], *spec["anchor"]) for spec in specs)
    assert len(set(fixture_ids)) == len(specs)

    def fixtures_only(sql: str, key: str) -> str:
        ids = ", ".join(f"'{entity_id}'" for entity_id in fixture_ids)
        return f"SELECT * FROM ({sql}) AS answer WHERE {key} IN ({ids}) ORDER BY {key}"

    person_sql = fixtures_only((DATAMAP_ROOT / "answers/sql/person_crosswalk.sql").read_text(encoding="utf-8").replace(
        "$as_of", as_of), "person_id")
    person_ans = execute_catalog_sql(
        cat_dir,
        expected_lock_sha256=release.lock_sha256,
        bindings={
            "people": release.bindings["linked/people"],
            "entity_identifiers": release.bindings["linked/entity-identifiers"],
            "projected_relationships": release.bindings["answers/projected-relationships"],
        },
        sql=person_sql,
        adapter=adapter,
        scratch=tmp_path / "scratch_person",
        permitted_roots=permitted,
        max_rows=50,
    )
    assert person_ans["status"] == "succeeded", person_ans.get("reason", person_ans)
    by_person = {row["person_id"]: row for row in person_ans["rows"]}
    avery = ledger.id_for("person", "bioguide", "X999991")
    assert by_person[avery]["bioguide_id"] == "X999991"
    assert by_person[avery]["fec_candidate_id"] == "H8CA99991"
    assert by_person[avery]["identifier_count"] == 2
    assert by_person[avery]["affiliation_count"] == 0  # internal fixture edges are excluded
    assert by_person[ledger.id_for("person", "fjc", "999999992")]["fjc_nid"] == "999999992"
    assert by_person[ledger.id_for("person", "nppes", "1999999919")]["npi"] == "1999999919"
    # Two people named Avery Example stay two entities: identity is never name-derived.
    namesakes = sorted(row["person_id"] for row in person_ans["rows"] if row["canonical_name"] == "Avery Example")
    assert namesakes == sorted([avery, ledger.id_for("person", "nppes", "1999999927")])
    # The FEC-issued duplicate of Morgan answers through its redirect.
    duplicate = ledger.id_for("person", "fec_candidate", "S8NY99992")
    assert (by_person[duplicate]["status"], by_person[duplicate]["identifier_count"]) == ("duplicate", 0)
    # The constructed fixture people test guards, not publication: all internal (ss-kssi R3). Real officials
    # from the Phase 2 bundles are published explicitly (checked on the landing, not here).
    assert {row["audience"] for row in person_ans["rows"]} == {"internal_evidence_only"}

    org_sql = fixtures_only((DATAMAP_ROOT / "answers/sql/organization_crosswalk.sql").read_text(encoding="utf-8").replace(
        "$as_of", as_of), "org_id")
    org_ans = execute_catalog_sql(
        cat_dir,
        expected_lock_sha256=release.lock_sha256,
        bindings={
            "organizations": release.bindings["linked/organizations"],
            "entity_identifiers": release.bindings["linked/entity-identifiers"],
            "projected_relationships": release.bindings["answers/projected-relationships"],
        },
        sql=org_sql,
        adapter=adapter,
        scratch=tmp_path / "scratch_org",
        permitted_roots=permitted,
        max_rows=50,
    )
    assert org_ans["status"] == "succeeded", org_ans
    by_org = {row["org_id"]: row for row in org_ans["rows"]}
    assert set(by_person) | set(by_org) == set(fixture_ids)
    three_m = ledger.id_for("organization", "sam", "YLQMY5SGNE55")
    manufacturing = ledger.id_for("organization", "sec", "9999999901")
    assert by_org[three_m]["uei"] == "YLQMY5SGNE55"
    assert by_org[three_m]["sec_cik"] is None
    assert by_org[three_m]["ein"] is None
    assert by_org[three_m]["identifier_count"] == 1
    assert by_org[manufacturing]["sec_cik"] == "9999999901"
    assert by_org[manufacturing]["identifier_count"] == 4
    # Sponsor and PAC stay distinct; the EIN belongs to the sponsor only.
    assert by_org[sponsor]["fec_committee_id"] is None
    assert (by_org[sponsor]["ein"], by_org[pac]["ein"]) == ("999999902", None)
    assert by_org[pac]["fec_committee_id"] == "C99999993"
    assert by_org[sponsor]["lda_registrant_id"] == "999999901"
    faa = ledger.id_for("organization", "federal_agencies", "federal-aviation-administration")
    assert by_org[faa]["agency_code"] == "FAA"
    assert by_org[faa]["parent_org_id"] == ledger.id_for("organization", "federal_agencies", "transportation-department")
    # HCFA's rename to CMS is one entity: a former label and a lifecycle event, not a second organization.
    cms = ledger.id_for("organization", "federal_agencies", "centers-for-medicare-medicaid-services")
    assert (by_org[cms]["agency_id"], by_org[cms]["agency_code"]) == ("centers-for-medicare-medicaid-services", "CMS")
    assert not any(row["canonical_name"] == "Health Care Finance Administration" for row in org_ans["rows"])
    # Dated answers: before the 2001-06-29 rename the entity answers with HCFA's slug and no CMS code.
    early = execute_catalog_sql(
        cat_dir, expected_lock_sha256=release.lock_sha256,
        bindings={"organizations": release.bindings["linked/organizations"],
                  "entity_identifiers": release.bindings["linked/entity-identifiers"],
                  "projected_relationships": release.bindings["answers/projected-relationships"]},
        sql=fixtures_only((DATAMAP_ROOT / "answers/sql/organization_crosswalk.sql").read_text(encoding="utf-8").replace(
            "$as_of", "'2001-06-01'"), "org_id"),
        adapter=adapter, scratch=tmp_path / "scratch_org_2001", permitted_roots=permitted, max_rows=50,
    )
    assert early["status"] == "succeeded", early
    hcfa_era, = (row for row in early["rows"] if row["org_id"] == cms)
    assert (hcfa_era["agency_id"], hcfa_era["agency_code"]) == ("health-care-finance-administration", None)
    labels = pq.read_table(data_dir / "tables/linked/entity-labels.parquet",
                           filters=[("entity_id", "=", cms)]).to_pylist()
    assert {(row["label_kind"], row["label"], row["valid_through"]) for row in labels if row["entity_id"] == cms} == {
        ("canonical", "Centers for Medicare & Medicaid Services", None), ("short", "CMS", None),
        ("former", "Health Care Finance Administration", date(2001, 6, 29)), ("former", "HCFA", date(2001, 6, 29)),
    }
    event, = (row for row in pq.read_table(data_dir / "tables/linked/entity-lifecycle-events.parquet").to_pylist()
              if row["entity_id"] == cms)
    assert (event["event_kind"], event["effective_on"]) == ("renamed", date(2001, 6, 29))
    assert event["evidence"].endswith("#event:fr559")
    resolution = {row["entity_id"]: row for row in pq.read_table(
        data_dir / "tables/answers/entity-resolution.parquet", filters=[("entity_id", "in", fixture_ids)]).to_pylist()}
    assert set(resolution) == set(fixture_ids)
    assert resolution[duplicate]["current_entity_id"] == ledger.id_for("person", "bioguide", "X999992")
    assert resolution[duplicate]["resolution_status"] == "redirected"
    assert all((row["resolution_status"], row["current_entity_id"]) == ("current", entity_id)
               for entity_id, row in resolution.items() if entity_id != duplicate)

    manifest_record = versions[release.bindings["linked/entity-matches"]]["record"]
    manifest_path = Path(unquote(urlsplit(manifest_record["uri"]).path))
    assert manifest_path == data_dir.resolve() / "seed-manifest.json"
    manifest_bytes = manifest_path.read_bytes()
    assert sha256(manifest_bytes).hexdigest() == manifest_record["sha256"]
    manifest = json.loads(manifest_bytes)
    assert manifest["matchCoverage"]["regulations_gov_comment"] == "uncovered"
    sam_input = next(src for src in manifest["sources"] if src["system"] == "sam")
    sam_bytes = (data_dir / sam_input["path"]).read_bytes()
    assert sam_bytes == (FIXTURES_DIR / "sam-entity-3m-public.json").read_bytes()
    assert sha256(sam_bytes).hexdigest() == sam_input["sha256"] == sam_digest

    constructed = _seed_source_payloads()
    for src in manifest["sources"]:
        if src["provenance"] == "constructed_fixture":
            alias, _ = constructed[src["system"]]
            raw = (data_dir / src["path"]).read_bytes()
            assert sha256(raw).hexdigest() == src["sha256"]
            # The roster table also holds the pinned snapshot; a constructed source owns only the rows citing it.
            rows = pq.read_table(data_dir / f"tables/{alias}.parquet",
                                 filters=[("source_sha256", "=", src["sha256"])]).to_pylist()
            assert {row.pop("source_sha256") for row in rows} == {src["sha256"]}
            assert json.loads(json.dumps(rows, default=lambda value: value.isoformat())) == json.loads(raw)["records"]

    agency_input = next(src for src in manifest["sources"] if src["system"] == "federal_agencies")
    agency_bytes = (data_dir / agency_input["path"]).read_bytes()
    assert agency_bytes == load_agency_view().organizations_bytes
    view = load_agency_view()
    registry_view = {"viewId": view.view_id, "manifestSha256": view.manifest_sha256}
    assert agency_input["registryView"] == registry_view
    assert agency_source["reference"]["value"]["registryView"] == registry_view
    agency_sha = sha256(agency_bytes).hexdigest()
    assert agency_input["sha256"] == agency_sha

    agency_lookup = execute_catalog_sql(
        cat_dir,
        expected_lock_sha256=frozen.lock_sha256,
        bindings={
            "agencies": release.bindings["source/federal-agencies"],
            "organizations": release.bindings["linked/organizations"],
            "crosswalk": release.bindings["answers/organization-crosswalk"],
        },
        sql="""
WITH requested(short_name) AS (VALUES ('ACF'), ('ATF'), ('USDA'), ('ZZNONE'))
SELECT r.short_name, a.fr_numeric_id, p.short_name AS parent_code, p.fr_numeric_id AS parent_id,
       x.org_id, a.source_sha256,
       CASE WHEN x.org_id IS NULL THEN 'unresolved' ELSE 'resolved' END AS status
FROM requested AS r
LEFT JOIN agencies a ON r.short_name = a.short_name
LEFT JOIN crosswalk x ON a.agency_id = x.agency_id
LEFT JOIN organizations o ON x.org_id = o.org_id
LEFT JOIN agencies p ON a.parent_agency_id = p.agency_id
ORDER BY r.short_name
""",
        adapter=adapter,
        scratch=tmp_path / "scratch_agencies",
        permitted_roots=permitted,
    )
    assert agency_lookup["status"] == "succeeded", agency_lookup
    assert [
        (row["short_name"], row["fr_numeric_id"], row["parent_code"], row["parent_id"],
         row["org_id"], row["source_sha256"], row["status"])
        for row in agency_lookup["rows"]
    ] == [
        ("ACF", 49, "HHS", 221, ledger.id_for("organization", "federal_agencies", "children-and-families-administration"),
         agency_sha, "resolved"),
        ("ATF", 19, "DOJ", 268, ledger.id_for("organization", "federal_agencies", "alcohol-tobacco-firearms-and-explosives-bureau"),
         agency_sha, "resolved"),
        # Every view agency lands since seed-v14 (USDA was outside the nine-agency seed before).
        ("USDA", 12, None, None, ledger.id_for("organization", "federal_agencies", "agriculture-department"),
         agency_sha, "resolved"),
        ("ZZNONE", None, None, None, None, None, "unresolved"),
    ]

    # Inject a job failure against the actual release, after project and schema preflight.
    before = (_snapshot(cat_dir), _snapshot(data_dir))
    failing = _load_ddk_seed_backend()

    def fail_job(*args, **kwargs):
        raise RuntimeError("Injected DocSpec failure")

    failing.execute_job = fail_job
    with pytest.raises(RuntimeError, match="Injected DocSpec failure"):
        build_seed_release(
            release.catalog_selector, data_dir=release.data_selector, backend=failing, docspec=docspec_bin,
            overwrite=True,
        )
    assert (_snapshot(cat_dir), _snapshot(data_dir)) == before
    assert release.catalog_selector.resolve(strict=True) == cat_dir
    assert release.data_selector.resolve(strict=True) == data_dir

    # Verify downstream peer catalog binding (`peer_catalogs={"spicyentities": cat_dir}`)!
    consumer = tmp_path / "consumer_stack"
    (consumer / "definitions").mkdir(parents=True)
    for stem in ("person-id", "org-id"):
        (consumer / "definitions" / f"{stem}.json").write_bytes((DATAMAP_ROOT / "definitions" / f"{stem}.json").read_bytes())
    (consumer / "appearances.odcs.json").write_text(
        json.dumps(
            {
                "apiVersion": "v3.2.0",
                "kind": "DataContract",
                "id": "urn:test:consumer:appearances",
                "version": "0.1.0",
                "name": "Appearances",
                "status": "active",
                "schema": [
                    {
                        "id": "appearances",
                        "name": "appearances",
                        "logicalType": "object",
                        "physicalType": "table",
                        "properties": [
                            {"name": "appearance_id", "logicalType": "string", "primaryKey": True, "primaryKeyPosition": 1, "required": True},
                            {"name": "witness_person_id", "logicalType": "string", "authoritativeDefinitions": [{"type": "definition", "url": "definitions/person-id.json"}]},
                            {"name": "employer_org_id", "logicalType": "string", "authoritativeDefinitions": [{"type": "definition", "url": "definitions/org-id.json"}]},
                        ],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    (consumer / "product.odps.json").write_text(
        json.dumps(
            {
                "apiVersion": "v1.1.0",
                "kind": "DataProduct",
                "id": "urn:test:consumer:product",
                "version": "0.1.0",
                "name": "Consumer Product",
                "status": "active",
                "description": {"purpose": "Peer binding verification"},
                "outputPorts": [{"name": "appearances", "contractId": "urn:test:consumer:appearances", "version": "0.1.0"}],
            }
        ),
        encoding="utf-8",
    )
    (consumer / "project.ddk.json").write_text(
        json.dumps(
            {
                "specVersion": "0.1",
                "kind": "project",
                "id": "urn:test:consumer:project",
                "version": "0.1.0",
                "artifacts": {
                    "person-id": {"kind": "definition", "path": "definitions/person-id.json"},
                    "org-id": {"kind": "definition", "path": "definitions/org-id.json"},
                    "appearances": {
                        "kind": "dataset",
                        "path": "appearances.odcs.json",
                        "object": "appearances",
                        "catalogId": "urn:test:consumer:dataset:appearances",
                        "role": "derived",
                        "origin": "rule",
                    },
                    "prod": {"kind": "product", "path": "product.odps.json"},
                },
                "requiredChecks": ["core.documents", "core.references", "core.datasets", "core.policies"],
                "catalog": {
                    "id": "urn:test:consumer:catalog",
                    "imports": {
                        "spicyentities": {
                            "id": CATALOG_URN,
                            "audience": "local",
                            "lockSha256": release.lock_sha256,
                        }
                    },
                    "ports": [{"product": "prod", "direction": "output", "port": "appearances", "version": "0.1.0", "dataset": "appearances"}],
                    "relationships": [
                        {
                            "id": "urn:test:rel:witness-person",
                            "source": {"dataset": "appearances", "paths": [[{"field": "witness_person_id"}]]},
                            "target": {"catalog": "spicyentities", "dataset": "linked/people", "paths": [[{"field": "person_id"}]]},
                            "match": "equal",
                            "cardinality": "many_to_one",
                            "scope": "version_pair",
                            "resolution": "unresolved_allowed",
                            "nulls": "skip",
                            "meaning": "Links witness to canonical spicyentities person.",
                        },
                        {
                            "id": "urn:test:rel:employer-org",
                            "source": {"dataset": "appearances", "paths": [[{"field": "employer_org_id"}]]},
                            "target": {"catalog": "spicyentities", "dataset": "linked/organizations", "paths": [[{"field": "org_id"}]]},
                            "match": "equal",
                            "cardinality": "many_to_one",
                            "scope": "version_pair",
                            "resolution": "unresolved_allowed",
                            "nulls": "skip",
                            "meaning": "Links employer to canonical spicyentities organization.",
                        },
                    ],
                },
            }
        ),
        encoding="utf-8",
    )
    (consumer / "metadata.json").write_text(
        json.dumps({"illustrative": True, "sources": [], "versions": [], "representations": [], "releases": [], "selections": []}),
        encoding="utf-8",
    )

    peer_res = assemble_catalog(
        consumer / "project.ddk.json",
        metadata=consumer / "metadata.json",
        metadata_adapter="example",
        peer_catalogs={"spicyentities": cat_dir},
        permitted_roots=(consumer, cat_dir),
    )
    assert peer_res.report["decision"] == "passed", peer_res.report


COMMENT_SYSTEM = "regulations_gov_comment"


def _run_docket_sql(tmp_path, docspec_bin, *, sql, inputs, pins=None):
    from ddk.adapters.docspec import DocSpecAdapter

    scratch = tmp_path / "scratch"
    scratch.mkdir(parents=True)
    adapter = DocSpecAdapter(docspec_bin, DEFAULT_DOCSPEC_LIMITS, evidence_dir=tmp_path / "evidence", timeout=30)
    result = adapter.execute(
        {
            "scratch": str(scratch),
            "inputs": [{"kind": "parquet", "name": name, "path": str(path)} for name, path in inputs.items()],
            "steps": [],
            "outputs": [],
            "queries": [{"name": "docket_answer", "sql": sql}],
        },
        input_digests=pins,
    )
    assert result["status"] == "succeeded", result.get("reason", result)
    return result["result"]["queries"][0]["data"]


@pytest.mark.ddk_integration
def test_seed_coverage_gate_checks_catalog_and_manifest_pins(seed_release) -> None:
    from ddk.catalog_access import CatalogError

    def read_coverage(pin=seed_release.lock_sha256):
        return read_seed_match_coverage(seed_release.catalog_dir, expected_lock_sha256=pin,
                                        backend=_load_ddk_seed_backend())

    coverage = read_coverage()
    assert coverage[COMMENT_SYSTEM] == "uncovered"
    assert coverage["sam"] == "illustrative"
    with pytest.raises(ValueError, match="regulations_gov_comment is uncovered"):
        require_complete_match_coverage(coverage, COMMENT_SYSTEM)
    with pytest.raises(CatalogError, match="external pin"):
        read_coverage("0" * 64)

    manifest = seed_release.data_dir / "seed-manifest.json"
    original = manifest.read_bytes()
    try:
        changed = json.loads(original)
        changed["matchCoverage"][COMMENT_SYSTEM] = "complete"
        manifest.write_text(json.dumps(changed), encoding="utf-8")
        with pytest.raises(ValueError, match="locked SHA-256"):
            read_coverage()
    finally:
        manifest.write_bytes(original)

@pytest.mark.ddk_integration
def test_dated_successions_land_and_the_walk_matches_the_view(seed_release) -> None:
    """GB7 (G2 owner round): View 1.7's events, the pinned termination facts, owner D's open succession and the
    G2-Q1 absorptions, read back from the release; then the walk's parity with the view's current-successors member.

    What the parity cannot see: both sides derive from the same sealed event rows, so it proves the walk is
    implemented as the view's, not that the events are true. Renames fold FR ids into one entity (spicyentities
    only), so the view's pairs are compared after mapping each FR id to the entity holding it."""
    from spicyentities.agencies import CURRENT_SUCCESSORS_MEMBER, FR_AGENCY_IRI_PREFIX

    tables = seed_release.data_dir / "tables"
    ledger = load_ledger()

    def org(slug: str) -> str:
        return ledger.id_for("organization", "federal_agencies", slug)

    federal_agencies = pq.read_table(
        tables / "linked/organizations.parquet",
        filters=[("org_kind", "=", "federal_agency")],
    ).to_pylist()
    legislative_bodies = pq.read_table(
        tables / "linked/organizations.parquet",
        filters=[("org_kind", "=", "legislative_body")],
    ).to_pylist()
    assert len(federal_agencies) == 463
    assert [row["org_id"] for row in legislative_bodies] == [org("u-s-house-of-representatives")]
    agencies = {row["org_id"]: row for row in (*federal_agencies, *legislative_bodies)}
    assert len(agencies) == 464  # 463 federal_agency (FR + FH-only CISA) + 1 legislative_body (U.S. House).
    resolution = {row["entity_id"]: row for row in pq.read_table(tables / "answers/entity-resolution.parquet", filters=[
        ("entity_id", "in", sorted(agencies))]).to_pylist()}
    identifiers = pq.read_table(tables / "linked/entity-identifiers.parquet", filters=[
        ("org_id", "in", sorted(agencies))]).to_pylist()
    events = [row for row in pq.read_table(tables / "linked/entity-lifecycle-events.parquet").to_pylist()
              if row["entity_id"] in agencies]

    def walk(slug: str) -> list[str] | None:
        ids = resolution[org(slug)]["current_successor_entity_ids"]
        return None if ids is None else ids.split(" ")

    def held(entity_id: str) -> set[tuple[str, str, date | None]]:
        return {(row["source_system"], row["source_identifier"], row["valid_through"]) for row in identifiers
                if row["org_id"] == entity_id}

    ots, imls, treasury, mma = (org(slug) for slug in (
        "thrift-supervision-office", "institute-of-museum-and-library-services", "treasury-department",
        "marine-minerals-administration"))
    ots_successors = sorted(org(slug) for slug in (
        "comptroller-of-the-currency", "federal-deposit-insurance-corporation", "federal-reserve-system",
        "consumer-financial-protection-bureau"))
    # C4: OTS split four ways on its abolition, identifiers end-dated with it.
    assert (agencies[ots]["status"], resolution[ots]["current_entity_id"]) == ("split", None)
    assert resolution[ots]["successor_entity_ids"].split(" ") == walk("thrift-supervision-office") == ots_successors
    assert {vt for _, _, vt in held(ots)} == {date(2011, 10, 19)}
    assert {("federal_agencies", "thrift-supervision-office"), ("federal_register_agency", "489"),
            ("regulations_gov_agency", "OTS")} <= {(system, value) for system, value, _ in held(ots)}
    # C5/C3: transfers into existing bodies leave inactive agencies whose records still answer.
    for slug, target, on in (("national-commission-on-libraries-and-information-science", imls, date(2010, 12, 22)),
                             ("thrift-depositor-protection-oversight-board", treasury, date(1998, 10, 28))):
        entity = org(slug)
        assert (agencies[entity]["status"], resolution[entity]["current_entity_id"], walk(slug)) == (
            "inactive", entity, [target])
        assert {vt for _, _, vt in held(entity)} == {None}
        assert [(e["event_kind"], e["effective_on"], e["related_entity_id"]) for e in events
                if e["entity_id"] == entity] == [("deactivated", on, target)]
    # C1/C2: terminations end inactive with an undirected, dated event and nothing to walk.
    for slug, on in (("panama-canal-commission", date(2004, 10, 1)), ("travel-and-tourism-administration",
                     date(1996, 10, 11)), ("technology-administration", date(2007, 8, 9))):
        entity = org(slug)
        assert (agencies[entity]["status"], walk(slug)) == ("inactive", None)
        event, = (e for e in events if e["entity_id"] == entity)
        assert (event["event_kind"], event["effective_on"], event["related_entity_id"]) == ("deactivated", on, None)
        assert event["evidence"].startswith("https://www.govinfo.gov/content/pkg/STATUTE-")
    # Owner D: BOEM and BSEE stay current with open identifiers while FR issues them; today they are MMA.
    for slug in ("ocean-energy-management-bureau", "safety-and-environmental-enforcement-bureau"):
        entity = org(slug)
        assert (agencies[entity]["status"], resolution[entity]["current_entity_id"], walk(slug)) == (
            "active", entity, [mma])
        assert {vt for _, _, vt in held(entity)} == {None}
        assert [(e["event_kind"], e["effective_on"], e["related_entity_id"]) for e in events
                if e["entity_id"] == entity] == [("merged", date(2026, 7, 10), mma)]
    assert walk("ocean-energy-management-regulation-and-enforcement-bureau") == [mma]  # BOEMRE, via 575 and 576
    assert walk("arms-control-and-disarmament-agency") == [org("state-department")]
    # G2-Q1: NBS, ACTION and FHFB are their own inactive entities, absorbed by USGS, CNCS and FHFA.
    for slug, into, value in (("national-biological-service", "geological-survey", "306"),
                              ("action", "corporation-for-national-and-community-service", "557"),
                              ("federal-housing-finance-board", "federal-housing-finance-agency", "175")):
        entity = org(slug)
        assert (agencies[entity]["status"], walk(slug)) == ("inactive", [org(into)])
        assert ("federal_register_agency", value, None) in held(entity)
        assert walk(into) is None and {vf for row in identifiers if row["org_id"] == org(into)
                                       for vf in [row["valid_from"]]} == {None}
    assert {("regulations_gov_agency", "FHFB", None), ("lcnaf", "no91008750", None)} <= held(
        org("federal-housing-finance-board"))
    cisa = ledger.id_for("organization", "federal_hierarchy_org", "500044551")
    assert agencies[cisa]["parent_org_id"] == org("homeland-security-department")
    published, = pq.read_table(tables / "answers/organization-crosswalk.parquet",
                               filters=[("agency_code", "=", "CISA")]).to_pylist()
    assert (published["org_id"], published["status"], published["audience"], published["agency_id"]) == (
        cisa, "active", "publishable", None)
    assert held(cisa) == {("federal_hierarchy_org", "500044551", None), ("regulations_gov_agency", "CISA", None)}
    assert [(e["event_kind"], e["effective_on"]) for e in events if e["entity_id"] == cisa] == [
        ("renamed", date(2018, 11, 16))]
    assert sum(e["event_kind"] == "renamed" and e["entity_id"] != cisa for e in events) == 10
    # The retired hold path emits nothing new; its two closed rows stay as the settlement record (rulings.SETTLED_RECORDS).
    queue = pq.read_table(tables / "linked/review-queue.parquet",
                          columns=["queue_id", "category", "disposition", "ruling"]).to_pylist()
    assert sorted((row["queue_id"], row["disposition"], row["ruling"]) for row in queue
                  if row["category"] == "agency-succession-held") == [
        ("rq-8402da0404e8e970", "closed", "e3-s14-succession-walk"),
        ("rq-aad85cb357a1bef3", "closed", "e3-s14-succession-walk")]
    # The eight dual-code rows keep their View 1.6 ids across the view bump (ss-7jtp); the re-keyed copies are gone.
    assert sorted(row["queue_id"] for row in queue if row["category"] == "regulations-gov-code-ambiguous") == sorted(
        row["queue_id"] for row, _ in SETTLED_RECORDS if row["category"] == "regulations-gov-code-ambiguous")
    assert not {row["queue_id"] for row in queue} & set(WITHDRAWN_QUEUE_ROWS)

    # Parity with View 1.7's derived current successors, after folding renamed FR ids into their entity.
    entity_of = {row["source_identifier"]: row["org_id"] for row in identifiers
                 if row["source_system"] == "federal_register_agency"}
    expected = {(entity_of[str(row["original"].removeprefix(FR_AGENCY_IRI_PREFIX))],
                 entity_of[str(row["successor"].removeprefix(FR_AGENCY_IRI_PREFIX))])
                for row in load_agency_view().members[CURRENT_SUCCESSORS_MEMBER][1]}
    expected = {(a, b) for a, b in expected if a != b}
    walked = {(entity_id, target) for entity_id, row in resolution.items()
              if row["current_successor_entity_ids"] for target in row["current_successor_entity_ids"].split(" ")}
    assert walked == expected
    # The view's 38 pairs fold to 37 (MMS 289 shares BOEMRE 568's entity), 9 of them the renames' self-pairs.
    assert len(walked) == 28


@pytest.mark.ddk_integration("DDK_SPICYGOV_DOCKET_COMMENTS_SQL")
def test_spicygov_docket_recipe_and_coverage_gate(tmp_path, docspec_bin, seed_release) -> None:
    _check_docket_recipe(
        tmp_path, docspec_bin, seed_release.catalog_dir, seed_release.lock_sha256,
        expected_version_id=seed_release.bindings["linked/entity-matches"],
    )


@pytest.mark.ddk_integration(
    "DDK_SPICYGOV_DOCKET_COMMENTS_SQL", "DDK_PREVIEW_SPICYENTITIES_DIR", "DDK_PREVIEW_SPICYENTITIES_LOCK_SHA256",
)
def test_precompiled_preview_docket_recipe_and_coverage_gate(tmp_path, docspec_bin) -> None:
    """Exercise the same consumer against an independently pinned catalog without rebuilding it."""
    assert PREVIEW_PEER_DIR is not None
    _check_docket_recipe(tmp_path, docspec_bin, PREVIEW_PEER_DIR, PREVIEW_PEER_PIN)


def _check_docket_recipe(
    tmp_path: Path, docspec_bin: str, catalog_dir: Path, lock_sha256: str, *, expected_version_id: str | None = None,
) -> None:
    from ddk.catalog_delivery import load_catalog_artifacts

    coverage = read_seed_match_coverage(catalog_dir, expected_lock_sha256=lock_sha256, backend=_load_ddk_seed_backend())
    assert coverage[COMMENT_SYSTEM] == "uncovered"
    with pytest.raises(ValueError, match="regulations_gov_comment is uncovered"):
        require_complete_match_coverage(coverage, COMMENT_SYSTEM)
    catalog = load_catalog_artifacts(catalog_dir, expected_lock_sha256=lock_sha256, audience="local")
    version, = (v for v in catalog.catalog["versions"] if v["dataset"] == "linked/entity-matches")
    if expected_version_id is not None:
        assert version["id"] == expected_version_id
    match_ref = version["reference"]["value"]
    matches = Path(unquote(urlsplit(match_ref["location"]).path))
    comments, rulemakings = tmp_path / "comments.parquet", tmp_path / "rulemakings.parquet"
    pq.write_table(pa.table({
        "comment_id": ["ACF-2026-0595-0001", "ACF-2026-0596-0001", "ACF-2026-0596-0002"],
        "docket_id": ["ACF-2026-0595", "ACF-2026-0596", "ACF-2026-0596"],
        "agency_code": ["ACF"] * 3,
        "duplicate_comments": [1, 1, 1],
        "posted_date": [date(2026, 10, 1)] * 3,
    }), comments)
    pq.write_table(pa.table({
        "docket_ids": [["ACF-2026-0595", "ACF-2026-0596"]],
        "proceeding_id": ["proceeding:example"],
        "agency_organization_id": ["org:agency"],
    }), rulemakings)

    # Frozen three-input recipe from spicygov-datamap 9d551d0. Only the organization answer should change.
    legacy_sql = (Path(__file__).parent / "data/docket-comments-v1.sql").read_text(encoding="utf-8")
    sql = Path(os.environ["DDK_SPICYGOV_DOCKET_COMMENTS_SQL"]).read_text(encoding="utf-8")
    inputs = {"regulations_comments": comments, "rulemakings": rulemakings, "entity_matches": matches}
    pins = {str(matches): match_ref["sha256"], str(comments): sha256(comments.read_bytes()).hexdigest()}
    legacy = _run_docket_sql(tmp_path / "legacy", docspec_bin, sql=legacy_sql, inputs=inputs, pins=pins)
    assert [(r["docket_id"], r["comments_posted"], r["organizations_commenting"]) for r in legacy] == [
        ("ACF-2026-0595", 1, 0), ("ACF-2026-0596", 2, 0),
    ]

    def coverage_file(status: str, entity_lock: str, *, second_only: bool = False) -> Path:
        path = tmp_path / f"{status}-coverage.parquet"
        rows = pa.table({
            "docket_id": ["ACF-2026-0595", "ACF-2026-0596"],
            "coverage_status": [status] * 2,
            "comments_posted": [1, 2],
            "entity_lock_sha256": [entity_lock] * 2,
            "comments_sha256": [pins[str(comments)]] * 2,
        })
        pq.write_table(rows.slice(1) if second_only else rows, path)
        return path

    uncovered = _run_docket_sql(
        tmp_path / "uncovered", docspec_bin, sql=sql, pins=pins,
        inputs={**inputs, "organization_coverage": coverage_file(coverage[COMMENT_SYSTEM], lock_sha256)},
    )
    assert uncovered == [
        {**row, "organizations_commenting": None, "organization_coverage_status": "uncovered"}
        for row in legacy
    ]

    # Isolate synthetic matches and coverage from the real release and its lock.
    complete_matches = tmp_path / "complete-matches.parquet"
    pq.write_table(pa.table({
        "source_key": ["ACF-2026-0595-0001", "ACF-2026-0596-0001", "ACF-2026-0596-0002"],
        "source_system": [COMMENT_SYSTEM] * 3,
        "entity_kind": ["person", "organization", "organization"],
        "entity_id": ["person:example", "org:example", "org:example"],
    }), complete_matches)
    synthetic = {**inputs, "entity_matches": complete_matches}
    synthetic_lock = sha256(b"synthetic docket catalog").hexdigest()
    partial_rows = _run_docket_sql(
        tmp_path / "partial", docspec_bin, sql=sql,
        inputs={**synthetic, "organization_coverage": coverage_file("partial", synthetic_lock, second_only=True)},
    )
    assert [(r["organization_coverage_status"], r["organizations_commenting"]) for r in partial_rows] == [
        ("missing", None), ("partial", None),
    ]
    require_complete_match_coverage({COMMENT_SYSTEM: "complete"}, COMMENT_SYSTEM)
    complete = _run_docket_sql(
        tmp_path / "complete", docspec_bin, sql=sql,
        inputs={**synthetic, "organization_coverage": coverage_file("complete", synthetic_lock)},
    )
    assert complete == [
        {**row, "organizations_commenting": count, "organization_coverage_status": "complete"}
        for row, count in zip(legacy, (0, 1), strict=True)
    ]


@pytest.mark.ddk_integration
def test_seed_release_uses_and_publishes_copied_project_recipe(tmp_path, docspec_bin) -> None:
    require_external_artifacts("Production seed release recipe test")
    from ddk.catalog_delivery import OUTPUT_SET, load_catalog_artifacts

    project_path = write_catalog_declarations(tmp_path / "copied")
    answers = project_path.parent / "answers"
    original = (answers / "sql/organization_crosswalk.sql").read_text(encoding="utf-8")
    replacement = answers / "sql/custom_organization_crosswalk.sql"
    sql = original.replace("o.canonical_name,", "CONCAT('Copied recipe: ', o.canonical_name) AS canonical_name,")
    assert sql != original
    replacement.write_text(sql, encoding="utf-8")
    answers_project = answers / "project.ddk.json"
    declarations = json.loads(answers_project.read_bytes())
    recipe = next(row for row in declarations["catalog"]["recipes"] if row["resultDataset"] == "organization-crosswalk")
    recipe["sql"] = replacement.relative_to(answers).as_posix()
    declarations["imports"]["seed-linked"] = {"path": "../linked/project.ddk.json"}
    recipe["inputs"]["organizations"] = "seed-linked/organizations"
    answers_project.write_text(json.dumps(declarations), encoding="utf-8")

    release = build_seed_release(tmp_path / "catalog", backend=_load_ddk_seed_backend(),
                                 docspec=docspec_bin, project_path=project_path)
    table = pq.read_table(release.data_dir / "tables/answers/organization-crosswalk.parquet")
    organizations = pq.read_table(release.data_dir / "tables/linked/organizations.parquet").to_pylist()
    expected = {row["org_id"]: f"Copied recipe: {row['canonical_name']}" for row in organizations}
    assert expected
    assert {row["org_id"]: row["canonical_name"] for row in table.to_pylist()} == expected

    captured = load_catalog_artifacts(release.catalog_dir, expected_lock_sha256=release.lock_sha256)
    published = next(row for row in captured.catalog["recipes"] if row["id"] == recipe["id"])
    assert published["resultDataset"] == "answers/organization-crosswalk"
    assert published["inputs"]["organizations"] == "linked/organizations"
    companion = published["sql"]
    body = replacement.read_bytes()
    assert captured.companions[companion] == body
    digest = sha256(body).hexdigest()
    assert {row["path"]: row["sha256"] for row in captured.catalog["files"]}[companion] == digest
    assert {row["path"]: row["sha256"] for row in captured.lock["extensions"][OUTPUT_SET]}[companion] == digest


@pytest.mark.ddk_integration
def test_seed_release_refuses_duplicate_crosswalk_keys_before_selection(tmp_path, docspec_bin) -> None:
    require_external_artifacts("Production seed release crosswalk guard test")
    from ddk.catalog import build_catalog
    from ddk.catalog_delivery import load_catalog_artifacts

    catalog, data = tmp_path / "catalog", tmp_path / "data"
    options = {"data_dir": data, "docspec": docspec_bin, "backend": _load_ddk_seed_backend()}
    res_a = build_seed_release(catalog, **options)
    project = write_catalog_declarations(tmp_path / "copied")
    crosswalk = project.parent / "answers/sql/person_crosswalk.sql"
    original = crosswalk.read_text(encoding="utf-8").rstrip().removesuffix(";")
    crosswalk.write_text(
        f"WITH valid_rows AS (\n{original}\n)\n"
        "SELECT * FROM valid_rows UNION ALL SELECT * FROM valid_rows\n",
        encoding="utf-8",
    )

    # The duplicate rows preserve the shape checked by the zero-row recipe gate.
    gate_dir = tmp_path / "shape-evidence"
    gate_dir.mkdir()
    report = build_catalog(
        project, output=tmp_path / "shape-only", required_groups=("catalog.recipes",),
        permitted_roots=(project.parent, tmp_path), docspec=docspec_bin,
        docspec_limits=DEFAULT_DOCSPEC_LIMITS, docspec_evidence_dir=gate_dir,
    )
    assert report["decision"] == "passed", report
    generations = set(res_a.catalog_dir.parent.parent.iterdir())

    with pytest.raises(ValueError, match=r"primary_key:unique for answers/person-crosswalk failed"):
        build_seed_release(catalog, **options, project_path=project, overwrite=True)

    assert catalog.resolve(strict=True) == res_a.catalog_dir
    assert data.resolve(strict=True) == res_a.data_dir
    assert set(res_a.catalog_dir.parent.parent.iterdir()) == generations
    captured = load_catalog_artifacts(res_a.catalog_dir, expected_lock_sha256=res_a.lock_sha256)
    assert captured.lock_sha256 == res_a.lock_sha256
    assert any(release["id"] == res_a.release_id for release in captured.catalog["releases"])


@pytest.mark.ddk_integration("DDK_PREVIEW_SPICYENTITIES_DIR", "DDK_PREVIEW_SPICYENTITIES_LOCK_SHA256")
def test_precompiled_preview_peer_artifact_is_valid() -> None:
    from ddk.catalog_delivery import export_frozen_catalog_release

    assert PREVIEW_PEER_DIR is not None
    frozen = export_frozen_catalog_release(PREVIEW_PEER_DIR, expected_lock_sha256=PREVIEW_PEER_PIN, audience="local")
    assert frozen.lock_sha256 == PREVIEW_PEER_PIN
    assert frozen.catalog["id"] == CATALOG_URN
    assert len(frozen.catalog["datasets"]) == len(EXPECTED_DATASETS)
    assert len(frozen.catalog["versions"]) == len(EXPECTED_DATASETS)
    assert len(frozen.catalog["releases"]) == 1
    assert len(frozen.catalog["selections"]) == 1


def test_catalog_declarations_are_deterministic_and_structurally_complete(tmp_path: Path) -> None:
    """Verify emitted declarations match the committed `datamap/` byte for byte and satisfy structural invariants."""
    emitted_root = tmp_path / "spicyentities_decl"
    project_file = write_catalog_declarations(emitted_root)
    assert project_file == emitted_root / "project.ddk.json"

    def tree(root: Path) -> dict[Path, bytes]:
        return {path.relative_to(root): path.read_bytes() for path in root.rglob("*") if path.is_file()}

    emitted = tree(emitted_root)
    assert any(rel.suffix == ".json" for rel in emitted), "write_catalog_declarations emitted no JSON files"
    committed = tree(DATAMAP_ROOT)
    assert sorted(committed) == sorted(emitted)
    drift = sorted(str(rel) for rel in emitted if committed[rel] != emitted[rel])
    assert drift == [], f"Declaration drift in {drift}"

    declared_datasets: set[str] = set()
    connected_datasets: set[str] = set()
    for layer in LAYERS:
        layer_project = json.loads((DATAMAP_ROOT / layer / "project.ddk.json").read_text(encoding="utf-8"))
        layer_artifacts = layer_project["artifacts"]
        contract_files = {
            art["path"]: json.loads((DATAMAP_ROOT / layer / art["path"]).read_text(encoding="utf-8"))
            for art in layer_artifacts.values()
            if art["kind"] == "dataset"
        }
        schemas_by_id = {
            (art_path, tbl["id"]): tbl
            for art_path, contract in contract_files.items()
            for tbl in contract["schema"]
        }
        for alias, art in layer_artifacts.items():
            if art["kind"] != "dataset":
                continue
            full_alias = f"{layer}/{alias}"
            declared_datasets.add(full_alias)
            tbl = schemas_by_id[(art["path"], art["object"])]
            pk_props = [p for p in tbl["properties"] if p.get("primaryKey")]
            assert pk_props, f"Dataset {full_alias} lacks a declared primaryKey"
            for prop in tbl["properties"]:
                for auth in prop.get("authoritativeDefinitions", ()):
                    if auth.get("type") == "definition":
                        target_def = (DATAMAP_ROOT / layer / auth["url"]).resolve()
                        assert target_def.is_file(), f"Missing definition {auth['url']} referenced by {full_alias}"

        for rel in layer_project["catalog"].get("relationships", ()):
            for side in ("source", "target"):
                ds_ref = rel[side]["dataset"]
                qualified = ds_ref.lstrip("/") if ds_ref.startswith("/") else f"{layer}/{ds_ref}"
                connected_datasets.add(qualified)

        for recipe in layer_project["catalog"].get("recipes", ()):
            sql_path = DATAMAP_ROOT / layer / recipe["sql"]
            assert sql_path.is_file() and sql_path.read_text(encoding="utf-8").strip(), f"Missing SQL {sql_path}"

    assert declared_datasets == EXPECTED_DATASETS
    assert sorted(declared_datasets - connected_datasets) == []


@pytest.mark.parametrize("relative", [
    ".", "answers", "answers/sql", "linked/linked.odcs.json", "answers/sql/person_crosswalk.sql",
    "project.ddk.json", "definitions/org-id.json",
])
def test_catalog_declaration_writer_preflights_symlinks(tmp_path: Path, relative: str) -> None:
    dest = tmp_path / "declarations"
    write_catalog_declarations(dest)
    # Changed sibling bytes reveal any early replacements before a later refusal.
    sibling = dest / "definitions/uei.json"
    sibling.write_bytes(b"keep this sibling")
    entry = dest / relative
    outside = tmp_path / "outside"
    is_directory = entry.is_dir()
    entry.rename(outside)
    sentinel = outside / "guard" if is_directory else outside
    sentinel.write_bytes(b"keep this external target")
    entry.symlink_to(outside, target_is_directory=is_directory)

    before = _snapshot(tmp_path)
    with pytest.raises(ValueError, match="symlink"):
        write_catalog_declarations(dest)
    if relative == ".":
        with pytest.raises(ValueError, match="symlink"):
            write_catalog_declarations(dest / "child")
    assert _snapshot(tmp_path) == before
    assert sentinel.read_bytes() == b"keep this external target"
    assert sibling.read_bytes() == b"keep this sibling"


def test_catalog_declarations_refuse_type_conflict_before_creating_directories(tmp_path: Path) -> None:
    dest = tmp_path / "declarations"
    (dest / "answers/sql/person_crosswalk.sql").mkdir(parents=True)
    before = _snapshot(tmp_path)
    with pytest.raises(ValueError, match="non-regular file"):
        write_catalog_declarations(dest)
    with pytest.raises(ValueError, match="parent traversal"):
        write_catalog_declarations(tmp_path / "missing" / ".." / dest.name)
    assert _snapshot(tmp_path) == before


def test_build_seed_release_requires_backend_without_clobbering_existing_output(tmp_path: Path) -> None:
    fake_runtime = tmp_path / "fake_runtime_bin"
    fake_runtime.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    existing_cat = tmp_path / "existing-cat"
    existing_cat.mkdir()
    sentinel = existing_cat / "sentinel.txt"
    sentinel.write_text("keep", encoding="utf-8")

    with pytest.raises(ValueError, match="SeedCatalogBackend"):
        build_seed_release(existing_cat, docspec=fake_runtime, overwrite=True)

    assert sentinel.read_text(encoding="utf-8") == "keep"


class _SeedBackend:
    """Minimal backend double for exercising release staging without DDK."""

    failure: str | None = None
    calls: list[str]

    def __init__(self) -> None:
        self.calls = []

    def check_project(self, *_args, **_kwargs):
        return {"decision": "passed"}

    def load_project(self, project_path, **_kwargs):
        projects, artifacts = {}, {}

        def load(path, namespace=""):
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

        def resolve(reference, namespace, kind):
            alias = reference[1:] if reference.startswith("/") else f"{namespace}/{reference}" if namespace else reference
            artifact = artifacts[alias]
            assert artifact.kind == kind
            return artifact

        load(project_path)
        return SimpleNamespace(projects=projects, artifacts=artifacts, resolve=resolve)

    def odcs_schema_to_pyarrow(self, schema, pa_module):
        return pa_module.schema([("probe", pa_module.int64())])

    def compile_quality_counters(self, schema, table_name):
        # This double writes probe rows and exercises staging without running SQL.
        return {"queries": [], "rules": []}

    def execute_job(self, *args, job_spec, **kwargs):
        self.calls.append("execute_job")
        if (self.failure == "execute_job"
                or (self.failure == "episodes_job" and job_spec["id"].endswith(":seed-materialize-episodes"))
                or (self.failure == "projection_job" and job_spec["id"].endswith(":seed-projections"))
                or (self.failure == "person_crosswalk_job" and job_spec["id"].endswith(":seed-crosswalk-people"))
                or (self.failure == "crosswalk_job" and job_spec["id"].endswith(":seed-crosswalk-orgs"))):
            raise RuntimeError("Injected job failure")
        for output in job_spec["outputs"]:
            pq.write_table(pa.table({"probe": [1]}), output["path"])
        return {"status": "succeeded"}

    def build_catalog(self, project_path, *, metadata, output, **kwargs):
        self.calls.append("build_catalog")
        output.mkdir()
        if self.failure == "build_catalog":
            raise RuntimeError("Injected catalog build failure")
        inventory = self.load_project(project_path)
        catalog_id = inventory.projects[""].value.get("catalog", {}).get("id")
        recipes, files = [], []
        for namespace, document in inventory.projects.items():
            for declaration in document.value.get("catalog", {}).get("recipes", ()):
                digest = sha256((document.path.parent / declaration["sql"]).read_bytes()).hexdigest()
                recipes.append({
                    "id": declaration["id"], "sql": digest,
                    "resultDataset": (
                        inventory.resolve(declaration["resultDataset"], namespace, "dataset").alias
                        if declaration.get("resultDataset") is not None
                        else None
                    ),
                    "inputs": {name: inventory.resolve(ref, namespace, "dataset").alias
                               for name, ref in declaration["inputs"].items()},
                })
                files.append({"path": digest, "sha256": digest})
        (output / "catalog.ddk.json").write_text(json.dumps({"id": catalog_id, "recipes": recipes, "files": files}))
        (output / "catalog.lock.json").write_bytes(metadata.read_bytes())
        return {"decision": "passed"}

    def export_frozen_catalog_release(self, catalog_dir, **kwargs):
        self.calls.append("export_frozen_catalog_release")
        if self.failure == "export_frozen_catalog_release":
            raise RuntimeError("Injected catalog export failure")
        return SimpleNamespace(
            lock_sha256=kwargs["expected_lock_sha256"],
            catalog_sha256=sha256((catalog_dir / "catalog.ddk.json").read_bytes()).hexdigest(),
            catalog=json.loads((catalog_dir / "catalog.ddk.json").read_bytes()),
        )


@pytest.fixture
def fake_docspec(tmp_path: Path) -> Path:
    runtime = tmp_path / "mock-docspec"
    runtime.write_text("#!/bin/sh\nexit 0\n")
    runtime.chmod(0o700)
    return runtime


@pytest.mark.parametrize("exists", [False, True])
def test_resolve_docspec_refuses_invalid_explicit_executable(tmp_path, fake_docspec, monkeypatch, exists) -> None:
    monkeypatch.setenv("DDK_DOCSPEC_BINARY", str(fake_docspec))
    invalid = tmp_path / "invalid-docspec"
    if exists:
        invalid.touch()
    assert resolve_docspec_binary() == str(fake_docspec)
    with pytest.raises(FileNotFoundError, match="invalid-docspec"):
        resolve_docspec_binary(invalid)


def test_seed_release_refuses_mismatched_project_before_staging(tmp_path, fake_docspec) -> None:
    project = write_catalog_declarations(tmp_path / "inputs")
    answers = project.parent / "answers/project.ddk.json"
    declarations = json.loads(answers.read_bytes())
    declarations["catalog"]["recipes"] = [
        recipe for recipe in declarations["catalog"]["recipes"]
        if recipe["id"] != "urn:spicyentities:recipe:witness-appearance-decisions"
    ]
    answers.write_text(json.dumps(declarations), encoding="utf-8")
    before = _snapshot(tmp_path)
    with pytest.raises(ValueError, match="Missing seed recipes.*witness-appearance-decisions"):
        build_seed_release(tmp_path / "catalog", project_path=project, backend=_SeedBackend(), docspec=fake_docspec)
    assert _snapshot(tmp_path) == before


@pytest.mark.parametrize("stage", ["project", "frozen"])
def test_seed_release_preserves_selection_on_foreign_catalog_id(tmp_path, fake_docspec, monkeypatch, stage) -> None:
    catalog, data = tmp_path / "catalog", tmp_path / "data"
    backend = _SeedBackend()
    options = {"data_dir": data, "docspec": fake_docspec, "backend": backend, "fixture_only": True}
    res_a = build_seed_release(catalog, **options)
    project = write_catalog_declarations(tmp_path / "copied")
    foreign_id = "urn:example:foreign-catalog"
    if stage == "project":
        declarations = json.loads(project.read_bytes())
        declarations["catalog"]["id"] = foreign_id
        project.write_text(json.dumps(declarations), encoding="utf-8")
    else:
        export = backend.export_frozen_catalog_release

        def export_foreign(*args, **kwargs):
            frozen = export(*args, **kwargs)
            frozen.catalog["id"] = foreign_id
            return frozen

        monkeypatch.setattr(backend, "export_frozen_catalog_release", export_foreign)

    before = _snapshot(tmp_path)
    backend.calls.clear()
    with pytest.raises(ValueError, match=rf"(?i){stage} catalog\.id must be {CATALOG_URN}"):
        build_seed_release(catalog, **options, project_path=project, overwrite=True)

    if stage == "project":
        assert backend.calls == []
    assert _snapshot(tmp_path) == before
    assert catalog.resolve(strict=True) == res_a.catalog_dir
    assert data.resolve(strict=True) == res_a.data_dir


@pytest.mark.parametrize("overlap", ["project", "project-parent", "packaged", "backing-child", "backing-parent"])
def test_seed_release_rejects_overlap_without_touching_inputs(tmp_path, overlap) -> None:
    project_dir = tmp_path / "inputs"
    project_dir.mkdir()
    project = project_dir / "project.ddk.json"
    project.write_bytes(b"sentinel")
    catalog = {
        "project": project_dir,
        "project-parent": tmp_path,
        "packaged": DATAMAP_ROOT / "linked",
    }.get(overlap, tmp_path / "catalog")
    backing = {
        "backing-child": catalog / "data",
        "backing-parent": catalog.parent,
        "project-parent": tmp_path.with_name(tmp_path.name + "-backing"),
    }.get(overlap, tmp_path / "data")
    with pytest.raises(ValueError, match="overlap"):
        build_seed_release(catalog, data_dir=backing, project_path=project, overwrite=True)
    assert project.read_bytes() == b"sentinel"
    assert not (tmp_path / "data").exists()


def test_seed_release_rejects_symlinks_and_roots(tmp_path: Path) -> None:
    symlink = tmp_path / "link"
    symlink.symlink_to(tmp_path, target_is_directory=True)
    for target in (symlink, symlink / "child", Path(tmp_path.anchor)):
        with pytest.raises(ValueError, match="symlink|filesystem root|paired builder ownership"):
            build_seed_release(target, backend=_SeedBackend(), overwrite=True)
    project_link = tmp_path / "project-link.json"
    project_link.symlink_to(CATALOG_PROJECT_PATH)
    with pytest.raises(ValueError, match="symlink"):
        build_seed_release(tmp_path / "catalog", project_path=project_link, overwrite=True)


@pytest.mark.parametrize("side", ["catalog", "data"])
def test_seed_release_refuses_unowned_directory(tmp_path, fake_docspec, side) -> None:
    sentinel = tmp_path / side / "sentinel"
    sentinel.parent.mkdir()
    sentinel.write_bytes(b"keep")
    with pytest.raises(ValueError, match="builder ownership"):
        build_seed_release(tmp_path / "catalog", data_dir=tmp_path / "data",
                           backend=_SeedBackend(), docspec=fake_docspec, overwrite=True)
    assert sentinel.read_bytes() == b"keep"


def _snapshot(root: Path) -> dict[Path, bytes | Path | None]:
    return {
        item.relative_to(root): item.readlink() if item.is_symlink() else item.read_bytes() if item.is_file() else None
        for item in root.rglob("*")
    }


@pytest.mark.parametrize(
    "failure",
    [
        "execute_job",
        "episodes_job",
        "projection_job",
        "person_crosswalk_job",
        "crosswalk_job",
        "build_catalog",
        "export_frozen_catalog_release",
        "select",
    ],
)
def test_seed_release_preserves_both_outputs_on_failure(tmp_path, fake_docspec, failure, monkeypatch) -> None:
    catalog = tmp_path / "catalog"
    data = tmp_path / "data"
    backend = _SeedBackend()
    build_seed_release(catalog, data_dir=data, backend=backend, docspec=fake_docspec, fixture_only=True)
    assert backend.calls == [
        "execute_job",
        "execute_job",
        "execute_job",
        "execute_job",
        "execute_job",
        "build_catalog",
        "export_frozen_catalog_release",
    ]
    before = _snapshot(tmp_path)
    backend.failure = failure
    if failure == "select":
        def interrupt_selection(source, target):
            assert target.name == "current"
            raise KeyboardInterrupt("Injected interruption before selection")

        monkeypatch.setattr(os, "replace", interrupt_selection)

    with pytest.raises(KeyboardInterrupt if failure == "select" else RuntimeError, match="Injected"):
        build_seed_release(catalog, data_dir=data, backend=backend, docspec=fake_docspec, overwrite=True,
                           fixture_only=True)

    assert _snapshot(tmp_path) == before


def test_seed_release_refuses_crossed_and_half_missing_pairs(tmp_path, fake_docspec) -> None:
    cat_a, data_a, cat_b, data_b = (tmp_path / name for name in ("cat-a", "data-a", "cat-b", "data-b"))
    backend = _SeedBackend()
    for catalog, data in ((cat_a, data_a), (cat_b, data_b)):
        build_seed_release(catalog, data_dir=data, backend=backend, docspec=fake_docspec, fixture_only=True)
    before = _snapshot(tmp_path)
    backend.calls.clear()
    for catalog, data in ((cat_a, data_b), (cat_a, tmp_path / "missing-data"), (tmp_path / "missing-cat", data_b)):
        with pytest.raises(ValueError, match="paired builder ownership"):
            build_seed_release(catalog, data_dir=data, backend=backend, docspec=fake_docspec, overwrite=True,
                               fixture_only=True)
    assert _snapshot(tmp_path) == before
    assert not backend.calls


@pytest.mark.parametrize("links_written", [1, 2])
def test_seed_release_recovers_interrupted_first_publication(tmp_path, fake_docspec, links_written) -> None:
    catalog, data = tmp_path / "catalog", tmp_path / "data"
    generations = tmp_path / ".catalog.generations"
    generations.mkdir()
    abandoned = generations / "abandoned"
    abandoned.mkdir()
    catalog.symlink_to(".catalog.generations/current/catalog")
    if links_written == 2:
        data.symlink_to(".catalog.generations/current/data")
    else:
        data.mkdir()

    backend = _SeedBackend()
    before = _snapshot(tmp_path)
    with pytest.raises(FileExistsError, match="Output already exists"):
        build_seed_release(catalog, data_dir=data, backend=backend, docspec=fake_docspec, fixture_only=True)
    assert _snapshot(tmp_path) == before
    assert not backend.calls

    result = build_seed_release(catalog, data_dir=data, backend=backend, docspec=fake_docspec, overwrite=True,
                                fixture_only=True)
    assert catalog.resolve(strict=True) == result.catalog_dir
    assert data.resolve(strict=True) == result.data_dir
    assert result.catalog_dir.parent == result.data_dir.parent != abandoned


@pytest.mark.ddk_integration
def test_seed_release_result_stays_pinned_after_overwrite(tmp_path, docspec_bin, monkeypatch) -> None:
    require_external_artifacts("Production seed release overwrite test")
    from ddk.catalog_delivery import load_catalog_artifacts

    catalog, data = tmp_path / "catalog", tmp_path / "data"
    options = {"data_dir": data, "docspec": docspec_bin, "backend": _load_ddk_seed_backend()}
    res_a = build_seed_release(catalog, **options)
    member = "tables/original/originals.parquet"
    bytes_a = (res_a.data_dir / member).read_bytes()
    rows_a = pq.read_table(res_a.data_dir / member).to_pylist()

    monkeypatch.setattr(seed_build, "SEED_OBSERVED_AT", "2026-11-23T00:00:00Z")
    res_b = build_seed_release(catalog, **options, overwrite=True)

    assert catalog.resolve(strict=True) == res_b.catalog_dir != res_a.catalog_dir
    assert data.resolve(strict=True) == res_b.data_dir != res_a.data_dir
    assert res_a.catalog_selector == res_b.catalog_selector == catalog
    assert res_a.data_selector == res_b.data_selector == data
    assert res_a.lock_sha256 != res_b.lock_sha256
    assert res_a.release_id != res_b.release_id
    assert res_a.bindings["original/originals"] != res_b.bindings["original/originals"]
    assert (res_b.data_dir / member).read_bytes() != bytes_a
    captured_a = load_catalog_artifacts(res_a.catalog_dir, expected_lock_sha256=res_a.lock_sha256)
    assert captured_a.lock_sha256 == res_a.lock_sha256
    assert (res_a.data_dir / member).read_bytes() == bytes_a
    assert pq.read_table(res_a.data_dir / member).to_pylist() == rows_a


def test_seed_release_switches_both_selectors_and_retains_previous_files(tmp_path, fake_docspec, monkeypatch) -> None:
    # Include separate output parents and empty directories in the first publication.
    catalog = tmp_path / "catalog"
    data = tmp_path / "backing" / "data"
    catalog.mkdir()
    data.mkdir(parents=True)
    backend = _SeedBackend()
    first = build_seed_release(catalog, data_dir=data, backend=backend, docspec=fake_docspec, overwrite=True,
                               fixture_only=True)
    previous = (catalog.resolve(), data.resolve())
    before = tuple(_snapshot(path) for path in previous)
    replace_link = os.replace

    def observe_switch(source, target):
        assert target.name == "current"
        assert (catalog.resolve(), data.resolve()) == previous
        replace_link(source, target)
        assert catalog.resolve().parent == data.resolve().parent
        assert catalog.resolve().parent != previous[0].parent

    monkeypatch.setattr(os, "replace", observe_switch)
    second = build_seed_release(catalog, data_dir=data, backend=backend, docspec=fake_docspec, overwrite=True,
                                fixture_only=True)
    assert first.release_id == second.release_id
    first_run, second_run = (
        json.loads((result.data_dir / "metadata.json").read_bytes())["runs"][0]["id"]
        for result in (first, second)
    )
    assert first_run != second_run
    assert tuple(_snapshot(path) for path in previous) == before


def test_zero_developer_paths_in_spicyentities() -> None:
    # uv.lock is generated and names public dependency URLs; the authored tree is scanned.
    # Public GitHub repository URLs in pyproject.toml are allowed; local filesystem paths are never allowed.
    owner = "mike" + "wolfd"
    forbidden_tokens = ("/Use" + "rs/", owner)
    public_github_prefix = f"https://github.com/{owner}/"
    hits: list[str] = []
    targets = (
        REPO_ROOT / "datamap",
        REPO_ROOT / "fixtures",
        REPO_ROOT / "src",
        REPO_ROOT / "tests",
        REPO_ROOT / "AGENTS.md",
        REPO_ROOT / "pyproject.toml",
    )
    for target in targets:
        paths = [target] if target.is_file() else sorted(target.rglob("*"))
        for path in paths:
            if not path.is_file() or path.suffix in {".parquet", ".pyc"}:
                continue
            text = path.read_text(encoding="utf-8", errors="ignore")
            rel = path.relative_to(REPO_ROOT)
            for idx, line in enumerate(text.splitlines(), 1):
                check = line.replace(public_github_prefix, "") if rel == Path("pyproject.toml") else line
                if any(tok in check for tok in forbidden_tokens):
                    hits.append(f"{rel}:{idx}: {line.strip()}")
    assert hits == [], "Found hardcoded developer path(s):\n" + "\n".join(hits)
