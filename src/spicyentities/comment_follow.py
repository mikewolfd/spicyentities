"""Verified local inputs and handoff to SpicyGov's private comment reader."""

from __future__ import annotations

import json
import os
import subprocess
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow.parquet as pq

from spicyentities import build, bundles, comment_organizations, comment_recovery, ledger, sam_reconcile
from spicyentities.history.runner import digest, read_pinned
from spicyentities.paths import REPO_ROOT

DEFAULT_PROFILE = REPO_ROOT / ".local" / "refresh.json"
LOCAL_PATHS = ("SPICYENTITIES_LEDGER_STORE", "SPICYENTITIES_BUNDLES_ROOT", "SPICYENTITIES_IRS_EO_BMF_ROOT",
               "DDK_DOCSPEC_BINARY", "DDK_SPICYGOV_DOCKET_COMMENTS_SQL")


def configured(environ) -> Path | None:
    if explicit := environ.get("SPICYENTITIES_REFRESH_CONFIG"):
        return Path(explicit)
    return DEFAULT_PROFILE if DEFAULT_PROFILE.exists() else None


@contextmanager
def local_paths():
    # The existing build and source checks resolve their own environment settings.
    # Supply only absent local paths for the duration of a CLI command.
    path = configured(os.environ)
    additions = {}
    if path:
        try:
            paths = json.loads(path.read_bytes()).get("paths", {})
            additions = {key: str(Path(paths[key]).resolve(strict=True))
                         for key in LOCAL_PATHS if key in paths and key not in os.environ}
        except (OSError, AttributeError, TypeError, ValueError):
            # The preflight below reports bad settings in its normal failure receipt.
            additions = {}
    os.environ.update(additions)
    try:
        yield
    finally:
        for key in additions:
            os.environ.pop(key, None)


def previous_catalog(state: Path) -> Path:
    # Follow rollback as well as forward selection. Never compare against an
    # unverified last attempt, or a permanent first-run baseline.
    selected = json.loads((state / "selection.json").read_bytes())
    root = state / "runs" / selected["run"]
    pins = json.loads((root / "pins.json").read_bytes())
    if selected["pins"] != pins["id"]:
        raise ValueError("Selected comment pins disagree")
    labels = read_pinned(root / "labels/manifest.json", pins["entities"]["manifest_sha256"])
    seed = labels["inputs"][labels["selected"]]
    catalog = Path(seed["catalog"]).resolve(strict=True)
    summary = json.loads((catalog.parent / "data/release-summary.json").read_bytes())
    previous = Path(summary["catalogDir"])
    if previous.resolve(strict=True) != catalog or digest(catalog / "catalog.lock.json") != seed["lock_sha256"]:
        raise ValueError("Selected entity generation changed")
    return previous


def profile(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_bytes())
    paths = data.get("paths", {})
    if not isinstance(paths, dict) or set(paths) - set(LOCAL_PATHS):
        raise ValueError("Unknown local refresh paths")
    for key, value in paths.items():
        Path(os.environ.get(key) or value).resolve(strict=True)
    history = read_pinned(Path(data["history"]), data["history_sha256"])
    if digest(Path(data["registrations"])) != data["registrations_sha256"]:
        raise ValueError("Changed registrations manifest")
    if digest(Path(data["inputs"])) != history["inputs_sha256"]:
        raise ValueError("History and source inventory disagree")
    for key in ("python", "spicygov", "state", "matcher"):
        Path(data[key]).resolve(strict=True)
    if "recovery" in data or "recovery_sha256" in data:
        comment_recovery.settings(data)
    data["previous_output"] = previous_catalog(Path(data["state"]))
    return data


def registrations(config, release, out: Path, ledger_path: Path, reviewed: list[dict]) -> dict:
    """Re-run SAM review with this release, including registrations owned by SEC issuers."""
    spec = read_pinned(Path(config["registrations"]), config["registrations_sha256"])
    tables: dict[str, Any] = {"lock_sha256": release.lock_sha256, "release": release.release_id}
    for key, name in {
        "identifiers": "linked/entity-identifiers", "organizations": "linked/organizations",
        "labels": "linked/entity-labels", "claims": "source/bundle-identifier-claims",
        "queue": "linked/review-queue", "judgements": "linked/entity-judgements",
    }.items():
        file = release.data_dir / "tables" / (name + ".parquet")
        tables[key] = {"path": str(file), "sha256": digest(file)}
    spec["catalogs"] = {build.SEED_VERSION.removeprefix("seed-"): tables}
    head = ledger.head_path_for(ledger_path)
    before = json.loads(head.read_bytes())
    spec["ledger"] = dict(path=str(ledger_path), head_seq=before["seq"], head_sha256=before["sha256"])
    manifest = out / "registration-inputs.json"
    manifest.write_text(json.dumps(spec, sort_keys=True))
    summary = sam_reconcile.reconcile(manifest, out / "registrations", as_of=build.SEED_OBSERVED_AT[:10])
    records = pq.read_table(out / "registrations/registrations.parquet").to_pylist()
    by_uei = {r["uei"]: r for r in records}
    keys = {r["uei"] for r in reviewed if r["uei"]}
    owners = pq.read_table(tables["identifiers"]["path"], columns=["source_identifier", "org_id"],
                           filters=[("source_system", "=", "sam"), ("source_identifier", "in", list(keys))])
    ids = {r["source_identifier"]: r["org_id"] for r in owners.to_pylist()}
    if len(owners) != len(keys) or set(ids) != keys or len(by_uei) != len(records):
        raise ValueError("Reviewed registrations are missing or not unique")
    for item in reviewed:
        if not (uei := item["uei"]):
            continue
        row = by_uei.get(uei)
        if (not row or row["decision"] != "existing_organization" or json.loads(row["owners"]) != [ids[uei]]
                or item["existing"] and item["existing"] != ids[uei]):
            raise ValueError(f"Registration owner diverged for {uei}")
    if json.loads(head.read_bytes()) != before:
        raise ValueError("Ledger changed during registration review")
    return {"verified": len(keys), "decisions": summary["decisions"]}


def follow(config: dict, release: build.SeedReleaseResult, ledger_path: Path) -> dict:
    from spicyentities.comment_periods import collect

    state = Path(config["state"])
    run = uuid4().hex
    out = state / "evidence" / run
    out.mkdir(parents=True, mode=0o700)
    reviewed = comment_organizations.decisions(bundles.load_pins())
    registration = registrations(config, release, out, ledger_path, reviewed)
    periods = collect(config, release, out, reviewed)
    evidence = out / "reported-periods.parquet"
    job = {"state": str(state), "run": run, "catalog": str(release.catalog_dir.resolve(strict=True)),
           "seed": build.SEED_VERSION.removeprefix("seed-"), "lock": release.lock_sha256,
           "matcher": config["matcher"], "reported_periods": str(evidence), "periods_sha256": digest(evidence)}
    if "recovery" in config:
        job["recovery"] = comment_recovery.collect(config, release, out)
    path = out / "job.json"
    path.write_text(json.dumps(job, indent=2))
    path.chmod(0o600)
    root = Path(config["spicygov"])
    env = {key: os.environ[key] for key in ("HOME", "PATH", "TMPDIR", "LANG", "PYTHONDONTWRITEBYTECODE")
           if key in os.environ}
    env.update(PYTHONPATH=str(root / "src"), DDK_PREVIEW_SPICYENTITIES_DIR=job["catalog"],
               DDK_PREVIEW_SPICYENTITIES_LOCK_SHA256=job["lock"])
    with (out / "bridge.log").open("w") as errors:
        proc = subprocess.run([config["python"], "-u", "-m", "spicygov.comment_follow", str(path)], cwd=root,
                              env=env, stdout=subprocess.PIPE, stderr=errors, text=True, check=False)
    if proc.returncode:
        raise RuntimeError(f"Comment refresh failed, see {out / 'bridge.log'}")
    outcome = json.loads(proc.stdout)
    return {"ok": True, "evidence": str(out), "registrations": registration, "periods": periods,
            "comments": outcome}
