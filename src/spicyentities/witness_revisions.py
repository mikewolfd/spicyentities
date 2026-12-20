"""Replay Congressional Tech witness changes against a matched registry and ownership audit.

This offline check writes private evidence and a counts-only dashboard snapshot.
It can reuse an approved appearance owner. It never grants an identity, moves
documents to another appearance, edits a ledger or selects a public release.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import date
import json
from pathlib import Path
import tempfile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicyentities.acquisitions.manifest import sha256_bytes, sha256_file
from spicyentities.bundles import load_pins
from spicyentities.paths import REPO_ROOT

# Same directory population as Congressional Tech's witness_directory_identity.
NON_ROSTER = ("directory_evidence", "postponed_listing", "statement_for_record",
              "written_statement", "member_statement", "record_material", "member_appearance")
# Changes here invalidate a carried identity even when the witness key survived.
CLAIM = ("source", "occasion", "event_id", "package_id", "page_url", "name", "rank", "credentials",
         "position", "organization", "on_behalf_of", "location", "witness_type", "testified",
         "bioguide_id", "matched_bioguide_id", "listing_status")
OTHER = ("context_key", "panel", "panel_order", "display_order", "match_basis", "last_listed_on",
         "unlisted_since", "unlisted_by_record_sha", "directory_hearings", "retirement_status",
         "display_name", "statement_document_urls", "statement_document_reviews")


def _json(data) -> bytes:
    return json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def _checked(path: Path, digest: str) -> Path:
    if sha256_file(path) != digest:
        raise ValueError(f"Digest mismatch for {path.name}")
    return path


def _read(pin: dict) -> dict:
    return json.loads(_checked(Path(pin["path"]), pin["sha256"]).read_bytes())


def _require(db, query: str, reason: str) -> None:
    if db.execute(f"SELECT 1 FROM ({query}) LIMIT 1").fetchone():
        raise ValueError(reason)


def _table(db, view: str, path: Path, spec: dict) -> None:
    _checked(path, spec["sha256"])
    if path.stat().st_size != spec.get("size", spec.get("bytes")) or pq.ParquetFile(path).metadata.num_rows != spec["rows"]:
        raise ValueError(f"File size or row count mismatch for {path.name}")
    db.read_parquet(str(path)).create_view(view)


def _archive(db, pin: dict, label: str) -> dict:
    manifest = _read(pin)
    root = Path(pin["path"]).parent
    # Congressional Tech archive_format.release_identity hashes the ordered file list.
    fields = [[f[k] for k in ("name", "sha256", "size", "rows")] for f in manifest["files"]]
    digest = sha256_bytes(_json([manifest["schema_version"], fields]))
    files = {f["name"]: f for f in manifest["files"]}
    if digest != manifest["release_id"] or digest != pin["releaseId"] or len(files) != len(fields):
        raise ValueError("Archive does not identify its pinned release")
    for view, name in (("raw", "witnesses"), ("keys", "witness_key_map"), ("meetings", "meetings")):
        file = name + ".parquet"
        _table(db, f"{label}_{view}", root / file, files[file])
    _snapshot(db, label)
    return {"releaseId": digest, "manifestSha256": pin["sha256"],
            "witnessSha256": files["witnesses.parquet"]["sha256"]}


def _snapshot(db, label: str) -> None:
    """Fingerprint facts independently of the source digest, including parser changes."""
    raw = f"{label}_raw"
    keys = f"{label}_keys"
    for table, key in ((raw, "witness_key"), (keys, "old_key"), (f"{label}_meetings", "event_id")):
        _require(db, f"SELECT {key} FROM {table} GROUP BY 1 HAVING {key} IS NULL OR count(*) <> 1",
                 f"Missing or duplicate {key} in {label}")
    _require(db, f"""
        SELECT 1 FROM {raw} w LEFT JOIN {raw} t ON w.superseded_by=t.witness_key
        WHERE w.record_sha IS NULL OR octet_length(w.record_sha)<>32 OR nullif(w.source_locator,'') IS NULL
           OR (w.superseded_by IS NOT NULL AND (t.witness_key IS NULL OR t.superseded_by IS NOT NULL
               OR w.person_key IS DISTINCT FROM t.person_key))
        UNION ALL
        SELECT 1 FROM {keys} k LEFT JOIN {raw} t USING (witness_key)
        WHERE k.status IS NULL OR k.status NOT IN ('unambiguous','ambiguous','unresolved')
           OR (k.status='unambiguous' AND t.witness_key IS NULL)
           OR k.old_key IN (SELECT witness_key FROM {raw})
    """, "Missing witness evidence or broken replacement history")

    columns = set(db.table(raw).columns)
    unknown = columns.difference(CLAIM, OTHER, {"witness_key", "person_key", "superseded_by", "record_sha", "source_locator"})
    if unknown:
        raise ValueError(f"New witness fields need an interpretation rule: {sorted(unknown)}")
    # Early releases omit document and directory fields. Absent and null both
    # mean there was no evidence there. Empty arrays also carry no assignment.
    other = ["nullif(nullif(to_json(w." + key + ")::VARCHAR,'[]'),'null')" if key in columns else "NULL"
             for key in OTHER]
    db.execute(f"""
        CREATE TABLE {label} AS
        SELECT w.witness_key, w.source, w.person_key, w.superseded_by, w.witness_type, w.listing_status,
               w.event_id, w.source_locator, lower(hex(w.record_sha)) AS record_sha,
               coalesce(w.page_url,w.package_id,w.event_id::VARCHAR) AS reference,
               m.meeting_date, sha256(to_json(row({', '.join('w.' + key for key in CLAIM)}))) AS claim_sha,
               sha256(to_json(row({', '.join(other)}))) AS interpretation_sha
        FROM {raw} w LEFT JOIN {label}_meetings m USING(event_id)
    """)


def _diff(db, old: str, new: str, table: str) -> None:
    """Never equate witnesses by event, slot, profile, name or replacement target."""
    db.execute(f"""
        CREATE TABLE {table} AS
        WITH changes AS (
            SELECT coalesce(o.witness_key,n.witness_key) AS witness_key,
                   CASE WHEN o.witness_key IS NULL THEN 'added' WHEN n.witness_key IS NULL THEN 'removed'
                        WHEN o.superseded_by IS DISTINCT FROM n.superseded_by THEN 'supersession'
                        WHEN o.record_sha<>n.record_sha OR o.source_locator<>n.source_locator THEN 'source'
                        ELSE 'interpretation' END AS change_kind,
                   o.person_key AS prior_profile, n.person_key AS current_profile,
                   o.record_sha AS prior_record_sha, n.record_sha AS current_record_sha,
                   o.source_locator AS prior_locator, n.source_locator AS current_locator,
                   o.superseded_by AS prior_supersession, n.superseded_by AS current_supersession,
                   k.status AS replacement_status, k.witness_key AS replacement_key,
                   o.claim_sha IS DISTINCT FROM n.claim_sha AS claim_changed,
                   o.interpretation_sha IS DISTINCT FROM n.interpretation_sha AS interpretation_changed,
                   o.meeting_date IS DISTINCT FROM n.meeting_date AS meeting_changed
            FROM {old} o FULL JOIN {new} n USING (witness_key)
            LEFT JOIN {new}_keys k ON k.old_key=o.witness_key
        )
        SELECT * FROM changes
        WHERE change_kind <> 'interpretation' OR claim_changed OR interpretation_changed
           OR meeting_changed OR prior_profile IS DISTINCT FROM current_profile
    """)


def _audit(db, inputs: dict, baseline: dict, archive: dict) -> dict:
    """Accept only the exact public release and ownership review paired by CT."""
    audit = _read(inputs["audit"])
    folder = Path(inputs["audit"]["path"]).parent
    pub = _read(inputs["publication"])
    public = Path(inputs["publication"]["path"]).parent
    veto = json.loads(_checked(folder.parent / "veto.json", audit["vetoSha256"]).read_bytes())
    if not (audit["schema"] == "ct-witness-attribution/1" and veto["schema"] == "ct-witness-veto/1"
            and archive["releaseId"] == audit["releaseId"] == veto["ct_release"]
            and archive["witnessSha256"] == veto["inputs"]["witnesses.parquet"]
            and audit["publicationManifestSha256"] == inputs["publication"]["sha256"] == veto["inputs"]["publication.json"]
            and audit["sourceLockSha256"] == pub["lockSha256"] == veto["source_lock_sha256"]
            and audit["asOf"] == veto["as_of"] and pub["privacyAudit"]["passed"] is True):
        raise ValueError("Ownership audit, veto, archive and public registry must agree")
    for name in ("entity_identifiers", "entity_resolution", "projected_relationships"):
        entry = pub["tables"][name]
        if entry["audience"] != "publishable" or entry["path"] != f"{pub['prefix']}/{name}.parquet":
            raise ValueError("Not a public registry table in this release")
        _table(db, name, public / entry["path"], entry)
    catalog = Path(inputs["catalogData"])
    metadata = json.loads(_checked(catalog / "metadata.json", veto["inputs"]["metadata.json"]).read_bytes())
    sources = {s["reference"]["value"]["system"]: s["content"]["value"]["sha256"]
               for s in metadata["sources"] if s["reference"]["value"].get("system", "").startswith("wit-ct-")}
    if not (sources["wit-ct-witnesses"] == baseline["witnessSha256"]
            and sources["wit-ct-manifest"] == baseline["manifestSha256"]
            and any(release["id"] == pub["releaseId"] for release in metadata["releases"])):
        raise ValueError("Registry was built from a different witness baseline")
    q = _checked(catalog / "tables/linked/review-queue.parquet", veto["inputs"]["review-queue.parquet"])
    db.read_parquet(str(q)).create_view("review_queue")
    del veto, metadata
    attribution = json.loads(_checked(folder / "attribution.json", audit["attributionSha256"]).read_bytes())
    for key in ("schema", "asOf", "policySha256", "vetoSha256", "sourceLockSha256", "releaseId",
                "ownersSha256", "lookupManifestSha256", "publicationManifestSha256"):
        if attribution[key] != audit[key]:
            raise ValueError(f"Attribution uses different {key}")
    profiles = attribution["profiles"]
    statuses = Counter(row["status"] for row in profiles.values())
    if set(statuses) - {"verified", "held", "unmapped", "partial"} or dict(statuses) != audit["status"]:
        raise ValueError("Profile statuses differ from CT audit")
    # Reopen every documented route, including a key-map target which in turn
    # has one within-release supersession. Never grant an ID through a route.
    routes = db.execute("""
        SELECT witness_key, superseded_by FROM latest WHERE superseded_by IS NOT NULL
        UNION ALL SELECT k.old_key, coalesce(t.superseded_by, t.witness_key)
        FROM latest_keys k JOIN latest t USING (witness_key) WHERE k.status='unambiguous'
    """).fetchall()
    if dict(routes) != attribution["aliases"]:
        raise ValueError("Replacement history differs from the reviewed witness routes")
    del routes
    rows = attribution["witnesses"]
    if any(r["status"] not in {"verified", "held", "unmapped"} for r in rows.values()):
        raise ValueError("Unsupported CT attribution status")
    db.register("attribution", pa.table({
        "witness_key": list(rows),
        "person_key": [r["personKey"] for r in rows.values()],
        "profile_status": [profiles[r["personKey"]]["status"] if r["personKey"] else None for r in rows.values()],
        "listing_status": [r["status"] for r in rows.values()],
        "approved_id": [r["entityId"] for r in rows.values()],
    }))
    _require(db, """
        SELECT 1 FROM (SELECT * FROM latest WHERE superseded_by IS NULL) s FULL JOIN attribution a USING(witness_key)
        WHERE a.witness_key IS NULL OR s.witness_key IS NULL OR s.person_key IS DISTINCT FROM a.person_key
           OR (a.listing_status='verified') <> (a.approved_id IS NOT NULL)
    """, "Attribution and active appearances disagree")
    as_of = date.fromisoformat(audit["asOf"])
    if db.execute("SELECT DISTINCT as_of FROM entity_resolution").fetchall() != [(as_of,)]:
        raise ValueError("Registry resolution has a different effective date")
    return {"releaseId": pub["releaseId"], "lockSha256": pub["lockSha256"],
            "publishedAt": pub["publishedAt"], "asOf": audit["asOf"],
            "publicationSha256": audit["publicationManifestSha256"], "auditSha256": inputs["audit"]["sha256"]}


def _count(db, sql):
    return db.execute(sql).fetchone()[0]


def _counts(db, table, key, condition="true"):
    return dict(db.execute(f"SELECT {key},count(*) FROM {table} WHERE {condition} GROUP BY 1").fetchall())


def _lookups(db) -> None:
    """Recheck the complete target. A profile, slot or route never confers a direct owner."""
    db.execute(f"""
        CREATE TABLE owners AS
        SELECT i.source_identifier AS witness_key, r.current_entity_id AS owner
        FROM entity_identifiers i JOIN entity_resolution r ON r.entity_id=i.person_id
        WHERE i.source_system='ct_witness_appearance' AND i.entity_kind='person'
          AND r.entity_kind='person' AND r.current_entity_id IS NOT NULL AND r.audience='publishable'
          AND (i.valid_from IS NULL OR i.valid_from<=r.as_of)
          AND (i.valid_through IS NULL OR i.valid_through>=r.as_of);

        CREATE TABLE appearances AS
        WITH exclusions AS (
            SELECT left_source_identifier AS witness_key, reason FROM review_queue
            WHERE category='witness-all-public-mint-dirty-excluded' AND disposition='closed'
              AND left_source_system='ct_witness_appearance'
        ), refs AS (SELECT DISTINCT source,reference FROM baseline),
        reasons AS (
            SELECT n.witness_key,n.person_key,n.source,n.reference,n.source_locator,n.record_sha,n.event_id,
                   n.meeting_date,n.superseded_by,a.profile_status,a.listing_status AS attribution_status,
                   e.reason AS exclusion_reason,
                   coalesce(n.witness_type,'') NOT IN {NON_ROSTER} AS roster,
                   CASE WHEN o.witness_key IS NOT NULL THEN 'existing_key'
                        WHEN refs.reference IS NOT NULL THEN 'changed_roster' ELSE 'new_reference' END AS origin,
                   o.claim_sha IS DISTINCT FROM n.claim_sha OR o.meeting_date IS DISTINCT FROM n.meeting_date
                       AS changed_claim, owners.owner, a.approved_id,
                   CASE WHEN n.superseded_by IS NOT NULL THEN 'superseded'
                        WHEN n.listing_status IS DISTINCT FROM 'listed' THEN 'unlisted'
                        WHEN NOT roster THEN 'outside_roster'
                        WHEN a.profile_status='held' OR a.listing_status='held' THEN 'held'
                        WHEN e.reason IS NOT NULL AND owners.owner IS NULL THEN 'explicit_exclusion'
                        WHEN o.witness_key IS NULL THEN 'missing_input'
                        WHEN a.listing_status='verified' AND a.approved_id=owners.owner THEN
                            CASE WHEN changed_claim THEN 'changed_claim' ELSE 'verified' END
                        WHEN a.profile_status='partial' THEN 'partial'
                        ELSE 'no_direct_owner' END AS reason
            FROM latest n LEFT JOIN baseline o USING (witness_key)
            LEFT JOIN refs ON refs.source=n.source AND refs.reference=n.reference
            LEFT JOIN attribution a ON a.witness_key=n.witness_key
            LEFT JOIN exclusions e ON e.witness_key=n.witness_key
            LEFT JOIN owners ON owners.witness_key=n.witness_key
        )
        SELECT * EXCLUDE (owner,approved_id), CASE WHEN reason='verified' THEN owner END AS entity_id
        FROM reasons;

        CREATE TABLE relationships AS
        SELECT a.witness_key,a.entity_id,r.relationship_key,r.object_entity_id AS org_id,
               a.record_sha,a.source_locator,a.meeting_date
        FROM appearances a JOIN projected_relationships r
          ON r.subject_identifier=a.witness_key AND r.subject_entity_id=a.entity_id
        JOIN entity_resolution e ON e.entity_id=r.object_entity_id AND e.current_entity_id=r.object_entity_id
        WHERE r.relationship_type='testified_representing' AND r.subject_system='ct_witness_appearance'
          AND r.audience='publishable' AND r.subject_kind='person' AND r.object_kind='organization'
          AND e.entity_kind='organization' AND e.audience='publishable' AND r.as_of=e.as_of AND NOT r.conflict;
    """)
    _require(db, """
        SELECT witness_key FROM owners GROUP BY 1 HAVING count(*)<>1
        UNION ALL SELECT witness_key FROM appearances GROUP BY 1 HAVING count(*)<>1
        UNION ALL SELECT relationship_key FROM relationships GROUP BY 1 HAVING count(*)<>1
    """, "Duplicate ownership, listing or relationship")


def _coverage(db) -> dict:
    db.execute("""
        CREATE TABLE directory AS
        SELECT person_key, profile_status, bool_or(reason='explicit_exclusion') AS excluded,
               bool_or(reason='missing_input') AS missing
        FROM appearances
        WHERE person_key IS NOT NULL AND roster AND superseded_by IS NULL
        GROUP BY 1,2
    """)
    _require(db, "SELECT person_key FROM directory GROUP BY 1 HAVING count(*)<>1",
             "Conflicting profile status")
    reasons = _counts(db, "appearances", "reason")
    profiles = _counts(db, "directory", "profile_status")
    return {
        "listings": sum(reasons.values()), "listingReasons": reasons,
        "directoryProfiles": sum(profiles.values()), "profileStatuses": profiles,
        "excludedProfiles": _count(db, "SELECT count(*) FROM directory WHERE excluded AND profile_status='unmapped'"),
        "missingProfiles": _count(db, "SELECT count(*) FROM directory WHERE missing"),
        "missingByOrigin": _counts(db, "appearances", "origin", "reason='missing_input'"),
        "newHeldListings": _count(db, "SELECT count(*) FROM appearances WHERE origin<>'existing_key' AND reason='held'"),
        "relationships": _count(db, "SELECT count(*) FROM relationships"),
    }


def _write(db, folder: Path, table: str, key: str = "witness_key") -> None:
    db.execute(f"COPY (SELECT * FROM {table} ORDER BY {key}) TO ? (FORMAT PARQUET)",
               [str(folder / (table + ".parquet"))])


def _replay(db, inputs: dict, folder: Path) -> dict:
    pins = load_pins()
    baseline = pins["wit-ct-manifest"]
    previous_id = json.loads(pins.bytes("wit-ct-manifest"))["release_id"]
    first = _archive(db, {"path": baseline.path, "sha256": baseline.sha256, "releaseId": previous_id}, "baseline")
    if first["witnessSha256"] != pins["wit-ct-witnesses"].sha256:
        raise ValueError("Baseline differs from the registry acquisition")
    previous = "baseline"
    archives = [first]
    for i, archive in enumerate(inputs["archives"], 1):
        name = "latest" if i == len(inputs["archives"]) else f"version_{i}"
        current = _archive(db, archive, name)
        receipt = _read(archive["receipt"])["live"]
        if (receipt["release_id"] != current["releaseId"]
                or (i > 1 and receipt["previous_release_id"] != archives[-1]["releaseId"])):
            raise ValueError("Archive and predecessor must agree with the CT publication receipt")
        current.update(publishedAt=receipt["published_at"], previousReleaseId=receipt["previous_release_id"])
        table = f"changes_{i}"
        _diff(db, previous, name, table)
        history = f"history_{i}"
        db.execute(f"""
            CREATE TABLE {history} AS
            SELECT coalesce(o.old_key, n.old_key) AS witness_key, o.status AS prior_status,
                   n.status AS current_status, o.witness_key AS prior_target, n.witness_key AS current_target,
                   o.candidate_keys AS prior_candidates, n.candidate_keys AS current_candidates
            FROM {previous}_keys o FULL JOIN {name}_keys n USING (old_key)
            WHERE o.status IS DISTINCT FROM n.status OR o.witness_key IS DISTINCT FROM n.witness_key
               OR o.candidate_keys IS DISTINCT FROM n.candidate_keys OR o.basis IS DISTINCT FROM n.basis
        """)
        _write(db, folder, history)
        current["historyChanges"] = _count(db, f"SELECT count(*) FROM {history}")
        current["changes"] = _counts(db, table, "change_kind")
        _write(db, folder, table)
        archives.append(current)
        if previous != "baseline":
            db.execute(f"DROP TABLE {previous}")
        previous = name
    if len(archives) < 2:
        raise ValueError("At least one later archive is required")
    registry = _audit(db, inputs, first, current)
    _diff(db, "baseline", "latest", "net_changes")
    _lookups(db)
    measures = _coverage(db)
    if measures["directoryProfiles"] != _read(inputs["audit"])["directory"]["profiles"]:
        raise ValueError("Directory scope differs from the reviewed population")
    if "cases" in inputs:
        pin = inputs["cases"]
        db.read_csv(str(_checked(Path(pin["path"]), pin["sha256"])), all_varchar=True).create_view("cases")
        _require(db, """
            SELECT c.witness_key FROM cases c LEFT JOIN appearances a USING (witness_key)
            WHERE a.person_key IS DISTINCT FROM c.person_key OR a.profile_status IS DISTINCT FROM c.status
               OR a.source IS DISTINCT FROM c.source OR a.record_sha IS DISTINCT FROM c.sha256
               OR a.source_locator IS DISTINCT FROM c.source_locator OR a.reference IS DISTINCT FROM c.source_reference
               OR NOT a.roster OR a.superseded_by IS NOT NULL OR a.origin='existing_key'
               OR a.reason<>CASE WHEN c.status='held' THEN 'held' ELSE 'missing_input' END
            UNION ALL SELECT witness_key FROM cases GROUP BY 1 HAVING count(*)<>1
        """, "A reviewed case is missing, duplicated or inconsistent with this release")
    for table in ("net_changes", "appearances", "relationships"):
        _write(db, folder, table, "relationship_key" if table == "relationships" else "witness_key")
    return {"schema": "witness-coverage/1", "archives": archives, "registry": registry,
            "netChanges": _counts(db, "net_changes", "change_kind"), "coverage": measures}


def replay(inputs: Path, output: Path) -> dict:
    """Stage an immutable local run. Replace only this directory's coverage snapshot, after success."""
    root = output.resolve()
    if root.is_relative_to(REPO_ROOT.resolve()):
        raise ValueError("Use a private output directory outside the repository")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        stage = Path(tmp)
        with duckdb.connect(config={"threads": 2, "memory_limit": "384MB",
                                    "temp_directory": str(stage / "scratch")}) as db:
            result = _replay(db, json.loads(inputs.read_bytes()), stage)
        snapshot = _json(result) + b"\n"
        # Bind the selected review to the actual retained rows. A missing or
        # corrupt prior result must fail even when the aggregate totals agree.
        files = {p.name: sha256_file(p) for p in stage.glob("*.parquet")}
        digest = sha256_bytes(snapshot)
        run = root / digest
        if not run.exists():
            (stage / "coverage.json").write_bytes(snapshot)
            (stage / "files.json").write_bytes(_json(files))
            stage.rename(run)
        elif ((run / "coverage.json").read_bytes() != snapshot or (run / "files.json").read_bytes() != _json(files)
              or any(sha256_file(run / name) != sha for name, sha in files.items())):
            raise ValueError("Stored snapshot is inconsistent")
    selected = root / "selected.json"
    if not selected.exists() or selected.read_bytes() != snapshot:
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            staged = Path(tmp) / "selected.json"
            staged.write_bytes(snapshot)
            staged.replace(selected)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(replay(args.inputs, args.output), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
