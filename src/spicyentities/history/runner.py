"""Build private organization evidence in independent, restartable partitions.

The input manifest is a reviewed list of retained files. A digest binds both the
selection and every file. The family receipt is only replaced on full success.
No call to an entity resolver, ID writer, or remote source is needed.
"""
import argparse
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any

import duckdb
import pyarrow.parquet as pq

from .model import SCHEMA, history_sql

FAMILIES = ("registry", "irs", "sam", "legal", "civic", "education")
FORMAT = "spicyentities-organization-history@1"


def digest(path: str | Path) -> str:
    with Path(path).open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def lit(value: object) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def packed(value: Any) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n").encode()


def commit_json(path: Path, value: Any) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(packed(value))
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def _family_module(family: str) -> Any:
    if family not in FAMILIES:
        raise ValueError(f"Unknown family {family!r}")
    return importlib.import_module(f".{family}", __package__)


def read_pinned(path: Path, expected: str) -> dict:
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError(f"Changed history file {path.name}")
    doc = json.loads(data)
    if (
        path.name == "parts.json"
        and isinstance(doc, dict)
        and doc.get("format") == FORMAT
        and "family" in doc
        and "reader" in doc
    ):
        family = doc["family"]
        reader = doc["reader"]
        if not isinstance(family, str) or family not in FAMILIES:
            raise ValueError(f"Unknown family in {path.name}: {family!r}")
        if not isinstance(reader, dict):
            raise ValueError(f"Invalid reader map in {path.name}")
        if "guards_contract_sha256" in doc:
            expected_contract = _guards_contract_digest(family, _family_module(family))
            if doc["guards_contract_sha256"] != expected_contract:
                raise ValueError(f"Guards contract changed for {family}")
        elif "guards.py" not in reader:
            raise ValueError(f"Missing guards contract digest for {family}")
    return doc


def connect(scratch: Path, threads: int = 2, memory: str = "1700MB") -> duckdb.DuckDBPyConnection:
    scratch.mkdir(mode=0o700, parents=True, exist_ok=True)
    con = duckdb.connect(config={"threads": threads, "memory_limit": memory, "temp_directory": str(scratch),
                                "max_temp_directory_size": "5GiB", "enable_external_access": True,
                                "autoinstall_known_extensions": False, "autoload_known_extensions": False})
    con.execute("SET TimeZone='UTC'")
    return con


def inputs(path: Path, sha: str) -> list[dict]:
    manifest = read_pinned(path, sha)
    if manifest["format"] != "org-history-inputs@1":
        raise ValueError("Unknown input format")
    files = [f for f in manifest["files"] if f["status"] == "ready" and f["role"] == "input"]
    if not files:
        raise ValueError("No admitted input")
    return files


def verify_files(files: list[dict]) -> None:
    for item in files:
        path = Path(item["path"])
        if not path.is_absolute() or path.stat().st_size != item["bytes"] or digest(path) != item["sha256"]:
            raise ValueError(f"Unverified history input {path.name}")


def verify_part(root: Path, entry: dict) -> Path:
    name = entry["file"]
    if not re.fullmatch(r"[a-z0-9_-]+\.parquet", name):
        raise ValueError("Invalid partition name")
    p = root / name
    if p.is_symlink() or p.stat().st_size != entry["bytes"] or digest(p) != entry["sha256"]:
        raise ValueError(f"Changed partition {name}")
    info = pq.ParquetFile(p)
    if info.metadata.num_rows != entry["rows"] or info.schema_arrow.names != list(SCHEMA):
        raise ValueError(f"Invalid schema or count in {name}")
    return p


def validate(con, path: Path) -> dict:
    # Run on the written file. COPY must evaluate the full model, even on
    # columns a later lookup might prune. Check uniqueness within each slice.
    row = con.execute("""
        SELECT count(*), count(DISTINCT fact_id),
               count(*) FILTER (WHERE audience IS DISTINCT FROM 'internal_evidence_only'
               OR source_sha256 NOT IN (SELECT sha FROM approved_hashes)
               OR source_system IS NULL OR trim(source_id)='' OR locator IS NULL),
               count(*) FILTER (WHERE observed_on IS NOT NULL),
               count(*) FILTER (WHERE valid_from IS NOT NULL OR valid_through IS NOT NULL),
               count(*) FILTER (WHERE event_id IS NOT NULL)
        FROM read_parquet(?)""", [str(path)]).fetchone()
    if row[0] != row[1] or row[2]:
        raise ValueError(f"Rejected {path.name} with {row[0]-row[1]} duplicate keys and {row[2]} unapproved rows")
    return dict(rows=row[0], dated_observations=row[3], effective_bounds=row[4], event_participants=row[5])


def materialize(con, folder: Path, key: str, sql: str, stats: dict, fingerprint: str) -> dict:
    if not re.fullmatch("[a-z0-9_-]{1,120}", key):
        raise ValueError("Unsafe partition key")
    receipt = folder / f"{key}.json"
    if receipt.exists():
        prior = json.loads(receipt.read_text())
        if prior["fingerprint"] != fingerprint:
            raise ValueError("Use a new generation for changed code or inputs")
        verify_part(folder, prior)
        return prior
    target = folder / f"{key}.parquet"
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        staged = Path(tmp) / target.name
        con.execute(f"COPY ({history_sql(sql)}) TO {lit(staged)} "
                    "(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)")
        counts = validate(con, staged)
        info = pq.ParquetFile(staged)
        entry = dict(file=target.name, sha256=digest(staged), bytes=staged.stat().st_size,
                     footer=info.metadata.serialized_size, fingerprint=fingerprint, accounting=stats, **counts)
        if info.schema_arrow.names != list(SCHEMA):
            raise ValueError("Unexpected stored schema")
        os.replace(staged, target)
    commit_json(receipt, entry)
    return entry


def _guards_contract_digest(family: str, module: Any) -> str:
    """Hash only the guards.py contract that history/model.py and this family actually read."""
    from .. import guards

    guard_systems = sorted(set(getattr(module, "GUARD_SYSTEMS", ())))
    contract = {
        "family": family,
        "audiences": list(guards.AUDIENCES),
        "relationship_types": {
            kind: [list(subjects), list(objects)]
            for kind, (subjects, objects) in sorted(guards.RELATIONSHIP_TYPES.items())
        },
        "relationship_asserters": dict(sorted(guards.RELATIONSHIP_ASSERTERS.items())),
        "locator_namespaces": dict(sorted(guards.LOCATOR_NAMESPACES.items())),
        "default_locator_namespace": guards.DEFAULT_LOCATOR_NAMESPACE,
        "seed_locator_pattern": guards.SEED_LOCATOR_PATTERN,
        "contribution_table_patterns": list(guards.CONTRIBUTION_TABLE_PATTERNS),
        "disclosure_table_patterns": list(guards.DISCLOSURE_TABLE_PATTERNS),
        "locator_table_sql": guards._LOCATOR_TABLE,
        "relationship_key_sql": guards._sql_key(),
        "prohibited_locators_sql": guards._like_any(
            guards._LOCATOR_TABLE,
            tuple(guards.CONTRIBUTION_TABLE_PATTERNS) + tuple(guards.DISCLOSURE_TABLE_PATTERNS),
        ),
        "system_patterns": {system: guards.system_pattern(system) for system in guard_systems},
    }
    return hashlib.sha256(packed(contract)).hexdigest()


def _family_spec(family: str, module: Any, pin: str, selected: list[dict]) -> tuple[dict[str, Any], str]:
    from . import model, inputs as inventory
    from .. import names

    source_code = {
        Path(p).name: digest(p)
        for p in [__file__, model.__file__, module.__file__, inventory.__file__, names.__file__]
    }
    if family in {"sam", "registry"}:
        from .. import sam_reconcile
        source_code["sam_reconcile.py"] = digest(sam_reconcile.__file__)
        if family == "registry":
            source_code["sam.py"] = digest(Path(__file__).with_name("sam.py"))
    spec = {
        "format": FORMAT,
        "inputs_sha256": pin,
        "selected_inputs_sha256": hashlib.sha256(packed(selected)).hexdigest(),
        "family": family,
        "reader": source_code,
        "guards_contract_sha256": _guards_contract_digest(family, module),
        "engine": duckdb.__version__,
    }
    return spec, hashlib.sha256(packed(spec)).hexdigest()


def run(family: str, manifest: Path, pin: str, output: Path) -> Path:
    from . import inputs as inventory
    if family not in FAMILIES:
        raise ValueError("Unknown family")
    module = _family_module(family)
    files = inputs(manifest, pin)
    # Readers may narrow the verified set before opening any data.
    selected = getattr(module, "select_inputs", lambda rows: rows)(files)
    if not selected:
        raise ValueError(f"No {family} files")
    # The frozen inventory also pins acquisition controls, authority and
    # decoded-source digests. Check them before any family reader can run.
    verified = inventory.verify(manifest, pin, {row["group"] for row in selected})
    if not {packed(row) for row in selected}.issubset({packed(row) for row in verified}):
        raise ValueError("Source selection diverged from verified input inventory")
    spec, fingerprint = _family_spec(family, module, pin, selected)
    folder = output / family / fingerprint
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    if any(p.is_symlink() for p in (output, folder.parent, folder)):
        raise ValueError("History output must be disjoint and local")
    parts = {}
    with tempfile.TemporaryDirectory(dir=folder) as scratch, connect(Path(scratch)) as con:
        con.execute("CREATE TEMP TABLE approved_hashes(sha VARCHAR PRIMARY KEY)")
        con.execute("INSERT INTO approved_hashes SELECT DISTINCT unnest(?)", [[r["sha256"] for r in selected]])
        for key, sql, *other in module.partitions(con, selected):
            if key in parts:
                raise ValueError(f"Duplicate partition key {key}")
            part = materialize(con, folder, key, sql, other[0] if other else {}, fingerprint)
            parts[key] = part
            print(f"{family}/{key} {part['rows']:,} observations {part['bytes']:,} bytes", flush=True)
    if not parts:
        raise ValueError(f"Reader produced no partitions for {family}")
    verify_files(selected)
    if digest(manifest) != pin:
        raise ValueError("Manifest changed during build")
    receipt = folder / "parts.json"
    commit_json(receipt, {**spec, "fingerprint": fingerprint, "parts": list(parts.values())})
    print(f"{receipt} {digest(receipt)}")
    return receipt


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("family", choices=FAMILIES)
    p.add_argument("--inputs", type=Path, required=True)
    p.add_argument("--sha256", required=True)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    run(a.family, a.inputs, a.sha256, a.output)


if __name__ == "__main__":
    main()
