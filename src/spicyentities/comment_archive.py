"""Rebuild private organization evidence from a complete, pinned source set."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re

from spicyentities.history import runner
from spicyentities.nonprofit_review import _BRIDGE_MACROS

FORMAT = "comment-organization-inputs@1"


def modules():
    from . import comment_congress, comment_lobby, comment_registries, comment_tax

    return {"tax": comment_tax, "lobby": comment_lobby, "congress": comment_congress, "registry": comment_registries}


def inputs(job):
    """The manifest and each required table must exist, including valid empty tables."""
    pin = job["organization_inputs"]
    if not job.get("source_names") or not isinstance(pin, dict) or not pin.get("path") or not pin.get("sha256"):
        raise ValueError("Organization history requires source_names and a pinned manifest")
    index = runner.read_pinned(Path(pin["path"]), pin["sha256"])
    names = {key for module in modules().values() for key in module.INPUTS}
    if index["format"] != FORMAT or set(index["files"]) != names:
        raise ValueError("Incompatible organization history inputs")
    for name, spec in index["files"].items():
        path = Path(spec["path"])
        if (not path.is_absolute() or path.suffix != ".parquet"
                or not re.fullmatch("[a-f0-9]{64}", spec["sha256"])
                or isinstance(spec["rows"], bool) or not isinstance(spec["rows"], int) or spec["rows"] < 0):
            raise ValueError(f"Invalid organization input {name}")
        # A temporary checkout can disappear after a completed refresh. Only
        # an exact retained copy can stand in for a missing file. A changed
        # file at the original path must still fail the digest check.
        if not path.exists():
            path = Path(pin["path"]).with_suffix("") / (spec["sha256"] + ".parquet")
            spec["path"] = str(path)
        if not path.is_file():
            raise ValueError(f"Missing organization input {name}")
    return index["files"]


def _checked(item):
    name, spec = item
    if runner.digest(spec["path"]) != spec["sha256"]:
        raise ValueError(f"Changed organization input {name}")


def _export(con, family, module, out):
    key = family + "_evidence"
    target = out / (key + ".parquet")
    if target.exists():
        raise FileExistsError(target)
    with con.cursor() as c:
        c.execute(_BRIDGE_MACROS)
        report = module.build(c)
        # A source lookup must always reopen the actual row and keep the key
        # in its original namespace. Null dates are allowed only as a pair.
        invalid = c.execute(f"""
            SELECT count(*) FROM {key} e
            WHERE nullif(trim(e.name),'') IS NULL OR nullif(trim(e.source_id),'') IS NULL
              OR nullif(trim(e.system),'') IS NULL OR nullif(trim(e.role),'') IS NULL
              OR (e.start_on IS NULL)<>(e.end_on IS NULL) OR e.start_on>e.end_on
              OR e.tier IS NULL OR e.tier NOT IN ('source','corroborated','catalog','review')
              OR (e.tier='catalog')<>(e.org_id IS NOT NULL)
              OR regexp_full_match(e.locator->>'source_sha256','(sha256:)?[0-9a-f]{{64}}') IS NOT TRUE
              OR nullif(trim(e.locator->>'record'),'') IS NULL
        """).fetchone()[0]
        missing = c.execute(f"""SELECT count(*) FROM (SELECT DISTINCT org_id FROM {key}
            WHERE org_id IS NOT NULL) x ANTI JOIN organizations o ON o.org_id=x.org_id
            AND o.status='active' AND o.audience='publishable'""").fetchone()[0]
        if invalid or missing:
            raise ValueError(f"Invalid private {family} history: {invalid} records, {missing} owners")
        # Row order has no evidentiary meaning. The hash pins the entire
        # output and the consumer orders observations by their native keys.
        count, = c.execute(f"""COPY (SELECT system,source_id,name,role,start_on,end_on,org_id,tier,
                locator::VARCHAR AS locator,bridge_key(name) AS k FROM {key})
            TO ? (FORMAT PARQUET, COMPRESSION ZSTD)""", [str(target)]).fetchone()
    target.chmod(0o600)
    return key, count, {"path": str(target.resolve()), "sha256": runner.digest(target)}, report


def collect(con, job, out, references, counts):
    files = inputs(job)
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(_checked, files.items()))
        for name, spec in files.items():
            table = con.read_parquet(spec["path"], file_row_number=True)
            if table.count("*").fetchone()[0] != spec["rows"]:
                raise ValueError(f"Row count changed for {name}")
            table.project(f"*, '{spec['sha256']}' AS file_sha256").create_view(name)
        jobs = [pool.submit(_export, con, k, m, out) for k, m in modules().items()]
        coverage = {}
        for future in jobs:
            key, counts_for_key, reference, report = future.result()
            references[key] = reference
            counts[key] = counts_for_key
            coverage[key] = report
        list(pool.map(_checked, files.items()))
    if files != inputs(job):
        raise ValueError("Organization sources changed while reading")
    return coverage
