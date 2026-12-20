"""Reopen a private history by its exact catalog lock and evidence manifest."""
from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path
import tempfile
from urllib.parse import unquote, urlsplit

from ..ddk_backend import DdkSeedCatalogBackend
from ..names import normalize_name
from .assemble import DISPLAY_SQL, association_sql, subjects
from .catalog import ALIAS, SOURCE, payload
from .runner import connect, digest, read_pinned


def catalog_file(catalog: dict, name: str) -> Path:
    members = set(catalog["releases"][0]["members"])
    ref, = [row["reference"]["value"] for row in catalog["versions"]
            if row["dataset"] == name and row["id"] in members]
    uri = urlsplit(ref["location"])
    path = Path(unquote(uri.path))
    if uri.scheme != "file" or uri.netloc or not path.is_absolute() or digest(path) != ref["sha256"]:
        raise ValueError(f"Cannot verify {name}")
    return path


def open_bundle(con, catalog_dir: Path, lock: str, manifest: Path) -> list[Path]:
    frozen = DdkSeedCatalogBackend().export_frozen_catalog_release(
        catalog_dir, expected_lock_sha256=lock, audience="local")
    acquisitions = catalog_file(frozen.catalog, "original/acquisitions")
    index = catalog_file(frozen.catalog, ALIAS)
    row, = con.execute("SELECT sha256 FROM read_parquet(?) WHERE publisher_system=?",
                       [str(acquisitions), SOURCE]).fetchall()
    expected = row[0]
    data = json.loads(payload(manifest, expected))
    if digest(manifest) != expected:
        raise ValueError("History manifest changed")
    if con.execute("SELECT countif(source_sha256 IS DISTINCT FROM ?),count(*) FROM read_parquet(?)",
                   [expected, str(index)]).fetchone() != (0, data["index"]["rows"]):
        raise ValueError("History source does not match the release")
    files = []
    for family, ref in data["families"].items():
        directory = manifest.parent / family / ref["fingerprint"]
        parts = read_pinned(directory / "parts.json", ref["sha256"])["parts"]
        files.extend(directory / p["file"] for p in parts)
    return files


def timeline(con, files: list[Path], *, org: str | None = None, native: tuple[str,str] | None = None,
             name: str | None = None, event: str | None = None, day: dt.date | None = None,
             limit: int = 100, offset: int = 0) -> dict:
    """Source facts and exact reported periods only. Never carry a later name backward."""
    if sum(v is not None for v in (org,native,name,event)) != 1 or not 1 <= limit <= 1000 or offset < 0:
        raise ValueError("Choose one lookup and a page size from 1 to 1000")
    if org is not None:
        if not org.startswith("org:"):
            raise ValueError("Use an organization identifier")
        where = """((source_system,source_id) IN (SELECT source_system,source_id FROM owners WHERE org_id=?)
                OR (object_system,object_id) IN (SELECT source_system,source_id FROM owners WHERE org_id=?))"""
        args = [org,org]
    elif native is not None:
        if len(native) != 2 or not all(v.strip() for v in native):
            raise ValueError("Provide both a source namespace and native identifier")
        where = "((source_system=? AND source_id=?) OR (object_system=? AND object_id=?))"
        args = [*native,*native]
    elif name is not None:
        search = normalize_name(name)
        if not search:
            raise ValueError("A name is required")
        where = """normalized_value=? AND (contains(kind,'name') OR kind='alias')"""
        args = [search]
    else:
        if not event or not event.strip():
            raise ValueError("A dated event key is required")
        where, args = "event_id=?", [event]
    paths = [str(p) for p in files]
    ids, = [p for p in files if p.name == "identifiers.parquet" and p.parent.parent.name=="registry"]
    subjects(con, ids, [p for p in files if p.parent.parent.name=="education"])
    # Read the owner's primary and reverse relationship keys independently.
    # Comparisons use bound dates, never a release date as an event date.
    date_check = "true"
    if day:
        date_check = """((? IN (observed_on,observed_through)) OR
             (date_basis='tax_period' AND ? BETWEEN observed_on AND observed_through)
           OR (? BETWEEN valid_from AND coalesce(valid_through,valid_from)
               AND coalesce(precision,'day')='day'))"""
        args += [day,day,day]
    query = f"""WITH facts AS (
        SELECT * FROM read_parquet(?) WHERE audience='internal_evidence_only'
        AND kind <> 'hold' AND ({where}) AND ({date_check})
      ), related AS ({association_sql()})
      SELECT * EXCLUDE (normalized_value,profile_id), {DISPLAY_SQL} AS display_value,
         CASE WHEN basis IN ('catalog','dated_owner') THEN profile_id END AS supported_org_id,
         CASE WHEN basis='identifier_only' THEN profile_id END AS indexed_owner_only
      FROM related WHERE basis <> 'held'
      ORDER BY coalesce(valid_from,observed_on) NULLS LAST, source,source_version,fact_id
      LIMIT ? OFFSET ?"""
    records = con.execute(query, [paths, *args, limit+1, offset]).to_arrow_table().to_pylist()
    return {"status": "evidence" if records else "no_matching_evidence",
            "effective_on":day, "offset":offset, "more":len(records)>limit, "records":records[:limit]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, required=True)
    parser.add_argument("--lock", required=True)
    parser.add_argument("--history", type=Path, required=True)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--org")
    group.add_argument("--native", nargs=2, metavar=("SYSTEM","ID"))
    group.add_argument("--name")
    group.add_argument("--event")
    parser.add_argument("--effective-on", type=dt.date.fromisoformat)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--offset", type=int, default=0)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp, connect(Path(tmp)) as con:
        files = open_bundle(con,args.catalog,args.lock,args.history)
        answer = timeline(con,files,org=args.org,native=args.native,name=args.name,event=args.event,
                          day=args.effective_on,limit=args.limit,offset=args.offset)
        print(json.dumps({"catalog_lock":args.lock,**answer}, default=str, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
