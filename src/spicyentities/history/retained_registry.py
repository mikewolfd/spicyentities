"""Compare original recipient pages and committee masters to private history.

An archive digest identifies an undated snapshot. Neither its ZIP timestamp
nor a local path supplies a reporting cycle, observation day or effective date.
"""

import argparse
from collections import Counter
import gzip
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import tempfile
from zipfile import ZipFile

import pyarrow as pa

from . import civic, inputs, model, runner, sam

FEC = "family:fec-committee-history"
USA = "family:usaspending-recipients"
OFFICE = "address_line1,address_line2,city,region,postal_code,country"
RID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-C"


def _original(raw, item):
    sha = inputs.bare(item["source_sha256"])
    suffix = {"gzip": ".gz", "raw": ""}.get(item["encoding"])
    expected = f"objects/sha256/{sha[:2]}/{sha}{suffix}"
    if (
        item["collection"] not in (FEC, USA)
        or item["status"] != "verified"
        or suffix is None
        or item["object"] != expected
    ):
        raise ValueError("Unverified source path, scope or encoding")
    data = (raw / expected).read_bytes()
    if len(data) != item["bytes"] or hashlib.sha256(data).hexdigest() != inputs.bare(item["sha256"]):
        raise ValueError("Changed stored original")
    data = gzip.decompress(data) if suffix else data
    if hashlib.sha256(data).hexdigest() != sha:
        raise ValueError("Changed decoded original")
    return data


def _master(data):
    with ZipFile(BytesIO(data)) as archive:
        if archive.namelist() != ["cm.txt"]:
            raise ValueError("Expected only the FEC committee master")
        with archive.open("cm.txt") as rows:
            for n, row in enumerate(rows, 1):
                fields = row.rstrip(b"\r\n").split(b"|")
                if len(fields) != 15:
                    raise ValueError("Unexpected committee master fields")
                # Skip treasurer, linked persons and all non-office fields.
                yield (n, *(fields[i].decode() or None for i in (0, 1, 3, 4, 5, 6, 7)))


def _stage(con, table, columns, rows):
    schema = pa.schema([(k, pa.string()) for k in columns.split()])
    batch = []

    def flush():
        incoming = pa.Table.from_arrays([pa.array(vals, pa.string()) for vals in zip(*batch)], schema=schema)
        con.register("incoming_rows", incoming)
        try:
            con.execute(f"INSERT INTO {table} FROM incoming_rows")
        finally:
            con.unregister("incoming_rows")
        batch.clear()

    con.execute(f"CREATE TEMP TABLE {table} ({','.join(name+' VARCHAR' for name in schema.names)})")
    for r in rows:
        batch.append(r)
        if len(batch) == 32768:
            flush()
    if batch:
        flush()


def _scan(con, central, raw, stats):
    inventory = {}
    for line in central.open():
        item = json.loads(line)
        family = item["collection"]
        if family not in (FEC, USA):
            continue
        stats[family + "_references"] += 1
        key = (family, inputs.bare(item["source_sha256"]))
        ref = {k: v for k, v in item.items() if k != "id"}
        if inventory.setdefault(key, ref) != ref:
            raise ValueError("Conflicting original references")
    details = []

    def rows(family):
        for (source, sha), item in sorted(inventory.items()):
            if source != family:
                continue
            data = _original(raw, item)
            if family == FEC:
                if not data.startswith(b"PK"):
                    stats["fec_non_master"] += 1
                    continue
                stats["masters"] += 1
                for n, *values in _master(data):
                    stats["master_rows"] += 1
                    yield (sha, str(n), *values)
                continue
            try:
                doc = json.loads(data)
            except (UnicodeError, json.JSONDecodeError):
                stats["unreadable_json"] += 1
                continue
            if isinstance(doc, dict) and "recipient_id" in doc and "business_types" in doc:
                details.append((sha, doc))
                stats["detail_objects"] += 1
            elif isinstance(doc, dict) and set(doc) == {"page_metadata", "results"}:
                stats["pages"] += 1
                for i, result in enumerate(doc["results"]):
                    stats["page_rows"] += 1
                    yield (
                        sha,
                        str(i),
                        *(result[k] for k in ("id", "uei", "name", "recipient_level")),
                    )
            else:
                stats["non_recipient_json"] += 1

    _stage(
        con,
        "masters",
        "sha pos committee_id name street1 street2 town state zip",
        rows(FEC),
    )
    _stage(con, "pages", "sha pos rid uei name lvl", rows(USA))
    con.execute("CREATE TEMP TABLE approved_hashes AS SELECT DISTINCT sha FROM masters UNION SELECT sha FROM pages")
    _stage(con, "objects", "sha source_path", ((sha, item["object"]) for (_, sha), item in inventory.items()))
    for family in (FEC, USA):
        stats[family + "_originals"] = sum(source == family for source, _ in inventory)
    return details


def _baseline(con, root, spec, stats):
    evidence = root / "evidence"
    manifest = runner.read_pinned(evidence / "inputs-v2/manifest.json", spec["manifest_sha256"])
    selected = runner.read_pinned(evidence / "selected-partitions.json", spec["selected_sha256"])
    sources = sam.select_inputs(manifest["files"])
    recipients = [f for f in sources if f["source"].startswith("usaspending") and f["path"].endswith(".parquet")]
    profiles = [f for f in sources if f["source"].startswith("child_profiles")]
    history = [
        f
        for f in civic.select_inputs(manifest["files"])
        if f["source"] in ("fec_committee_history.parquet", "fec_committees.parquet")
    ]
    if manifest["format"] != inputs.FORMAT or any(
        not inputs.authorized(f["group"], f["source"], f["family"]) or f["authority"] != inputs.RIGHTS[f["family"]]
        for f in recipients + history + profiles
    ):
        raise ValueError("Unapproved baseline")
    runner.verify_files(recipients + history + profiles)

    def verified_children():
        for f in profiles:
            for _, _, body in sam._profiles(f, Counter()):
                kinds = body.get("business_types") or []
                if kinds and not any(map(sam._personal, kinds)):
                    yield body["recipient_id"], body["uei"]

    _stage(con, "profile_types", "rid uei", verified_children())
    stats.update(selected_recipient_files=len(recipients), selected_master_files=len(history))
    con.execute(
        "CREATE TEMP TABLE recipient_base AS SELECT DISTINCT recipient_id AS rid,uei,name,recipient_level AS lvl FROM read_parquet(?)",
        [[f["path"] for f in recipients]],
    )
    con.execute(
        "CREATE TEMP TABLE fec_base AS SELECT DISTINCT committee_id,name,state FROM read_parquet(?,union_by_name=true)",
        [[f["path"] for f in history]],
    )
    for family in ("sam", "civic"):
        fingerprint, digest = selected[family]
        folder = root / "data" / family / inputs.bare(fingerprint)
        parts = runner.read_pinned(folder / "parts.json", digest)
        if (
            parts["family"] != family
            or parts["fingerprint"] != fingerprint
            or parts["inputs_sha256"] != spec["manifest_sha256"]
        ):
            raise ValueError("Wrong selected generation")
        named = {p["file"]: p for p in parts["parts"]}
        if family == "sam":
            names = ["sam-" + f["sha256"][:24] + ".parquet" for f in profiles + recipients]
        else:
            names = ["fec_committee_history.parquet", "fec_committees.parquet"]
        paths = [str(runner.verify_part(folder, named[name])) for name in names]
        con.execute(
            f"""CREATE TEMP TABLE selected_{family} AS SELECT
            source,source_system,source_id,record_id,role,value AS name,{OFFICE}
            FROM read_parquet(?) WHERE audience='internal_evidence_only'""",
            [paths],
        )
    # The selected child profiles have passed the SAM-wide individual denylist
    # and matched their requested profile ID, response status, level and UEI.
    con.execute(
        """CREATE TEMP TABLE cleared AS SELECT DISTINCT record_id AS rid, source_id AS uei
        FROM selected_sam WHERE source='usaspending:recipient-profile' AND source_system='sam'
        AND role='recipient' AND (record_id,source_id) IN (SELECT rid,uei FROM profile_types)
        AND regexp_full_match(record_id,?) AND regexp_full_match(source_id,'[A-Z0-9]{12}')
        QUALIFY count(DISTINCT source_id) OVER(PARTITION BY record_id)=1""",
        [RID],
    )


def _compare_fec(con, stats):
    stats["different_master_triples"], stats["new_committee_ids"] = con.execute("""
        SELECT count(*), count(DISTINCT committee_id) FILTER (committee_id NOT IN (SELECT committee_id FROM fec_base))
        FROM (SELECT committee_id,name,state FROM masters EXCEPT FROM fec_base)""").fetchone()
    fields = ["street1", "street2", "town", "state", "zip", "NULL::VARCHAR"]
    con.execute(
        f"""CREATE TEMP TABLE masked AS SELECT sha,pos,committee_id,name,
        {civic._office(fields, "true")} FROM masters
        WHERE regexp_full_match(committee_id,?) AND nullif(trim(name),'') IS NOT NULL""",
        [civic.system_pattern("fec_committee")],
    )
    con.execute(f"""CREATE TEMP TABLE committee_delta AS
        SELECT * FROM masked m WHERE NOT EXISTS (
            SELECT 1 FROM selected_civic s WHERE s.source_system='fec_committee'
            AND s.source_id=m.committee_id AND s.name=m.name
            AND (m.region IS NULL AND m.address_line1 IS NULL AND m.address_line2 IS NULL
                 AND m.city IS NULL AND m.postal_code IS NULL OR
                 ({','.join('m.'+c for c in OFFICE.split(','))}) IS NOT DISTINCT FROM
                 ({','.join('s.'+c for c in OFFICE.split(','))})))""")
    stats["eligible_master_rows"] = con.execute("SELECT count(*) FROM masked").fetchone()[0]
    stats["distinct_committee_payloads"], stats["distinct_committee_names"] = con.execute(f"""
        SELECT count(DISTINCT (committee_id,name,{OFFICE})),count(DISTINCT (committee_id,name)) FILTER (
          (committee_id,name) NOT IN (SELECT (source_id,name) FROM selected_civic WHERE source_system='fec_committee'))
        FROM committee_delta""").fetchone()
    stats["held_master_rows"] = stats["master_rows"] - stats["eligible_master_rows"]
    stats["committees_with_differences"], stats["distinct_office_differences"] = con.execute(f"""
        SELECT count(DISTINCT committee_id),count(DISTINCT (committee_id,{OFFICE})) FILTER (
          (committee_id,{OFFICE}) NOT IN (SELECT (source_id,{OFFICE}) FROM selected_civic WHERE source_system='fec_committee')
          AND coalesce({OFFICE}) IS NOT NULL)
        FROM committee_delta""").fetchone()
    return f"""SELECT 'fec:committee-master'  AS source, 'fec_committee' AS source_system,
        committee_id AS source_id,committee_id AS record_id,'committee' AS scope,
        'committee' AS role,'CMTE_NM' AS field_path,'cm.txt#line='||pos AS locator,
        pos AS element_id,'committee_office' AS address_type,{OFFICE},name AS value,sha FROM committee_delta"""


def _compare_pages(con, stats):
    con.execute("""CREATE TEMP TABLE missing AS
        SELECT rid,uei,name,lvl FROM pages EXCEPT FROM recipient_base""")
    (
        stats["different_recipient_tuples"],
        stats["new_ueis"],
        stats["profile_held_tuples"],
    ) = con.execute("""
        SELECT count(*),count(DISTINCT uei) FILTER (uei NOT IN (SELECT uei FROM recipient_base WHERE uei IS NOT NULL)),
               count(*) FILTER (NOT EXISTS (SELECT 1 FROM cleared c WHERE m.rid=c.rid AND m.uei=c.uei AND lvl='C'))
        FROM missing m""").fetchone()
    stats["admitted_recipient_tuples"] = con.execute("""SELECT count(*) FROM missing JOIN cleared USING(rid,uei)
        WHERE lvl='C' AND nullif(trim(name),'') IS NOT NULL""").fetchone()[0]
    return """SELECT 'usaspending:recipient-page'  AS source, 'sam' AS source_system, uei AS source_id,
        rid AS record_id,'recipient_snapshot' AS scope,'recipient_C' AS role,'name' AS field_path,
        'results['||pos||']' AS locator,pos AS element_id,name AS value,sha
        FROM pages JOIN missing USING(rid,uei,name,lvl) JOIN cleared USING(rid,uei)
        WHERE lvl='C' AND nullif(trim(name),'') IS NOT NULL"""


def _compare_details(con, details, stats):
    def rows():
        for sha, doc in details:
            rid, uei = doc["recipient_id"], doc.get("uei")
            if doc["recipient_level"] != "C" or any(map(sam._personal, doc["business_types"] or [])):
                stats["held_detail_role_or_personal"] += 1
                continue
            if not con.execute("SELECT 1 FROM cleared WHERE rid=? AND uei=?", [rid, uei]).fetchone():
                stats["held_detail_unverified"] += 1
                continue
            stats["verified_detail_objects"] += 1
            con.execute("INSERT INTO approved_hashes VALUES (?)", [sha])
            a = doc.get("location") or {}
            yield (
                sha,
                rid,
                uei,
                "recipient",
                "name",
                doc.get("name"),
                a.get("address_line1"),
                a.get("address_line2"),
                a.get("city_name"),
                a.get("state_code") or a.get("foreign_province"),
                sam._postal(a.get("zip"), a.get("zip4")) or a.get("foreign_postal_code"),
                a.get("country_code"),
            )
            for n, label in enumerate(doc.get("alternate_names") or []):
                yield (
                    sha,
                    rid,
                    uei,
                    "alternate",
                    f"alternate_names[{n}]",
                    label,
                    *([None] * 6),
                )

    _stage(
        con,
        "details",
        "sha rid uei role field_path name street1 street2 town state zip nation",
        rows(),
    )
    fields = "street1 street2 town state zip nation".split()
    con.execute(f"""CREATE TEMP TABLE detail_values AS SELECT sha,rid,uei,role,field_path,name,
        {civic._office(fields,"true")} FROM details WHERE nullif(trim(name),'') IS NOT NULL""")
    return f"""SELECT 'usaspending:retained-profile' AS source,'sam' AS source_system,uei AS source_id,
        rid AS record_id,'recipient_profile' AS scope,role,field_path,field_path AS locator,
        field_path AS element_id,IF(role='recipient','recipient',NULL) AS address_type,{OFFICE},name AS value,sha
        FROM detail_values d WHERE NOT EXISTS (SELECT 1 FROM selected_sam s
        WHERE s.source='usaspending:recipient-profile' AND s.source_id=d.uei AND s.record_id=d.rid
        AND s.role=d.role AND s.name=d.name AND
        ({' AND '.join(f'(d.{c} IS NULL OR d.{c}=s.{c})' for c in OFFICE.split(','))}))"""


def run(root, raw, output, central_sha256, selected_sha256):
    evidence = root / "evidence"
    control = runner.read_pinned(evidence / "inputs-work/central-v2.json", central_sha256)
    central = evidence / "inputs-work/central.jsonl"
    if (
        control["format"] != "org-history-raw@1"
        or control["central"]["path"] != central.name
        or central.stat().st_size != control["central"]["bytes"]
        or inputs.digest(central) != control["central"]["sha256"]
    ):
        raise ValueError("Unverified central inventory")
    spec = dict(
        format="retained-registry@1",
        central_sha256=central_sha256,
        selected_sha256=selected_sha256,
        manifest_sha256=control["manifest_sha256"],
        root=str(root),
        raw=str(raw),
        engine=runner.duckdb.__version__,
        reader={
            Path(p).name: inputs.digest(p)
            for p in (
                __file__,
                civic.__file__,
                sam.__file__,
                runner.__file__,
                inputs.__file__,
                model.__file__,
            )
        },
    )
    fingerprint = hashlib.sha256(runner.packed(spec)).hexdigest()
    if output.resolve().is_relative_to(raw.resolve()) or output.resolve().is_relative_to(
        Path(__file__).resolve().parents[3]
    ):
        raise ValueError("Use external private storage")
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    stats = Counter()
    with tempfile.TemporaryDirectory(dir=output) as tmp, runner.connect(Path(tmp), memory="1050MB") as con:
        con.execute("SET max_temp_directory_size='2GB'")
        _baseline(con, root, spec, stats)
        details = _scan(con, central, raw, stats)
        for _, doc in details:
            if any(map(sam._personal, doc.get("business_types") or [])):
                con.execute("DELETE FROM cleared WHERE uei=?", [doc.get("uei")])
        parts = []
        for key, sql in (
            ("committee", _compare_fec(con, stats)),
            ("recipient", _compare_pages(con, stats)),
            ("profile", _compare_details(con, details, stats)),
        ):
            q = f"""SELECT * EXCLUDE(sha),sha AS source_sha256,sha AS source_version,
                'undated_snapshot' AS date_basis,'unknown' AS precision,
                'name' AS kind,'retained-registry@1' AS method_version FROM ({sql}) JOIN objects USING(sha) ORDER BY sha, locator"""
            parts.append(runner.materialize(con, output, key, q, {}, fingerprint))
        if inputs.digest(central) != control["central"]["sha256"]:
            raise ValueError("Changed central inventory")
        receipt = output / "receipt.json"
        runner.commit_json(
            receipt,
            dict(
                **spec,
                fingerprint=fingerprint,
                accounting=stats,
                parts=parts,
                scope="Private, undated source observations only. source_sha256 identifies the decoded original in central.jsonl.",
            ),
        )
        (output / "receipt.sha256").write_text(inputs.digest(receipt) + "  receipt.json\n")
        print(stats, [(part["file"], part["rows"]) for part in parts])
        print(receipt, inputs.digest(receipt))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "raw", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--central-sha256", required=True)
    parser.add_argument("--selected-sha256", required=True)
    os.umask(0o077)
    run(**vars(parser.parse_args()))
