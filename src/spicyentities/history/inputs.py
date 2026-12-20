"""Discover private, local organization history inputs without running a catalog or ledger loader.

Discovery writes a new directory. Replay takes an independently pinned manifest digest.
Only ready input rows are consumable. Raw receipt rows preserve original custody without
conferring permission to infer ownership, publish values or read restricted columns.
"""

from __future__ import annotations

import argparse
import collections
import gzip
import hashlib
import json
import os
import re
import sqlite3
from pathlib import Path
from urllib.parse import unquote, urlparse

import duckdb
import pyarrow.parquet as pq

FORMAT = "org-history-inputs@1"
CENTRAL = (
    "family:irs-form990",
    "family:sam-entities",
    "family:lobbying-filings",
    "family:fec-committee-history",
    "family:fec-committees",
    "family:usaspending-recipients",
    "family:sec-edgar",
    "sec-edgar-submissions",
    "family:committee-rosters",
)
RAW = {
    "irs-form990",
    "irs-eo-bmf",
    "irs-527",
    "sam-entities",
    "fec-committees",
    "lobbying-filings",
    "sec-edgar",
    "usaspending-awards",
    "committee-rosters",
}
MEMBERS = set(
    """sam-entities usaspending-recipients usaspending-transactions lobbying-filings
lobbying-affiliated-organizations lobbying-foreign-entities lobbying-clients lobbying-registrants
irs990-grants irs990-filings irs527-form8871 sec-filings sec-issuer-sources fec-committees
fec-committee-history fec-committee-master-observations fec-committee-observations""".split()
)
LOCKS = {
    "bridge": "1c28268cbeede63ea30ce77015b329288faaa87d50daee35928b28a29593af83",
    "upstream": "7f33c57f78412713897f0aaf59ae4f9ca79f244b491d37ee0b72fa8c0db8b1dc",
    "reviewed": "39c25a2dd5402148738ea9c870983695e0c54e0269aef3d6ecd780755758d4b2",
    "candidate": "a55d2b6370ea449fcaf93148d2cd2fbd80ac3c79a14666e28c41abfcad79bec6",
}
ORG_TABLES = {
    "linked/" + name
    for name in (
        "organizations",
        "entity-labels",
        "entity-relationships",
        "entity-identifiers",
        "entity-lifecycle-events",
        "entity-judgements",
        "entity-redirects",
        "entity-overrides",
        "identifier-attributes",
    )
} | {"source/relationship-mentions"}
RIGHTS = {
    "irs": "Private filer and grant observations only. Keep third-party reports separate. No EIN joins or contributor records.",
    "sam": "Private organization observations. Require SAM display permission on original rows. No payments or personal contacts.",
    "civic": "Only committee, registrant, client and affiliate roles. Exclude contributors, individuals and financial disclosures.",
    "legal": "Issuer or registered organization facts only. No reporting owners, securities holdings or fund identity promotion.",
    "education": "Institution, system and program evidence only. Preserve scope and reuse holds.",
    "government": "Agency and committee history under the pinned RefSpec and committee decisions.",
    "reviewed": "Private accepted organization decisions and individual episodes only. Respect row audiences.",
    "comments": "SpicyGov owns comments, hearings and letters. Versioned read-time comparison only.",
    "evidence": "Custody, comparison or review only. No extraction authorization.",
}


def digest(path):
    with Path(path).open("rb") as f:
        before = os.fstat(f.fileno())
        result = hashlib.file_digest(f, "sha256").hexdigest()
        after = os.fstat(f.fileno())
    if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
        after.st_size,
        after.st_mtime_ns,
        after.st_ctime_ns,
    ) or not os.path.samestat(after, os.stat(path)):
        raise ValueError(f"changed during hash: {path}")
    return result


def bare(pin):
    value = pin.removeprefix("sha256:")
    if not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError(f"invalid SHA-256 {pin!r}")
    return value


def family(name):
    key = name.replace("_", "-").lower()
    for prefixes, kind in [
        (("irs", "eo-"), "irs"),
        (("sam-", "usaspending", "child-profiles", "all-prime"), "sam"),
        (("fec-", "lobbying-"), "civic"),
        (("gleif-", "sec-", "submission."), "legal"),
        (("ipeds", "ror", "scorecard", "lifecycle", "institutions"), "education"),
        (("committee", "agency-", "era-"), "government"),
    ]:
        if key.startswith(prefixes):
            return kind
    return "evidence"


def collect_sidecars(raw):
    counts = collections.Counter()
    rows = []
    seen = []
    for p in sorted((raw / "acquisitions/sha256").glob("*/*")):
        with p.open("rb") as f:
            if hashlib.file_digest(f, "sha256").hexdigest() != p.name:
                raise ValueError(f"changed receipt {p}")
            f.seek(0)
            data = json.load(f)
        seen.append(p.name)
        for item in data["files"]:
            key = (
                (item.get("family") or item.get("dataset_id") or "").removeprefix("family:").replace("_", "-")
            )
            counts[key] += 1
            if key in RAW:
                rows.append((str(p), dict(item, family=key)))
    return dict(counts=counts, rows=rows, sha256=hashlib.sha256("".join(sorted(seen)).encode()).hexdigest())


def collect_index(index, raw, output):
    """Keep the large object inventory separate, including failed and provisional holdings."""
    counts = collections.defaultdict(collections.Counter)
    query = """SELECT f.id,f.status,f.sha256,r.object,r.encoding,r.stored_bytes,r.stored_sha256
        FROM files f LEFT JOIN raw_objects r ON f.sha256=r.sha256
        WHERE f.collection_id=? ORDER BY f.id"""
    checked = {}
    with sqlite3.connect(index.as_uri() + "?mode=ro&immutable=1", uri=True) as db, output.open("x") as writer:
        for source in CENTRAL:
            for key, state, sha, obj, encoding, size, stored in db.execute(query, (source,)):
                status = state
                if obj and state == "held":
                    if obj not in checked:
                        path = raw / obj
                        try:
                            checked[obj] = (path.stat().st_size, digest(path))
                        except FileNotFoundError:
                            checked[obj] = "missing"
                        except OSError:
                            checked[obj] = "inaccessible"
                    got = checked[obj]
                    status = (
                        got
                        if isinstance(got, str)
                        else ("verified" if got == (size, bare(stored)) else "mismatch")
                    )
                counts[source][status] += 1
                writer.write(
                    json.dumps(
                        dict(
                            collection=source,
                            id=key,
                            status=status,
                            source_sha256=sha,
                            object=obj,
                            encoding=encoding,
                            bytes=size,
                            sha256=stored,
                        ),
                        separators=(",", ":"),
                    )
                    + "\n"
                )
    return counts


def private_dir(dest, work):
    dest = dest.absolute()
    if (
        dest != dest.resolve()
        or dest.parent.parent.parent != work / "artifacts"
        or not dest.parent.parent.name.startswith("org-history-")
        or dest.parent.name != "evidence"
        or not dest.name.startswith("inputs")
    ):
        raise ValueError("require a fresh external artifact evidence/inputs directory without symlinks")
    dest.mkdir(mode=0o700)
    return dest


ACQUISITION_INPUTS = {
    "P4": {
        "sam_entities.parquet",
        "fec_committee_history.parquet",
        "fec_committees.parquet",
        "lobbying_clients.parquet",
        "lobbying_registrants.parquet",
        "irs527_form8871.parquet",
        "gleif-RA000665-edgar-20261204",
        "gleif-RA000744-fdic-20261204",
    },
    "RL0": {
        "fec_committee_history.parquet",
        "lobbying_filings.parquet",
        "lobbying_foreign_entities.parquet",
        "lobbying_affiliated_organizations.parquet",
        "lobbying_clients.parquet",
    },
    "LDA-LOBBYISTS": {"lobbying_filings.parquet"},
    "P5": {
        "ipeds_hd",
        "ror",
        "scorecard",
        "lifecycle.parquet",
        "ipeds_unitid_reuse_candidates.parquet",
        "institutions.parquet",
    },
    "GOV-B": {"committee_labels.parquet", "committee_entities.parquet", "era_corroboration.parquet"},
    "ACQ-RL4": {"SUBMISSION.tsv"},
    "ACQ-RL5": {
        "usaspending_recipients.parquet",
        "child_profiles.jsonl",
        "child_profiles_followup.jsonl",
        "child_profiles_refetch.jsonl",
        "All_PrimeTransactions_2026-12-05_H04M46S51145643.zip",
    },
}
RAW_HOSTS = {
    "lobbying-filings": "lda.gov",
    "fec-committees": "api.open.fec.gov",
    "sec-edgar-submissions": "data.sec.gov",
    "irs-form990": "apps.irs.gov",
}


def authorized(group, source, kind):
    if group == "reviewed":
        return source in ORG_TABLES and kind == "reviewed"
    if kind != family(source) or kind in {"comments", "evidence"}:
        return False
    if group in ("bridge", "upstream"):
        return re.sub(r"-[0-9]{4}$", "", source) in MEMBERS
    if group == "raw":
        return source in RAW_HOSTS
    if group == "refspec":
        return source.startswith(("agency-registry-", "agency-history-"))
    if group == "sam-raw":
        return source == "sam-entities"
    if group == "irs-eo-bmf":
        return source == "irs_eo_bmf.parquet"
    if group in ("local", "recovery"):
        return source in {
            "sam_entities.parquet",
            "usaspending_recipients.parquet",
            "lobbying_filings.parquet",
        }
    return source in ACQUISITION_INPUTS.get(group, set())


class Inventory:
    def __init__(self):
        self.files = []
        self.checked = {}
        self.notes = {}

    def add(
        self,
        group,
        source,
        path,
        pin,
        version,
        locator,
        *,
        role="input",
        kind=None,
        size=None,
        rows=None,
        url=None,
        status=None,
        reason="",
        **more,
    ):
        path = Path(path).absolute()
        kind = kind or family(source)
        expected = bare(pin) if pin else None
        if role == "input" and (
            not expected or not authorized(group, source, kind) or not version or not locator
        ):
            raise ValueError(f"missing pin or organization authority: {source}")
        row = dict(
            group=group,
            source=source,
            path=str(path),
            version=str(version),
            locator=str(locator),
            family=kind,
            authority=RIGHTS[kind],
            role=role,
            sha256=None,
            expected_sha256=expected,
            bytes=None,
            rows=None,
            original_url=url,
            status=status,
            reason=reason,
            duplicate_of=None,
            **more,
        )
        if not status:
            try:
                if path not in self.checked:
                    self.checked[path] = (digest(path), path.stat().st_size)
                actual, n = self.checked[path]
                row.update(sha256=actual, bytes=n)
                if (expected and actual != expected) or (size is not None and size != n):
                    row.update(status="mismatch", reason=f"expected {size} bytes and {expected}")
                else:
                    if path.suffix == ".parquet":
                        meta = pq.ParquetFile(path).metadata
                        row.update(
                            rows=meta.num_rows,
                            max_group_uncompressed=max(
                                (meta.row_group(i).total_byte_size for i in range(meta.num_row_groups)),
                                default=0,
                            ),
                        )
                        if rows is not None and rows != meta.num_rows:
                            raise ValueError(f"expected {rows} rows")
                    row["status"] = "valid-empty" if row["rows"] == 0 else "ready"
            except FileNotFoundError:
                row.update(status="missing", reason="file absent at retained path")
            except OSError as e:
                row.update(status="inaccessible", reason=str(e))
            except ValueError as e:
                row.update(status="mismatch", reason=str(e))
        self.files.append(row)
        return row

    def control(self, path, pin=None):
        item = self.add(
            "controls", path.name, path, pin, pin or "local", path, role="control", kind="evidence"
        )
        if item["status"] != "ready":
            raise ValueError(f"invalid control {path} {item['reason']}")
        with path.open("rb") as f:
            return json.load(f)

    def finish(self):
        versions = collections.defaultdict(set)
        for r in self.files:
            if r["role"] == "input" and r["status"] in ("ready", "valid-empty"):
                versions[r["group"], r["source"], r["version"]].add(r["sha256"])
        copies = {}
        totals = {k: collections.Counter() for k in RIGHTS}
        for r in self.files:
            if r["role"] == "input" and r["status"] in ("ready", "valid-empty"):
                if len(versions[r["group"], r["source"], r["version"]]) > 1:
                    r.update(status="collision", reason="different content under one version")
                elif r["sha256"] in copies:
                    r.update(
                        status="duplicate", duplicate_of=copies[r["sha256"]], reason="identical input bytes"
                    )
                else:
                    copies[r["sha256"]] = r["path"]
            totals[r["family"]][r["status"]] += 1
        return dict(
            format=FORMAT,
            files=self.files,
            families={k: dict(authority=RIGHTS[k], counts=v) for k, v in totals.items()},
            notes=self.notes,
        )


def catalog(inv, root, group):
    lock = inv.control(root / "catalog.lock.json", LOCKS[group])
    (record,) = [
        f for f in lock["extensions"]["urn:ddk:catalog:output-set"] if f["path"] == "catalog.ddk.json"
    ]
    return inv.control(root / "catalog.ddk.json", record["sha256"])


def regs(inv, root):
    pins = inv.control(root / "catalog-pins.json")
    candidates = collections.defaultdict(list)
    for name in (root / "candidates.txt").read_text().splitlines():
        p = Path(name)
        if p.is_file() and p.suffix == ".parquet":
            candidates[p.stat().st_size].append(p)
    for group in ("bridge", "upstream"):
        directory = root / group
        if pins[group]["lock_sha256"] != LOCKS[group]:
            raise ValueError(f"wrong {group} lock")
        for name, key in [("current.json", "pointer_sha256"), ("release.manifest.json", "manifest_sha256")]:
            inv.control(directory / name, pins[group][key])
        cat = catalog(inv, directory / "catalog", group)
        (release,) = [x for x in cat["releases"] if x["id"] == cat["selections"][0]["release"]]
        reps = {r["version"]: r for r in cat["representations"]}
        for v in cat["versions"]:
            name = v["dataset"]
            if v["id"] not in release["members"] or name not in MEMBERS:
                continue
            r = reps[v["id"]]
            for x in r.get("members") or [
                dict(
                    path=r["location"],
                    byteSize=r["byteSize"],
                    rowCount=r["rowCount"],
                    sha256=v["reference"]["value"].get("sha256"),
                )
            ]:
                source = "-".join([name, *map(str, x.get("partitionValues", {}).values())])
                loc = directory / "members" / (source + ".pin.json")
                expected = x.get("sha256")
                if loc.is_file():
                    m = inv.control(loc)
                    if (m["url"], m["source"], m["dataset"]) != (x["path"], group, name) or (
                        expected
                        and (expected, x["byteSize"], x["rowCount"]) != (m["sha256"], m["bytes"], m["rows"])
                    ):
                        raise ValueError(f"catalog member mismatch {loc}")
                    version = v["id"] if expected else "live:" + m["sha256"]
                    if not expected and (m["rows"], m["bytes"]) != (x["rowCount"], x["byteSize"]):
                        inv.add(
                            group,
                            source,
                            loc.with_suffix(".absent"),
                            None,
                            v["id"],
                            loc,
                            role="evidence",
                            status="missing",
                            reason="live endpoint changed since catalog",
                            catalog_rows=x["rowCount"],
                            catalog_bytes=x["byteSize"],
                        )
                    inv.add(
                        group,
                        source,
                        m["file"],
                        m["sha256"],
                        version,
                        loc,
                        size=m["bytes"],
                        rows=m["rows"],
                        url=m["url"],
                        catalog_version=v["id"],
                        capture_etag=m.get("etag"),
                        reason="" if expected else "separately pinned live capture",
                    )
                else:
                    match = next(
                        (p for p in candidates[x["byteSize"]] if expected and digest(p) == expected), None
                    )
                    inv.add(
                        group,
                        source,
                        match or directory / "members" / (source + ".parquet"),
                        expected,
                        v["id"],
                        directory / "catalog/catalog.ddk.json",
                        size=x["byteSize"],
                        rows=x["rowCount"],
                        url=x["path"],
                        role="input" if match else "evidence",
                        status=None if match else "missing",
                        reason="" if match else "no digest-matched retained member",
                    )


def releases(inv, artifacts):
    evidence = (
        artifacts / "comment-bridge-independent-review-20261215T1815Z/identity-evidence/catalog-history.json"
    )
    versions = inv.control(evidence)
    for group, key in [("reviewed", "bridge-v42"), ("candidate", "roster-candidate-v43")]:
        ref = versions[key]
        path = Path(ref["catalog"])
        cat = catalog(inv, path.parent, group)
        (rel,) = [r for r in cat["releases"] if r["id"] == ref["release"]]
        for v in cat["versions"]:
            if v["id"] not in rel["members"] or v["dataset"] not in ORG_TABLES:
                continue
            x = v["reference"]["value"]
            inv.add(
                group,
                v["dataset"],
                unquote(urlparse(x["location"]).path),
                x["sha256"],
                v["id"],
                path,
                kind="reviewed",
                role="input" if group == "reviewed" else "comparison",
            )


def receipts(inv, artifacts, repo):
    base = artifacts / "spicyentities-phase2-20261204/acquisitions"
    for rec in inv.control(repo / "bundles/phase2.pin.json")["files"]:
        g = rec["bundle"]
        if g not in ACQUISITION_INPUTS:
            continue
        p = base / rec["path"]
        chosen = p.name in ACQUISITION_INPUTS[g]
        row = inv.add(
            g,
            p.name,
            p,
            rec["sha256"],
            rec["name"],
            repo / "bundles/phase2.pin.json",
            size=rec["bytes"],
            role="input" if chosen else "evidence",
            url=rec["sourceUrl"],
        )
        if not p.name.lower().startswith("receipts") or row["status"] != "ready":
            continue
        if p.suffix == ".jsonl":
            with p.open() as f:
                items = list(map(json.loads, f))
        else:
            record = json.loads(p.read_text())
            items = record.get("files", []) if g != "ACQ-RL5" else record["inputs"]
        for i, x in enumerate(items):
            loc = f"{p}#{i}"
            if g == "GOV-B":
                continue
            if g == "ACQ-RL4":
                ext = x["extracted"]
                sub = ext["files"]["SUBMISSION.tsv"]
                inv.add(
                    g,
                    "SUBMISSION.tsv",
                    base / g / ext["dir"] / "SUBMISSION.tsv",
                    sub["sha256"],
                    x["quarter"],
                    loc,
                    size=sub["bytes"],
                    url=x["url"],
                )
                target = base / g / x["file"]
            elif g == "ACQ-RL5":
                target = base / x["path"]
                if target.suffix not in (".parquet", ".zip", ".jsonl"):
                    continue
            elif g in ("P5", "LDA-LOBBYISTS"):
                target = base / g / x["path"]
            else:
                target = p.parent / x["file"]
            source = target.parent.name if target.name.startswith("page-") else target.name
            if g == "P5":
                source = Path(x["path"]).parts[1]
            eligible = source in ACQUISITION_INPUTS[g] and "Dict" not in target.name
            version = (
                x.get("generation_prefix")
                or x.get("upstream_version")
                or x.get("golden_copy_publish_date")
                or x["sha256"]
            )
            inv.add(
                g,
                source,
                target,
                x["sha256"],
                f"{version}/{target.name}",
                loc,
                size=x["bytes"],
                rows=x.get("rows"),
                role="input" if eligible else "evidence",
                url=x.get("url"),
                capture=x.get("fetched_at"),
            )


def official(inv, repo, artifacts, raw, run):
    roster = repo / "bundles/irs-eo-bmf.pin.json"
    bmf = inv.control(roster)
    for r in bmf["files"]:
        inv.add(
            "irs-eo-bmf",
            r["path"],
            artifacts / "spicyentities-irs-eo-bmf" / r["path"],
            r["sha256"],
            bmf["snapshotDate"],
            roster,
            size=r["bytes"],
            role="input" if r["name"] == "irs-eo-bmf" else "evidence",
            url=r["sourceUrl"],
        )
    for k, x in bmf["regions"].items():
        sha = bare(x["sourceSha256"])
        inv.add(
            "irs-eo-bmf",
            k,
            raw / "objects/sha256" / sha[:2] / sha,
            sha,
            bmf["snapshotDate"],
            roster,
            size=x["bytes"],
            role="original",
            kind="irs",
            url=x["sourceUrl"],
        )
    for pin in sorted((repo / "fixtures").glob("agency*.pin.json")):
        data = inv.control(pin)
        root = pin.parent / pin.name.removesuffix(".pin.json") if "members" in data else pin.parent
        for x in data.get("members", [data]):
            inv.add(
                "refspec",
                Path(x["path"]).name,
                root / x["path"],
                x["sha256"],
                pin.name,
                pin,
                size=x["byteLength"],
                rows=x.get("rowCount"),
            )
    path = run / "ss-yfoh/evidence/originals/originals.json"
    doc = inv.control(path)
    if digest(doc["catalog"]) != bare(doc["catalog_sha256"]):
        raise ValueError("changed central source index")
    query = """SELECT f.sha256, r.stored_sha256, r.encoding, r.object, f.data
             FROM files f JOIN raw_objects r USING(sha256)
             WHERE f.collection_id='family:sam-entities' AND status='held' ORDER BY f.id"""
    with sqlite3.connect(Path(doc["catalog"]).as_uri() + "?mode=ro&immutable=1", uri=True) as db:
        originals = {
            bare(sha): (stored, encoding, raw / obj, json.loads(payload))
            for sha, stored, encoding, obj, payload in db.execute(query)
        }
    for x in doc["originals"]:
        sha = x["sha256"]
        stored, encoding, target, receipt = originals[sha]
        if target != Path(x["path"]):
            raise ValueError(f"wrong SAM original {target}")
        row = inv.add(
            "sam-raw",
            "sam-entities",
            target,
            stored,
            sha,
            path,
            encoding=encoding,
            capture=receipt.get("acquired_at") or receipt.get("observed_at"),
            source_sha256=sha,
            declared_total=x["declared_total"],
            records=x["records"],
            receipt=receipt.get("mapping", {}).get("receipt_evidence_ref"),
        )
        if (
            row["status"] == "ready"
            and (row["sha256"] if encoding == "raw" else decoded_digest(target, encoding)) != sha
        ):
            row.update(status="mismatch", reason="decoded source digest disagrees with originals map")
        inv.add(
            "sam-originals",
            "sam-entities",
            x["table"],
            x["table_sha256"],
            sha,
            path,
            rows=x["records"],
            original=x["path"],
            role="evidence",
        )
    inv.notes["sam_not_read"] = doc["not_read"]
    return doc


def decoded_digest(path, encoding):
    if encoding == "raw":
        return digest(path)
    if encoding != "gzip":
        raise ValueError("unknown source encoding")
    with gzip.open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def other_local(inv, work, run):
    base = work / "corpora/spicyregs/output/lobbying"
    pin = base / "lobbying-filings/members.json"
    for x in inv.control(pin)["members"]:
        if x["objectKey"] == "lobbying_filings.parquet":
            inv.add(
                "local",
                x["objectKey"],
                pin.parent / x["objectKey"],
                x["sha256"],
                x["sha256"],
                pin,
                size=x["byteSize"],
                rows=x["recordCount"],
            )
    for p in sorted(base.glob("recovery/*/objects/*/lobbying_filings.parquet")):
        inv.add("recovery", p.name, p, p.parent.name, p.parent.name, p.parent)
    for p in sorted(
        (
            work
            / "corpora/non-spicyregs/output/organization/historical-dataset-audit-20261030/comparison-inputs"
        ).glob("*/usaspending_recipients.parquet")
    ):
        inv.add("local", p.name, p, p.parent.name, p.parent.name, p.parent)
    for k in ("run-v2", "run"):
        p = run / "ss-yfoh/evidence" / k / "candidates.parquet"
        r = inv.add("review", "sam-proposals", p, None, k, p.parent / "summary.json", role="comparison")
        if k == "run" and r["status"] == "ready":
            r.update(status="superseded", reason="use corrected run-v2")
    for name in ("ss-eych/inputs-v42.json", "ss-yfoh/inputs-v2.json", "ss-yf98/inputs.json"):
        inv.control(run / name)
    inv.add(
        "comparison",
        "comments",
        run,
        None,
        "external",
        "SpicyGov",
        role="external",
        kind="comments",
        status="excluded",
        reason=RIGHTS["comments"],
    )


def raw_receipts(inv, raw, sidecars):
    inv.notes["sidecar_counts"] = sidecars["counts"]
    inv.notes["sidecars_sha256"] = sidecars["sha256"]
    for p, x in sorted(sidecars["rows"], key=lambda entry: entry[0]):
        source = x["family"]
        url = x.get("source_url") or x.get("original_location") or ""
        sha = bare(x["sha256"])
        if source == "sec-edgar" and "/submissions/" in url:
            source = "sec-edgar-submissions"
        if source == "sam-entities" and x.get("http_status") == 200:
            continue
        eligible = source in {"lobbying-filings", "fec-committees", "sec-edgar-submissions"} or (
            source == "irs-form990" and url.endswith(".zip")
        )
        failed = x.get("http_status") not in (None, 200) or x.get("response_complete") is False
        if eligible and (urlparse(url).scheme != "https" or urlparse(url).hostname != RAW_HOSTS[source]):
            raise ValueError(f"untrusted raw source {p}")
        if x.get("role") != "source-body" or x.get("response_complete") is not True or failed:
            eligible = False
        target = raw / "objects/sha256" / sha[:2] / sha
        if raw / x["object"] != target:
            raise ValueError(f"unexpected object path: {p}")
        inv.add(
            "raw",
            source,
            target,
            sha,
            sha,
            p,
            size=x.get("bytes"),
            url=url if source != "sam-entities" else None,
            role="input" if eligible else "original",
            status="refused" if failed else None,
            reason=f"response incomplete or HTTP {x.get('http_status')}" if failed else "",
            capture=x.get("observed_at") or x.get("acquired_at"),
        )


def archive_coverage(inv, raw):
    inputs = [
        r
        for r in inv.files
        if r["group"] == "bridge" and r["status"] == "ready" and r["source"].startswith("irs990-filings-")
    ]
    with duckdb.connect(
        config={"threads": 1, "memory_limit": "512MB", "max_temp_directory_size": "0B"}
    ) as db:
        for x in inputs:
            rows = db.execute(
                """SELECT json_extract_string(source_locator_json,'$.archive_sha256') AS digest,
              json_extract_string(source_locator_json,'$.archive.request_url') AS url,count(*) AS n
              FROM read_parquet(?) GROUP BY ALL ORDER BY 1,2""",
                [x["path"]],
            ).fetchall()
            for pin, url, count in rows:
                if not pin:
                    inv.notes.setdefault("missing_archive_digest", {})[x["source"]] = count
                    continue
                sha = bare(pin)
                inv.add(
                    "archives",
                    "irs-form990",
                    raw / "objects/sha256" / sha[:2] / sha,
                    sha,
                    sha,
                    x["path"],
                    role="original",
                    url=url,
                    filings=count,
                )


def write(inv, dest):
    path = dest / "manifest.json"
    with path.open("x") as output:
        json.dump(inv.finish(), output, indent=2, sort_keys=True)
        output.write("\n")
    pin = digest(path)
    with (dest / "manifest.sha256").open("x") as output:
        output.write(pin + "  manifest.json\n")
    return pin


def verify(manifest, pin, groups=None):
    if digest(manifest) != bare(pin):
        raise ValueError("changed input manifest")
    with Path(manifest).open() as f:
        data = json.load(f)
    if data["format"] != FORMAT:
        raise ValueError("unknown inventory format")
    selected = []
    seen = set()
    for x in data["files"]:
        if x["role"] == "control":
            if digest(x["path"]) != x["sha256"]:
                raise ValueError(f"changed control {x['path']}")
            continue
        if groups is not None and x["group"] not in groups:
            continue
        if x["status"] not in ("ready", "valid-empty") or x["role"] != "input":
            continue
        if not authorized(x["group"], x["source"], x["family"]) or x["authority"] != RIGHTS.get(x["family"]):
            raise ValueError(f"unauthorized source {x['source']}")
        key = (x["group"], x["source"], x["version"])
        if key in seen:
            raise ValueError(f"duplicate or conflicting source version: {key}")
        seen.add(key)
        p = Path(x["path"])
        if x["expected_sha256"] != x["sha256"] or p.stat().st_size != x["bytes"] or digest(p) != x["sha256"]:
            raise ValueError(f"changed input {p}")
        if (
            x.get("source_sha256")
            and (x["sha256"] if x["encoding"] == "raw" else decoded_digest(p, x["encoding"]))
            != x["source_sha256"]
        ):
            raise ValueError(f"changed decoded source {p}")
        selected.append(x)
    return selected


def historical_snapshots(inv, work):
    audit = (
        work
        / "corpora/non-spicyregs/output/organization/historical-dataset-audit-20261030/file-dispositions.json"
    )
    for entry in inv.control(audit):
        if entry["name"] not in {"sam_entities.parquet", "usaspending_recipients.parquet"}:
            continue
        if entry["disposition"] != "retain-historical-payload":
            raise ValueError(f"unverified historical disposition {entry['id']}")
        inv.add(
            "local",
            entry["name"],
            entry["corpus_path"],
            entry["sha256"],
            entry["historical_run"],
            f"{audit}#{entry['id']}",
            size=int(entry["logical_bytes"]),
            rows=int(entry["rows"]),
        )


def discover(work):
    a = work / "artifacts"
    raw = work / "corpora/spicyregs/raw"
    repo = work / "spicyentities"
    run = a / "comment-bridge-fable-20261213-0858Z"
    inv = Inventory()
    regs(inv, a / "comment-bridge-20261213T0128Z/spicyregs-ddk")
    releases(inv, a)
    receipts(inv, a, repo)
    doc = official(inv, repo, a, raw, run)
    other_local(inv, work, run)
    raw_receipts(inv, raw, collect_sidecars(raw))
    archive_coverage(inv, raw)
    inv.notes["central_source_index"] = {k: doc[k] for k in ("catalog", "catalog_sha256")}
    historical_snapshots(inv, work)
    return inv


def extended_summary(path, manifest):
    """Reconcile later receipts with the pinned central index, without treating copies as new observations."""
    with manifest.open() as f:
        data = json.load(f)
    counts = collections.defaultdict(collections.Counter)
    indexed = set()
    with path.open() as f:
        for line in f:
            x = json.loads(line)
            counts[x["collection"]][x["status"]] += 1
            if x["status"] == "verified":
                indexed.add(bare(x["source_sha256"]))
    present = collections.defaultdict(set)
    for x in data["files"]:
        if x["group"] == "raw" and x["sha256"]:
            present[x["source"]].add(x["sha256"])
    return dict(
        format="org-history-raw@1",
        manifest_sha256=digest(manifest),
        index=data["notes"]["central_source_index"],
        counts=counts,
        unique_verified=len(indexed),
        sidecars={k: dict(indexed=len(v & indexed), additional=len(v - indexed)) for k, v in present.items()},
        central=dict(path=path.name, sha256=digest(path), bytes=path.stat().st_size),
        scope="Central object digests cover stored bytes. Gzip is decoded separately for consumed SAM sources. Evidence only.",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("discover")
    build.add_argument("--work", type=Path, required=True)
    build.add_argument("--output", type=Path, required=True)
    build.add_argument(
        "--extended", action="store_true", help="also verify and inventory central raw objects"
    )
    check = commands.add_parser("verify")
    check.add_argument("--manifest", type=Path, required=True)
    check.add_argument("--sha256", required=True)
    check.add_argument("--group", action="append")
    args = parser.parse_args()
    if args.command == "verify":
        rows = verify(args.manifest, args.sha256, args.group)
        print(json.dumps(collections.Counter(x["status"] for x in rows)))
        return
    work = args.work.resolve()
    dest = private_dir(args.output, work)
    inv = discover(work)
    print(write(inv, dest))
    if args.extended:
        path = dest / "central.jsonl"
        collect_index(
            Path(inv.notes["central_source_index"]["catalog"]), work / "corpora/spicyregs/raw", path
        )
        with (dest / "central.json").open("x") as f:
            json.dump(extended_summary(path, dest / "manifest.json"), f, sort_keys=True, indent=2)


if __name__ == "__main__":
    main()
