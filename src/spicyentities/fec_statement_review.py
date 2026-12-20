"""Compare a pinned SpicyRegs Form 1 filing inventory with dated committee roles.

One observation is one field position in one original. A committee's candidate
designation in a cycle is a different fact. This review never lands an edge.
"""

from __future__ import annotations

import argparse
import json
import re
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import duckdb
from refspec.input_pin import read_verified_file_pin

from spicyentities.lobbying_profiles import _verified, release_bundle


def _day(value: str | None) -> date | None:
    try:
        return date.fromisoformat(value) if value and re.fullmatch(r"[0-9]{8}", value) else None
    except ValueError:
        return None


def _reported(filing: dict) -> set[str]:
    return {p["target"] for p in filing["participants"]
            if p["kind"] == "committee" and p["status"] == "source_id_shape" and p["target"] != filing["filer"]}


def _namespace(filing: dict) -> str:
    return "SEN" if "/senate/posted/" in filing["source_url"] else "FEC"


def _revision(filing: dict) -> tuple[str, int] | None:
    if not filing["qualified"]:
        return None
    namespace = _namespace(filing)
    if filing["form"] == "F1N":
        name = filing["file"].removesuffix(".fec")
        return (f"{namespace}-{name}", 0) if name.isdecimal() else None
    number = filing["amendment"]
    root = filing["original"]
    if (number and number.isdecimal() and int(number) > 0 and root
            and re.fullmatch(namespace + r"-[0-9]+", root)):
        return root, int(number)
    return None


def _changes(filings: dict) -> dict:
    """Compare adjacent retained revisions only. A missing name establishes no termination."""
    index = defaultdict(list)
    unsupported = set()
    for key, filing in filings.items():
        if not filing["qualified"]:
            unsupported.add(_namespace(filing) + "-" + filing["file"].removesuffix(".fec"))
        if revision := _revision(filing):
            index[filing["filer"], *revision].append(key)
    changes = {}
    for key, filing in filings.items():
        if not filing["qualified"] or filing["form"] != "F1A":
            continue
        revision = _revision(filing)
        if not revision:
            changes[key] = {"status": "unresolved_reference"}
            continue
        root, n = revision
        prior = index[filing["filer"], root, n - 1]
        if not prior:
            gap = "unsupported_predecessor" if n == 1 and root in unsupported else "missing_predecessor"
            changes[key] = {"status": gap, "root": root, "expected_number": n - 1}
        elif len(prior) != 1 or len(index[filing["filer"], root, n]) != 1:
            changes[key] = {"status": "ambiguous_revision"}
        else:
            before = _reported(filings[prior[0]])
            after = _reported(filing)
            changes[key] = {"status": "compared", "prior": prior[0], "added": sorted(after - before),
                            "not_repeated": sorted(before - after), "repeated": sorted(before & after)}
    return changes


def _catalog(con, as_of: date):
    # Keep one record per cited source. Distinct assertions may concern the same candidate.
    rows = con.sql("""
        select object_identifier, subject_identifier, relationship_type, valid_from, valid_through,
               asserted_by, evidence_locator, source_sha256
        from relationships where audience = 'publishable' and subject_system = 'fec_candidate'
            and object_system = 'fec_committee' and validity_basis = 'cycle'
            and asserted_by in ('fec:committee-master', 'fec:candidate-master', 'fec:ccl-linkage')
            and relationship_type in ('principal_campaign_committee', 'authorized_committee',
                                      'joint_fundraising_participant')
        order by object_identifier, subject_identifier, relationship_type, valid_from, asserted_by, evidence_locator
    """).fetchall()
    roles, designations = defaultdict(list), set()
    for committee, candidate, kind, start, end, authority, locator, sha in rows:
        if not start or not end or start > end:
            continue
        if kind == "joint_fundraising_participant":
            if start <= as_of <= end:
                designations.add((candidate, committee))
        else:
            roles[committee].append({
                "candidate": candidate, "role": kind, "from": start, "through": end,
                "authority": authority, "locator": locator, "source_sha256": sha,
            })
    current = dict(con.execute("""
        select i.source_identifier, min(i.org_id)
        from identifiers i left join organizations o using (org_id)
        where i.source_system='fec_committee' and i.entity_kind='organization'
            and (i.valid_from is null or i.valid_from <= $as_of)
            and (i.valid_through is null or i.valid_through >= $as_of)
        group by i.source_identifier
        having count(*)=1 and min(o.status)='active' and min(o.audience)='publishable'
    """, {"as_of": as_of}).fetchall())
    return roles, designations, current


def compare(filings: dict, roles: dict, designations: set, current: dict, as_of: date) -> dict:
    by_version, cycles = defaultdict(Counter), defaultdict(Counter)
    membership = {}
    seen = set()
    for key, filing in filings.items():
        stats = by_version[filing["version"]]
        stats["filings"] += 1
        if not filing["qualified"]:
            stats["unsupported"] += 1
            continue
        day = _day(filing["effective"])
        cycle = str(day.year + day.year % 2) if day else "unknown"
        period = cycles[cycle]
        partners = _reported(filing)
        endpoints = {}
        for committee in sorted({filing["filer"], *partners}):
            matched = [r for r in roles.get(committee, ()) if day and r["from"] <= day <= min(as_of, r["through"])]
            endpoints[committee] = {"dated_campaign_roles": matched, "current_org_id": current.get(committee)}
        membership[key] = {"effective_cycle": cycle, "endpoints": endpoints, "namespace": _namespace(filing)}
        period["filings"] += 1
        for item in filing["participants"]:
            loc = item["locator"]
            slot = (loc["source_record_id"], item["field"])
            if slot in seen or loc["collection_id"] != key or loc["version"] != filing["version"]:
                raise ValueError(f"Repeated or inconsistent participant position in {key}")
            seen.add(slot)
            if item["kind"] != "committee":
                category = "other_target"
            elif item["status"] == "source_id_shape" and item["target"] == filing["filer"]:
                category = "self_reference"
            elif item["status"] == "source_id_shape":
                category = "reported_committee"
                endpoint = endpoints[item["target"]]
                if endpoint["current_org_id"]:
                    stats["current_partner"] += 1
                if endpoint["dated_campaign_roles"]:
                    stats["dated_partner_role"] += 1
                if endpoints[filing["filer"]]["dated_campaign_roles"]:
                    stats["dated_filer_role"] += 1
            elif item["status"] != "not_reported":
                category = "invalid_identifier"
            elif item["name"]:
                category = "name_without_id"
            else:
                category = "blank" if item["target"] == "" else "absent"
            stats[category] += 1
            period[category] += 1
        if partners:
            stats["filings_with_committee_id"] += 1
            period["filings_with_committee_id"] += 1
    return {"by_version": dict(by_version), "by_effective_cycle": dict(cycles),
            "current_designation_pairs": len(designations), "filing_links": membership,
            "amendments": _changes(filings)}


def review(inputs: dict) -> dict:
    pin = inputs["filings"]
    filings = json.loads(read_verified_file_pin(
        Path(pin["path"]), expected_byte_length=pin["bytes"], expected_sha256="sha256:" + pin["sha256"],
    ))
    tables, observed = release_bundle(Path(inputs["catalog"]), inputs["lock"], inputs["release"])
    as_of = date.fromisoformat(observed)
    used = {key: tables[key] for key in ("in_identifiers", "in_organizations", "in_relationships")}
    with duckdb.connect(config={"threads": "2", "memory_limit": "512MB"}) as con:
        for name, selected in used.items():
            con.execute(f"create view {name.removeprefix('in_')} as from read_parquet('{_verified(selected)}')")
        result = compare(filings, *_catalog(con, as_of), as_of)
    return {"inputs": inputs, "tables": used, "audience": "internal_evidence_only", "as_of": observed, **result}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.out.resolve().is_relative_to(Path(__file__).resolve().parents[2]):
        parser.error("Keep review evidence outside this repository")
    result = review(json.loads(args.inputs.read_text()))
    with args.out.open("x") as stream:
        json.dump(result, stream, indent=2, sort_keys=True, default=date.isoformat)
        stream.write("\n")
