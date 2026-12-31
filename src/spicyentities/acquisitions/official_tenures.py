"""Compile retained committee observations and official FJC service records (ss-llh1).

This is offline. A revision dates an observation, never an election or discharge.
Only the identifier index and the normal audience policy resolve endpoints.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import date, datetime
from hashlib import sha256
import io
import json
from pathlib import Path
import re
import subprocess
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from spicy_docs.sources import fjc

from spicyentities.bundles import Pins, load_pins
from spicyentities.guards import relationship_id, relationship_key, system_pattern

PIN = "official-tenures"
# The latest retained first-parent main through the release date. No remote reads.
REVISION = "2b1fe728159fe5f5e145277794106e800719eb50"
MEMBERSHIP = "committee-membership-current.yaml"
FJC_SHA = "46093d0d1b376301bcc4a50d50873784808128796f1dc35e80c532a82f9f4a44"
FJC_CAPTURE = {
    "request_url": fjc.EXPORT_URL, "response_sha256": "sha256:" + FJC_SHA,
    "observed_at": "2026-11-13T11:37:19.689335+00:00", "byte_size": 5456258,
}
MEMBER = "congress-legislators:membership"
SERVICE = "fjc:service"
METHOD = "official-tenures@1"


def _yaml(raw: bytes) -> Any:
    return yaml.load(raw, Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader))


def _git(repo: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(repo), *args])


def _episode(kind: str, subject: str, target: str, start: date, end: date | None,
             count: int, locator: str, title: str | None = None) -> dict[str, Any]:
    seat = kind == "committee_member"
    subject_system = "bioguide" if seat else "fjc"
    target_system = {"committee_member": "house_committee", "judge_of": "fjc_court_label",
                     "appointed_by": "bioguide"}[kind]
    source = MEMBER if seat else SERVICE
    key = relationship_key(subject_system, subject, kind, target_system, target)
    if end is not None and end < start:
        raise ValueError(f"{key}: interval ends before its start")
    return {
        "relationship_id": relationship_id(key, source, start.isoformat()), "relationship_key": key,
        "relationship_type": kind, "subject_kind": "person", "subject_system": subject_system,
        "subject_identifier": subject, "object_kind": "person" if kind == "appointed_by" else "organization",
        "object_system": target_system, "object_identifier": target, "valid_from": start, "valid_through": end,
        "validity_basis": "observed_span" if seat else "stated",
        "first_observed_on": start if seat else None, "last_observed_on": end if seat else None,
        "observation_count": count, "role_detail": title, "asserted_by": source,
        "method_version": METHOD, "evidence_locator": locator,
        "assertion_basis": "derived" if seat or kind == "appointed_by" else "publisher_stated",
        "audience": "internal_evidence_only",
    }


def _terms(pins: Pins) -> dict[str, list[tuple[str, str, str]]]:
    terms = defaultdict(list)
    receipt = json.loads(pins.bytes("p1-receipts"))
    expected = {"legislators-current.yaml", "legislators-historical.yaml"}
    for file in receipt["files"]:
        if file["file"] not in expected:
            continue
        expected.remove(file["file"])
        body = (pins["p1-receipts"].path.parent / "raw" / file["file"]).read_bytes()
        if sha256(body).hexdigest() != file["sha256"]:
            raise ValueError("Legislator terms differ from the P1 receipt")
        for member in _yaml(body):
            for term in member["terms"]:
                terms[member["id"]["bioguide"]].append((str(term["start"]), str(term["end"]), term["type"]))
    if not terms or expected:
        raise ValueError("Missing congressional terms")
    return terms


def _congress(day: date) -> int:
    # Membership history begins in 2012, well after the January 3 rule.
    return (day.year - ((day.month, day.day) < (1, 3)) - 1789) // 2 + 1


def _snapshots(repo: Path, terms: dict, stats: Counter):
    # A day is the finest time unit supported by the release. Keep the last
    # first-parent revision for that day, including merges into main.
    log = _git(repo, "log", "--first-parent", "--reverse", "--format=%H %cI", REVISION, "--", MEMBERSHIP)
    revisions = {}
    for row in log.decode().splitlines():
        commit, timestamp = row.split()
        revisions[datetime.fromisoformat(timestamp).date()] = commit
    if not revisions or list(revisions) != sorted(revisions):
        raise ValueError("Missing or out-of-order committee history")
    # A continuing senator's end date cannot establish coverage of a new Congress.
    last_term_start = max(start for spans in terms.values() for start, _, _ in spans)
    terms_congress = _congress(date.fromisoformat(last_term_start))
    latest_day = max(revisions)
    committee = re.compile(system_pattern("house_committee"))
    for day, commit in revisions.items():
        supported = missing = 0
        observed = day.isoformat()
        body = _git(repo, "show", f"{commit}:{MEMBERSHIP}")
        pairs = set()
        roster = _yaml(body)
        # The January 2021 reset uses an empty YAML list.
        if roster == []:
            roster = {}
        if not isinstance(roster, dict):
            raise ValueError(f"Unknown committee snapshot shape at {commit}")
        if not roster:
            stats["empty_rosters"] += 1
        for raw, members in roster.items():
            code = raw.lower() + ("00" if len(raw) == 4 else "")
            for member in members or ():
                stats["seat_rows"] += 1
                bio = member.get("bioguide")
                if not committee.fullmatch(code):
                    stats["unsupported_committee"] += 1
                    continue
                supported += 1
                if not any(start <= observed < end and (code[0] == "j" or
                           (code[0] == "s" and chamber == "sen") or (code[0] == "h" and chamber == "rep"))
                           for start, end, chamber in terms.get(bio, ())):
                    missing += 1
                    stats["no_matching_term"] += 1
                    continue
                pairs.add((bio, code))
        congress = _congress(day)
        # Transitions can retain departing members until the next roster.
        # Only the latest day must meet the coverage threshold. Any roster
        # ahead of the terms must still refuse an unmatched seat.
        if missing and (congress > terms_congress or (day == latest_day and missing * 20 > supported)):
            raise ValueError(
                f"Committee snapshot {day} ({commit}, Congress {congress}): "
                f"{missing}/{supported} supported seats have no matching term. "
                f"Latest pinned term starts {last_term_start}. Refresh p1-receipts "
                "and both legislators YAML files together with REVISION."
            )
        stats["snapshots"] += 1
        stats["observed_pairs"] += len(pairs)
        yield day, commit, sha256(body).hexdigest(), pairs


def _memberships(snapshots):
    """Separate gaps and Congress boundaries. Retain both bracketing revisions."""
    opened = {}
    previous = None

    def finish(pair, following):
        first, last, n, prior = opened.pop(pair)
        bio, code = pair
        native = {"bioguide": bio, "committee": code, "first": first[1], "last": last[1],
                  "prior": prior, "next": following}
        locator = f"congress-legislators:membership@sha256:{first[2]}#" + json.dumps(native, separators=(",", ":"))
        return _episode("committee_member", bio, code, first[0], last[0], n, locator)

    for day, commit, digest, pairs in snapshots:
        congress = _congress(day)
        same = previous is not None and previous[0] == congress
        for pair in sorted(opened.keys() - pairs if same else opened.keys()):
            yield finish(pair, commit if same else None)
        observation = (day, commit, digest)
        for pair in pairs:
            first, _, n, prior = opened.get(pair, (observation, None, 0, previous[1] if same else None))
            opened[pair] = first, observation, n + 1, prior
        previous = congress, commit
    for pair in sorted(opened):
        yield finish(pair, None)


def _president(executives: list[dict], name: str, day: date) -> str | None:
    # The named president and the executive term must agree. A vice
    # presidency, an unindexed name or an ambiguous match cannot supply an ID.
    tokens = name.casefold().split()
    matches = []
    for entry in executives:
        n = entry["name"]
        if not tokens or tokens[-1] != n["last"].casefold() or tokens[0] != n["first"].split()[0].casefold():
            continue
        # Distinguish the Bush and Adams presidencies even if the dates
        # disagree with the record. The source often abbreviates middle names.
        middle = [word[0] for word in re.findall("[a-z]+", " ".join(tokens[1:-1]))]
        expected = [word[0] for word in n.get("middle", "").casefold().split()]
        if middle and middle != expected:
            continue
        if any(t["type"] == "prez" and str(t["start"]) <= day.isoformat() < str(t["end"]) for t in entry["terms"]):
            matches.append(entry["id"].get("bioguide"))
    return matches[0] if len(matches) == 1 else None


def _services(raw: bytes, courts: dict, executives: list[dict], stats: Counter):
    if sha256(raw).hexdigest() != FJC_SHA:
        raise ValueError("FJC CSV differs from selected capture")
    groups = defaultdict(list)
    for record in fjc.snapshot_records(io.BytesIO(raw), scope=fjc.fjc_scope(FJC_CAPTURE)):
        for slot in range(1, 7):
            fields = {k: record["fields"][f"{k} ({slot})"] for k in fjc.SERVICE_FIELDS}
            if not fields["Court Name"]:
                continue
            stats["service_rows"] += 1
            start = fields["Commission Date"]
            end = fields["Termination Date"]
            if not start or (fields["Termination"] and not end):
                stats["unknown_dates"] += 1
                continue
            start = date.fromisoformat(start)
            end = date.fromisoformat(end) if end else None
            judge = record["nid"]
            raw_id = (record["source_locator"]["csv_record_number"], slot)
            label = courts.get((fields["Court Type"], fields["Court Name"]))
            if label:
                groups["judge_of", judge, label, start].append((end, fields["Appointment Title"], raw_id))
            else:
                stats["unknown_court"] += 1
            president = _president(executives, fields["Appointing President"], start)
            if president:
                groups["appointed_by", judge, president, start].append((start, None, raw_id))
            else:
                stats["unresolved_appointer"] += 1
    for (kind, judge, target, start), rows in groups.items():
        if len({(end, title) for end, title, _ in rows}) != 1:
            stats["inconsistent_services"] += len(rows)
            continue
        end, title, _ = rows[0]
        native = {"nid": judge, "csv_record_and_service": [r[2] for r in rows]}
        if kind == "appointed_by":
            native["executive_revision"] = REVISION
        locator = f"fjc:judges@sha256:{FJC_SHA}#" + json.dumps(native, separators=(",", ":"))
        yield _episode(kind, judge, target, start, end, len(rows), locator, title)


def compile_episodes(repo: Path, raw: Path, pins: Pins) -> tuple[pa.Table, Counter]:
    stats = Counter()
    labels = pins.rows("gb-court-fjc-labels")
    courts = {(r["court_type_raw"], r["court_name_raw"]): r["court_label_id"].removeprefix("fjc-court-label:")
              for r in labels}
    if len(courts) != len(labels):
        raise ValueError("Ambiguous FJC court labels")
    executives = _yaml(_git(repo, "show", REVISION + ":executive.yaml"))
    rows = list(_services(raw.read_bytes(), courts, executives, stats))
    rows.extend(_memberships(_snapshots(repo, _terms(pins), stats)))
    if len({r["relationship_id"] for r in rows}) != len(rows):
        raise ValueError("Repeated official tenure episode")
    stats.update(r["relationship_type"] for r in rows)
    if not all(stats[t] for t in ("committee_member", "judge_of", "appointed_by")):
        raise ValueError("An official tenure source produced no usable episodes")
    return pa.Table.from_pylist(sorted(rows, key=lambda r: r["relationship_id"])), stats


def judge_services(pins: Pins) -> list[tuple[str, str, date, date | None]]:
    """Federal Judicial Center service records as (nid, court, commission date, end date)."""
    return [
        (r["subject_identifier"], r["object_identifier"], r["valid_from"], r["valid_through"])
        for r in (pins.rows(PIN) if PIN in pins else ())
        if r["relationship_type"] == "judge_of"
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--legislators-git", required=True, type=Path)
    parser.add_argument("--fjc-csv", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    table, counts = compile_episodes(args.legislators_git, args.fjc_csv, load_pins())
    with args.output.open("xb") as stream:
        pq.write_table(table, stream, compression="zstd")
    print(json.dumps(counts, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
