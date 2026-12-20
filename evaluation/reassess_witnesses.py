"""Build a private, read-only review of prior witness cuts. Never emits positive identity claims."""

from __future__ import annotations

import argparse
import csv
from datetime import date
import gzip
from hashlib import sha256
import json
from pathlib import Path
import re
from xml.etree import ElementTree

import duckdb

from spicyentities.acquisitions.ct_official_witnesses import extract_hearing_year


def dates(row, raw_store):
    """Prefer a held date or a meeting over Congress bounds. Retain disagreements."""
    observed = row["meeting_date"]
    digest = row["digest"]
    days = set()
    path = raw_store / digest[:2] / (digest + ".gz")
    if row["source"] == "mods" and path.is_file():
        data = gzip.open(path, "rb").read()
        if sha256(data).hexdigest() != digest:
            raise ValueError(f"Raw witness digest mismatch {digest}")
        for node in ElementTree.fromstring(data).iter():
            if node.tag.split("}")[-1] == "heldDate" and re.fullmatch(
                r"\d{4}-\d\d-\d\d", node.text or ""
            ):
                days.add(date.fromisoformat(node.text))
    if len(days) > 1 or observed and days and observed not in days:
        return None, "conflicting_or_multiple_days"
    if days:
        return next(iter(days)).isoformat(), "mods.heldDate"
    if observed:
        return observed.isoformat(), "meetings.meeting_date"
    year = extract_hearing_year(
        meeting_date=None,
        congress=row["congress"],
        package_id=row["package_id"],
        occasion=row["occasion"],
        person_first_seen=None,
        person_last_seen=None,
    )
    return (str(year), "inferred_congress_start") if year else (None, "unknown")


def trigger_keys(row):
    pair = row.get("trigger_left_witness_key"), row.get("trigger_right_witness_key")
    if not any(pair) and row["reason"].startswith("CUT_TRANSITIVE_CONFLICT:"):
        match = re.search(
            r"merge of ([0-9a-f]{16}) and ([0-9a-f]{16}) \(", row["detail"]
        )
        if not match:
            raise ValueError(f"Unparseable historical trigger for {row['queue_id']}")
        pair = match.groups()
    if any(pair) and (not all(pair) or pair[0] == pair[1]):
        raise ValueError("Invalid conflict trigger")
    return pair


def disposition(owners, reason, protected):
    """The dates guide a review and never authorize a disclosure or merge."""
    if not all(owners):
        return "missing_identifier"
    if len(set(owners)) != 1:
        return "conflicting_identifiers"
    if not reason.endswith(":temporal_career_gap_conflict"):
        return "independent_conflict"
    if protected:
        return "protected_history"
    return "needs_corroborated_career_history"


def retention_decisions(path):
    decisions = {}
    for line in path.read_text().splitlines():
        row = json.loads(line)
        owner = row["owner"]
        if (
            owner in decisions
            or row["decision"] != "retain_hold"
            or not row["reason"].strip()
            or not row["triggers"]
        ):
            raise ValueError(f"Invalid or unapproved disposition for {owner}")
        decisions[owner] = row
    return decisions


def write(path, rows):
    if not rows:
        raise ValueError(f"No rows for {path.name}")
    with path.open("x", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def review(args):
    target = args.output
    target.mkdir(exist_ok=False, mode=0o700)
    db = duckdb.connect(config={"threads": 2, "memory_limit": "600MB"})
    files = {
        "w": args.ct / "witnesses.parquet",
        "m": args.ct / "meetings.parquet",
        "i": args.linked / "entity-identifiers.parquet",
        "q": args.linked / "review-queue.parquet",
        "events": args.linked / "entity-lifecycle-events.parquet",
    }
    for view, path in files.items():
        db.read_parquet(str(path)).create_view(view)
    with args.shortlist.open() as f:
        shortlist = {row["owner"]: row for row in csv.DictReader(f)}
    if any(row["protected"] not in {"True", "False"} for row in shortlist.values()):
        raise ValueError("Missing protection decision")
    decision_path = Path(__file__).with_name("witness-cut-decisions.jsonl")
    reviewed = retention_decisions(decision_path)
    if set(reviewed) != set(shortlist):
        raise ValueError("Unreviewed owner population")
    history = json.loads(args.prior.read_text())["proposals"]
    pairs = [
        {k: p[k] for k in ("keep", "retire", "name", "status")}
        | {"overlap": bool({p["keep"], p["retire"]} & shortlist.keys())}
        for p in history
    ]
    write(target / "prior-pairs.csv", pairs)
    owners = dict(
        db.sql("""select source_identifier, person_id from i
                            where source_system='ct_witness_appearance'""").fetchall()
    )
    held = (
        db.sql("""select * from q where category='witness-public-mint-community-cut'
                     and disposition='held' order by queue_id""")
        .to_arrow_table()
        .to_pylist()
    )
    cuts = []
    for row in held:
        a, b = row["left_source_identifier"], row["right_source_identifier"]
        c, d = trigger_keys(row)
        ids = [owners.get(k) for k in (a, b, c, d)]
        selected = set(ids) & shortlist.keys()
        protected = any(shortlist[o]["protected"] == "True" for o in selected)
        cuts.append(
            dict(
                queue_id=row["queue_id"],
                cut_a=a,
                cut_b=b,
                trigger_a=c,
                trigger_b=d,
                cut_owner_a=ids[0],
                cut_owner_b=ids[1],
                trigger_owner_a=ids[2],
                trigger_owner_b=ids[3],
                reason=row["reason"],
                review=disposition(ids, row["reason"], protected),
                status="held",
                shortlisted=bool(selected),
            )
        )
    write(target / "cuts.csv", cuts)
    keys = {key for key, owner in owners.items() if owner in shortlist}
    keys.update(k for r in cuts for k in (r["trigger_a"], r["trigger_b"]) if k)
    # Chair at the same meeting appears under different source spellings.
    keys.update(
        k
        for (k,) in db.sql(
            "select witness_key from w where event_id=118721 and name like 'David%Walker'"
        ).fetchall()
    )
    rows = (
        db.execute(
            """select w.witness_key,w.name,w.position,w.organization,w.source,w.occasion,
                        w.package_id,w.event_id,m.meeting_date,m.congress,w.source_locator,
                        lower(hex(w.record_sha)) as digest,w.superseded_by
                        from w left join m using(event_id) where witness_key in (select unnest(?))
                        order by witness_key""",
            [sorted(keys)],
        )
        .to_arrow_table()
        .to_pylist()
    )
    if len(rows) != len(keys) or {r["witness_key"] for r in rows} != keys:
        raise ValueError(
            "Witness inputs do not cover all trigger endpoints exactly once"
        )
    for row in rows:
        row["hearing"], row["date_basis"] = dates(row, args.raw)
        row["owner"] = owners.get(row["witness_key"])
    write(target / "listings.csv", rows)
    listings = {row["witness_key"]: row for row in rows}
    triggers = []
    decisions = []
    for owner, case in shortlist.items():
        cohort = [c for c in cuts if owner in {c["cut_owner_a"], c["cut_owner_b"]}]
        distinct = sorted(set((c["trigger_a"], c["trigger_b"]) for c in cohort))
        if len(cohort) != int(case["cut_rows"]) or len(distinct) != int(
            case["conflicting_pairs"]
        ):
            raise ValueError(f"Review population changed for {owner}")
        signed = reviewed[owner]
        if signed["triggers"] != [dict(first_key=a, second_key=b) for a, b in distinct]:
            raise ValueError(f"Changed trigger evidence for {owner}")
        for a, b in distinct:
            result = dict(owner=owner)
            for key, side in [(a, "first"), (b, "second")]:
                result[side + "_key"] = key
                for col in (
                    "hearing",
                    "date_basis",
                    "name",
                    "position",
                    "organization",
                ):
                    result[side + "_" + col] = listings[key][col]
            triggers.append(result)
        ids = db.execute(
            """select source_system,source_identifier from i where person_id=?
                          and source_system<>'ct_witness_appearance' order by 1,2""",
            [owner],
        ).fetchall()
        merged = db.execute(
            """select entity_id from events where related_entity_id=?
                             and event_kind='merged' order by 1""",
            [owner],
        ).fetchall()
        decisions.append(
            case
            | dict(
                held_cuts=len(cohort),
                roles=sum(r["owner"] == owner for r in rows),
                other_identifiers=json.dumps(ids),
                merged_from=json.dumps([r[0] for r in merged]),
                action=signed["decision"],
                explanation=signed["reason"],
                basis=",".join(sorted(set(c["review"] for c in cohort))),
            )
        )
    write(target / "trigger-review.csv", triggers)
    write(target / "owners.csv", decisions)
    manifest = {
        str(p): sha256(p.read_bytes()).hexdigest()
        for p in [*files.values(), args.prior, args.shortlist, decision_path]
    }
    (target / "inputs.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(
        len(cuts),
        "prior holds retained",
        len(decisions),
        "owners",
        len(triggers),
        "trigger pairs",
        len(pairs),
        "prior pairs",
        sum(r["overlap"] for r in pairs),
        "overlaps",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("linked", "ct", "raw", "shortlist", "prior", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    review(parser.parse_args())
