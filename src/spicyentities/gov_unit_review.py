"""Review the geography and court evidence for ss-m9gv, without proposing or issuing entity IDs.

Read one externally pinned set of EAVS, RefSpec and CourtListener files. Report
which joins the files support, retain unresolved cases, and refuse disagreements.
Each opinion observation is a cluster. One docket may have several clusters.
"""

from __future__ import annotations

import argparse
import bz2
import csv
import io
import json
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
from refspec.input_pin import read_verified_file_pin

COUNTY_VIEW = "sha256:70b903178cdce1bb2bd82bfab8891dad524200899ffc86095f7e660613784b34"
GROUPS = {
    "S": "state", "SA": "state", "ST": "state",
    "TS": "territorial", "TA": "territorial", "TT": "territorial",
    "SAG": "attorney_general_reports", "TRS": "tribal", "TRA": "tribal",
    "F": "federal", "FS": "federal", "FD": "federal", "FB": "federal",
}


def _unique(rows, key):
    index = {}
    for row in rows:
        code = row[key]
        if not code or code in index:
            raise ValueError(f"Missing or duplicate {key}: {code!r}")
        index[code] = row
    return index


def _geography(states, before, after, bridge, towns, view, observations):
    # These are vintage-specific geography rosters. A row supplies no evidence of a legal government.
    if len({s["state_fips"] for s in states.values()}) != len(states):
        raise ValueError("Duplicate state FIPS")
    for roster in (before, after):
        for code, row in roster.items():
            state = states.get(row["State_Abbr"])
            if not state or not code[:2] == row["state_fips"] == state["state_fips"]:
                raise ValueError(f"Wrong state for county {code}")
    ct = {row["before"]: row["after"][:5] for row in view["ctTowns"]}
    if ct != {code: row["planning_region_fips"] for code, row in towns.items()}:
        raise ValueError("EAVS town assignment differs from RefSpec")
    counts = Counter((old[:5], new) for old, new in ct.items())
    # Use the sealed walk directly. A code absent from it can continue only when in both rosters.
    replacements = defaultdict(set)
    for row in view["currentSuccessors"]:
        replacements[row["original"]].add(row["successor"])
    expected = {(old, new) for old in before for new in replacements.get(old, {old})}
    seen = set()
    for row in bridge:
        old, new = pair = (row["county_fips_2020"], row["county_fips_2022"])
        if (pair in seen or pair not in expected or new not in after
                or before[old]["State_Abbr"] != row["State_Abbr"] or after[new]["State_Abbr"] != row["State_Abbr"]
                or counts.get(pair) != row["ct_town_count"]):
            raise ValueError(f"Unsupported county link {pair}")
        seen.add(pair)
    if seen != expected or {new for _, new in seen} != set(after):
        raise ValueError("Incomplete county links")

    outcomes = Counter()
    ids = set()
    for row in observations:
        if row["eavs_row_id"] is None or row["eavs_row_id"] in ids:
            raise ValueError(f"Missing or duplicate EAVS row ID {row['eavs_row_id']}")
        ids.add(row["eavs_row_id"])
        old, new, state = row["county_fips_2020"], row["county_fips_2022"], row["State_Abbr"]
        if (state not in states or (old is not None and before.get(old, {}).get("State_Abbr") != state)
                or (new is not None and (old, new) not in seen)):
            raise ValueError(f"Unverified EAVS geography for {row['eavs_row_id']}")
        if new is not None:
            outcomes["current_county"] += 1
        elif old is not None:
            outcomes["historical_only"] += 1
        else:
            outcomes["no_county/" + row["geo_resolution"]] += 1
    return {"states": len(states), "counties_2020_with_overrides": len(before),
            "counties_2022": len(after), "towns": len(towns), "county_links": len(seen),
            "eavs_rows": dict(outcomes)}


def _court_review(courts, observations, states):
    details, clusters, held_dates = {}, set(), []
    for row in observations:
        code, cluster = row["court_id"], row["cluster_id"]
        if cluster is None or cluster in clusters:
            raise ValueError(f"Missing or duplicate opinion cluster {cluster}")
        clusters.add(cluster)
        court = courts.get(code)
        jurisdiction = row["court_jurisdiction"]
        if (not court or jurisdiction not in GROUPS or court["jurisdiction"] != jurisdiction
                or court["full_name"] != row["court_name"]):
            raise ValueError(f"Unverified CourtListener record for cluster {cluster}")
        if GROUPS[jurisdiction] == "federal":
            continue
        state = row["State_Abbr"]
        if state is not None and state not in states:
            raise ValueError(f"Unrecognized reported state {state}")
        parent = court["parent_court_id"]
        detail = details.setdefault(code, {
            "group": GROUPS[jurisdiction], "name": court["full_name"], "jurisdiction": jurisdiction,
            "reported_state": state, "parent_court_id": parent or None,
            "parent_name": courts[parent]["full_name"] if parent else None,
            "start_date": court["start_date"] or None, "end_date": court["end_date"] or None,
            "in_use": court["in_use"], "clusters": 0,
        })
        if state != detail["reported_state"]:
            raise ValueError(f"Contradictory state assignments for {code}")
        detail["clusters"] += 1
        filed = date.fromisoformat(row["date_filed"])
        if ((court["start_date"] and filed < date.fromisoformat(court["start_date"]))
                or (court["end_date"] and filed > date.fromisoformat(court["end_date"]))):
            held_dates.append({"cluster_id": cluster, "court_id": code, "date_filed": filed.isoformat()})
    totals = Counter()
    for detail in details.values():
        totals[detail["group"]] += detail["clusters"]
    return {"all_clusters": len(clusters), "nonfederal_clusters": dict(totals),
            "nonfederal_courts_and_reports": details, "outside_court_dates": held_dates}


def review(pins: dict) -> dict:
    if pins["succession"]["sha256"] != COUNTY_VIEW:
        raise ValueError("Unreviewed RefSpec county view")

    def read(name):
        pin = pins[name]
        return read_verified_file_pin(Path(pin["path"]), expected_sha256=pin["sha256"],
                                      expected_byte_length=pin["bytes"])

    def rows(name, columns=None):
        parquet = pq.ParquetFile(io.BytesIO(read(name)))
        for batch in parquet.iter_batches(batch_size=4096, columns=columns):
            yield from batch.to_pylist()

    states = _unique(rows("dim_state"), "State_Abbr")
    geography = _geography(
        states, _unique(rows("dim_county_2020"), "county_fips_2020"),
        _unique(rows("dim_county_2022"), "county_fips_2022"), rows("bridge_county_2020_2022"),
        _unique(csv.DictReader(io.StringIO(read("towns").decode())), "legacy_cousub_fips"),
        json.loads(read("succession")),
        rows("eavs", ["eavs_row_id", "State_Abbr", "county_fips_2020", "county_fips_2022", "geo_resolution"]),
    )
    with bz2.open(io.BytesIO(read("courts")), "rt", newline="") as source:
        courts = _unique(csv.DictReader(source), "id")
    court_report = _court_review(
        courts, rows("opinions", ["court_id", "cluster_id", "State_Abbr", "court_jurisdiction",
                                  "court_name", "date_filed"]), states,
    )
    return {"audience": "internal_evidence_only", "inputs": pins, "geography": geography, "courts": court_report}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    print(json.dumps(review(json.loads(parser.parse_args().inputs.read_bytes())), indent=2, sort_keys=True))
