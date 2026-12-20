"""Build and read the offline state, county geography and court evidence for ss-m9gv.

The sealed RefSpec walk supplies every successor pair. Statistical area changes
never transfer authority or identify a court with the area that it serves.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
import io
import json
from pathlib import Path
import re

import pyarrow.parquet as pq
from refspec.input_pin import read_verified_file_pin

from spicyentities.bundles import Pins, pinned_once
from spicyentities.gov_unit_review import COUNTY_VIEW, review

PIN = "gov-unit-sources"
FORMAT = "gov-unit-sources@1"
STATE = "census_state_fips"
COUNTY = "census_county_fips"
COURT = "courtlistener_state_court"
# The paths are relocatable. These are the SHA-256 and byte-size pairs of the
# reviewed original and companion files, independent of paths or JSON formatting.
REVIEWED_INPUTS = "28af855c9ce9fbdbdd3d6922f3f76fa146aa2bf024b2d25d0a15a56042b308ec"


@dataclass(frozen=True)
class UnitEvidence:
    units: tuple[dict, ...]
    codes: tuple[dict, ...]
    events: tuple[dict, ...]
    holds: tuple[dict, ...]


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _verified(path, pin):
    return read_verified_file_pin(path, expected_sha256=pin["sha256"], expected_byte_length=pin["bytes"])


def _check_sources(sources):
    if sha256(_json(sources).encode()).hexdigest() != REVIEWED_INPUTS:
        raise ValueError("Unreviewed government source generation")


def make_packet(inputs: dict, originals: Path) -> bytes:
    """Verify the original pins and both EAVS comparisons before packing the reviewed subset."""
    sources = {key: {"bytes": pin["bytes"], "sha256": pin["sha256"]} for key, pin in inputs.items()}
    _check_sources(sources)
    checked = review(inputs)

    def read(key):
        return _verified(Path(inputs[key]["path"]), inputs[key])

    def dimension(key):
        return pq.ParquetFile(io.BytesIO(read(key))).read().to_pylist()

    succession = json.loads(read("succession"))
    notices = {name: _verified(originals / name, ref).decode().splitlines()
               for name, ref in succession["sources"].items() if name.startswith("county-changes.")}
    before = {r["county_fips_2020"]: r["county_name"] for r in dimension("dim_county_2020")}
    historical = {}
    for event in succession["events"]:
        fips = event["original"]
        if fips in historical:
            continue
        if fips in before:
            historical[fips] = {"name": before[fips], "source": "dim_county_2020"}
            continue
        # The 2020 companion omits earlier retirements. Reopen the precise
        # Census deletion heading cited by RefSpec, including its original code.
        ref = event["sources"][0]
        line = notices[ref["file"]][ref["lines"][0] - 1]
        heading = re.match(r"<li>([^,]+), [^(]+\((\d{2})-(\d{3})\)", line)
        if not heading or heading[2] + heading[3] != fips:
            raise ValueError(f"Missing Census heading for retired FIPS {fips}")
        historical[fips] = {"name": heading[1], "source": "succession", "record": ref}

    packet = {
        "format": FORMAT, "inputs": sources, "states": dimension("dim_state"),
        "counties": dimension("dim_county_2022"), "historical": historical,
        "succession": succession, "courts": checked["courts"],
        "geography": checked["geography"],
    }
    return (_json(packet) + "\n").encode()


def _court_parents(states):
    # Use full publisher jurisdiction names. "Delaware County" in a Pennsylvania
    # court's comma-delimited location must not identify the state of Delaware.
    names = {r["state_full"].casefold().removeprefix("u.s. "): r["State_Abbr"] for r in states}
    lookup = re.compile(r"\b(" + "|".join(map(re.escape, sorted(names, key=len, reverse=True))) + r")\b")

    def resolve(code, court):
        labels = (court["name"], court["parent_name"] or "")
        hits = {names[word] for label in labels for word in lookup.findall(label.split(",")[0].casefold())}
        if len(hits) != 1 or (court["reported_state"] and court["reported_state"] not in hits):
            raise ValueError(f"Contradictory or missing court jurisdiction for {code}")
        return hits.pop()

    return resolve


def _day(value):
    return date.fromisoformat(value) if value else None


def _utc(value):
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        raise ValueError("Missing observation time zone")
    return stamp.astimezone(UTC)


def _read(packet, digest, observed):
    if packet["format"] != FORMAT:
        raise ValueError("Unknown government source packet")
    inputs = packet["inputs"]
    _check_sources(inputs)
    view = packet["succession"]
    if "sha256:" + sha256((_json(view) + "\n").encode()).hexdigest() != COUNTY_VIEW:
        raise ValueError("Unsealed county successor view")
    units, codes, events, holds = [], [], [], []
    states = {r["State_Abbr"]: r for r in packet["states"]}

    def evidence(source, key, *, start=None, end=None, **detail):
        locator = {"source": source, "key": key, "sha256": inputs[source]["sha256"], **detail}
        return dict(valid_from=start, valid_through=end, recorded_at=observed,
                    source_sha256=digest, evidence_locator=_json(locator))

    def unit(anchor, kind, name, fips, proof, *, labels=(), code_system=None, initial=None):
        parent = None if anchor[0] == STATE else (STATE, fips)
        units.append(dict(anchor=anchor, unit_kind=kind, canonical_name=name, parent=parent,
                          labels=labels, state_fips=fips, **proof))
        codes.append(dict(anchor=anchor, source_system=code_system or anchor[0],
                          source_identifier=anchor[1], **(initial or proof)))

    for abbr, row in states.items():
        fips = row["state_fips"]
        kind = "territory" if row["is_territory"] else "district" if abbr == "DC" else "state"
        unit((STATE, fips), kind, row["state_full"], fips, evidence("dim_state", fips), labels=(abbr,))

    starts, ends, renamed = {}, {}, {}
    for event in view["events"]:
        old, kind, day = event["original"], event["kind"], _day(event["effective_on"])
        # 02201 retires with the first split. A later branch arrives on June 1.
        last = day - timedelta(days=1)
        ends[old] = min(ends.get(old, last), last)
        for new in event["results"]:
            if kind == "rename":
                renamed[new] = old
            # An annexation enlarges the existing Ketchikan Gateway Borough.
            # Neither annexation nor a city merging into a county creates it.
            if kind != "merge" and new != "02130":
                starts[new] = day
            locator = {"source": "succession", "sha256": COUNTY_VIEW, "original": old,
                       "result": new, "date_basis": event["date_basis"], "sources": event["sources"]}
            events.append(dict(anchor=(COUNTY, old), successor=(COUNTY, old if kind == "rename" else new),
                               event_kind=kind, effective_on=day, recorded_at=_utc(event["recorded_at"]),
                               evidence_locator=_json(locator), source_sha256=digest))
    # Partial transfers and exchanges keep both endpoints. Only creation from
    # parts gives a new start date, without retiring the contributing counties.
    for adjustment in view["adjustments"]:
        if adjustment["kind"] == "creationFromParts":
            for fips in adjustment["results"]:
                starts[fips] = _day(adjustment["effective_on"])

    def historical_proof(code):
        old = packet["historical"][code]
        return evidence(old["source"], code, end=ends[code], succession=COUNTY_VIEW,
                        **({"record": old["record"]} if "record" in old else {}))

    for row in packet["counties"]:
        code = row["county_fips_2022"]
        old = renamed.get(code)
        kind = "planning_region" if row["is_ct_planning_region"] else "county"
        proof = evidence("dim_county_2022", code, start=starts.get(code),
                         **({"succession": COUNTY_VIEW} if code in starts else {}))
        if old:
            # One permanent owner with two non-overlapping code intervals.
            anchor = (COUNTY, old)
            unit(anchor, kind, row["county_name"], code[:2], {**proof, "valid_from": None},
                 labels=(packet["historical"][old]["name"],), initial=historical_proof(old))
            codes.append(dict(anchor=anchor, source_system=COUNTY, source_identifier=code, **proof))
        else:
            unit((COUNTY, code), kind, row["county_name"], code[:2], proof)
    for code, row in packet["historical"].items():
        if code not in renamed.values():
            unit((COUNTY, code), "county", row["name"], code[:2], historical_proof(code))

    resolve = _court_parents(states.values())
    court_report = packet["courts"]
    for key, row in court_report["nonfederal_courts_and_reports"].items():
        group = row["group"]
        if group not in ("state", "territorial"):
            holds.append({"reason": group, "court_id": key, "clusters": row["clusters"]})
            continue
        state = states[resolve(key, row)]
        if state["is_territory"] != (group == "territorial"):
            raise ValueError(f"Court type disagrees with jurisdiction for {key}")
        proof = evidence("courts", key, start=_day(row["start_date"]), end=_day(row["end_date"]),
                         parent_court_id=row["parent_court_id"], jurisdiction=row["jurisdiction"])
        unit((COURT, key), group + "_court", row["name"], state["state_fips"], proof,
             code_system="courtlistener_court")
    holds.extend(dict(reason="outside_court_dates", **row) for row in court_report["outside_court_dates"])
    return UnitEvidence(tuple(units), tuple(codes), tuple(events), tuple(holds))


@pinned_once
def load_units(pins: Pins) -> UnitEvidence:
    """Read one verified generation. The ledger owner assigns entity IDs separately."""
    pin = pins[PIN]
    return _read(json.loads(pins.bytes(PIN)), pin.sha256, _utc(pin.fetched_at))


def run_cli(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--originals", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    body = make_packet(json.loads(args.inputs.read_bytes()), args.originals)
    # Validate the sealed walk and the parent mapping before installing any bytes.
    digest = sha256(body).hexdigest()
    _read(json.loads(body), digest, datetime.now(UTC))
    with args.output.open("xb") as file:
        file.write(body)
    print(digest)
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
