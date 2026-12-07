"""P1 acquisition bundle builder: normalize pinned `unitedstates/congress-legislators` YAML.

Scalars are read with PyYAML `CBaseLoader` (falling back to `BaseLoader`) so every identifier
stays verbatim text without YAML integer/float coercion. No entity IDs are issued: rows are
keyed by `(source_system, source_identifier)`. Retired `bioguide_previous` links are held out
of the main judgement table because Bioguide has re-issued retired IDs to later members.
"""

from __future__ import annotations

import argparse
import json
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

NULL_TOKENS = frozenset({"~", "null", "Null", "NULL", ""})
SYSTEM_ALIASES: Mapping[str, str] = {"fec": "fec_candidate"}
IN_ENUM = frozenset({"bioguide", "fec_candidate"})

# RefSpec grammars where defined, else inferred shape checks.
GRAMMAR: Mapping[str, tuple[str, str]] = {
    "bioguide": (r"^[A-Z][0-9]{6}$", "refspec:bioguide-id"),
    "bioguide_previous": (r"^[A-Z][0-9]{6}$", "refspec:bioguide-id"),
    "fec_candidate": (r"^[HSP][0-9][A-Z0-9]{2}[0-9]{5}$", "refspec:fec-candidate-id"),
    "govtrack": (r"^[0-9]+$", "inferred"),
    "icpsr": (r"^[0-9]+$", "inferred"),
    "thomas": (r"^[0-9]{5}$", "inferred"),
    "lis": (r"^S[0-9]{3}$", "inferred"),
    "opensecrets": (r"^N[0-9]{8}$", "inferred"),
    "votesmart": (r"^[0-9]+$", "inferred"),
    "cspan": (r"^[0-9]+$", "inferred"),
    "maplight": (r"^[0-9]+$", "inferred"),
    "house_history": (r"^[0-9]+$", "inferred"),
    "house_history_alternate": (r"^[0-9]+$", "inferred"),
    "pictorial": (r"^[0-9]+$", "inferred"),
    "wikidata": (r"^Q[0-9]+$", "inferred"),
    "google_entity_id": (r"^kg:/[mg]/[0-9a-z_]+$", "inferred"),
    "wikipedia": (r"^\S(.*\S)?$", "inferred"),
    "ballotpedia": (r"^\S(.*\S)?$", "inferred"),
}

_YAML_LOADER = getattr(yaml, "CBaseLoader", yaml.BaseLoader)


def normalize_null(value: Any) -> Any:
    """Return None for YAML base-loader null spellings, else the value unchanged."""
    if value is None or (isinstance(value, str) and value in NULL_TOKENS):
        return None
    return value


def parse_legislator_yaml(
    text: str,
    *,
    filename: str,
    receipt: Mapping[str, Any],
    upstream_commit: str,
) -> dict[str, list[dict[str, Any]]]:
    """Parse one `legislators-*.yaml` text into people, identifiers, judgements, held, anomalies."""
    starts = [i + 1 for i, line in enumerate(text.split("\n")) if line.startswith("- id:")]
    records = yaml.load(text, Loader=_YAML_LOADER) or []
    if len(starts) != len(records):
        raise ValueError(f"{filename}: line locator count ({len(starts)}) != record count ({len(records)})")

    method = f"upstream-crosswalk@{upstream_commit}"
    prov = {
        "source_file": filename,
        "source_url": receipt["url"],
        "upstream_commit": upstream_commit,
        "file_sha256": receipt["sha256"],
        "fetched_at": receipt["fetched_at"],
    }

    people: list[dict[str, Any]] = []
    idents: list[dict[str, Any]] = []
    judgements: list[dict[str, Any]] = []
    held: list[dict[str, Any]] = []
    anomalies: list[dict[str, Any]] = []

    for line_no, record in zip(starts, records, strict=True):
        ids = record["id"]
        name = record.get("name") or {}
        bio = record.get("bio") or {}
        terms = record["terms"]
        hub = ids["bioguide"]
        locator = f"{filename}:{line_no}"

        for key, val in ids.items():
            system = SYSTEM_ALIASES.get(key, key)
            vals = val if isinstance(val, list) else [val]
            role = {
                "bioguide": "primary",
                "bioguide_previous": "previous",
                "house_history_alternate": "alternate",
            }.get(key, "member" if isinstance(val, list) else "single")

            for idx, item in enumerate(vals):
                if normalize_null(item) is None:
                    anomalies.append({
                        "kind": "null_id_value",
                        "locator": locator,
                        "bioguide": hub,
                        "detail": f"{key}={item!r}",
                    })
                    continue
                pattern, grammar_name = GRAMMAR[system]
                ok = re.fullmatch(pattern, item) is not None
                idents.append({
                    "entity_kind": "person",
                    "source_system": system,
                    "source_identifier": item,
                    "upstream_key": key,
                    "identifier_role": role,
                    "list_index": idx if isinstance(val, list) else None,
                    "list_len": len(vals) if isinstance(val, list) else None,
                    "is_primary": key == "bioguide",
                    "in_current_enum": system in IN_ENUM,
                    "grammar": grammar_name,
                    "grammar_pattern": pattern,
                    "grammar_ok": ok,
                    "hub_bioguide": hub,
                    "valid_from": None,
                    "valid_through": None,
                    "source_locator": locator,
                    **prov,
                })
                if key != "bioguide":
                    sink = held if key == "bioguide_previous" else judgements
                    (ls, li), (rs, ri) = sorted((("bioguide", hub), (system, item)))
                    sink.append({
                        "entity_kind": "person",
                        "left_source_system": ls,
                        "left_source_identifier": li,
                        "right_source_system": rs,
                        "right_source_identifier": ri,
                        "judgement": "positive",
                        "evidence_grade_label": "published-source",
                        "evidence_grade_proposed": "E4",
                        "method_version": method,
                        "actor": "worker:P1-acquire",
                        "audience": "publishable",
                        "upstream_key": key,
                        "rationale": (
                            f"unitedstates/congress-legislators@{upstream_commit[:12]} "
                            f"{locator} lists {key}={item} under id for bioguide {hub}"
                        ),
                        "hold_reason": (
                            "bioguide_previous: retired id, possibly re-issued to another member; needs owner decision"
                            if key == "bioguide_previous"
                            else None
                        ),
                        "source_locator": locator,
                        **prov,
                    })

        last = terms[-1]
        first_start = min(t["start"] for t in terms)
        party_aff = last.get("party_affiliations")
        people.append({
            "source_system": "bioguide",
            "source_identifier": hub,
            "entity_kind": "person",
            "name_first": normalize_null(name.get("first")),
            "name_middle": normalize_null(name.get("middle")),
            "name_last": normalize_null(name.get("last")),
            "name_suffix": normalize_null(name.get("suffix")),
            "name_nickname": normalize_null(name.get("nickname")),
            "name_official_full": normalize_null(name.get("official_full")),
            "other_names_json": json.dumps(record["other_names"]) if "other_names" in record else None,
            "birth_date": normalize_null(bio.get("birthday")),
            "death_date": None,
            "gender": normalize_null(bio.get("gender")),
            "is_current_file": filename == "legislators-current.yaml",
            "term_count": len(terms),
            "first_term_start": first_start,
            "latest_term_type": last.get("type"),
            "latest_term_start": last.get("start"),
            "latest_term_end": last.get("end"),
            "latest_term_state": last.get("state"),
            "latest_term_district": normalize_null(last.get("district")),
            "latest_term_class": normalize_null(last.get("class")),
            "latest_term_party": normalize_null(last.get("party")),
            "latest_term_caucus": normalize_null(last.get("caucus")),
            "latest_term_how": normalize_null(last.get("how")),
            "latest_term_end_type": normalize_null(last.get("end-type")),
            "latest_term_party_affiliations_json": json.dumps(party_aff) if party_aff else None,
            "any_party_affiliations": any("party_affiliations" in t for t in terms),
            "leadership_roles_count": len(record.get("leadership_roles", [])),
            "family_json": json.dumps(record["family"]) if "family" in record else None,
            "id_systems_present": len({SYSTEM_ALIASES.get(k, k) for k in ids}),
            "source_locator": locator,
            **prov,
        })

        if last.get("start") != max(t["start"] for t in terms):
            anomalies.append({"kind": "terms_not_chronological", "locator": locator, "bioguide": hub, "detail": ""})
        for term in terms:
            if normalize_null(term.get("party")) is None:
                anomalies.append({
                    "kind": "term_without_party",
                    "locator": locator,
                    "bioguide": hub,
                    "detail": f"{term['type']} {term['start']}..{term['end']} {term.get('state')}",
                })
        for other_name in record.get("other_names", []):
            diff = {
                k: v
                for k, v in other_name.items()
                if k not in ("start", "end") and normalize_null(v) != normalize_null(name.get(k))
            }
            if not diff:
                anomalies.append({
                    "kind": "other_name_identical_to_current",
                    "locator": locator,
                    "bioguide": hub,
                    "detail": json.dumps(other_name),
                })

    return {
        "people": people,
        "entity_identifiers": idents,
        "crosswalk_judgements": judgements,
        "crosswalk_judgements_held": held,
        "anomalies": anomalies,
    }


def build_p1_bundle(raw_dir: Path, output_dir: Path, receipts_path: Path) -> dict[str, int]:
    """Build all five P1 Parquet bundle tables from raw congress-legislators YAML files."""
    receipts_doc = json.loads(receipts_path.read_text(encoding="utf-8"))
    receipts = {r["file"]: r for r in receipts_doc["files"]}
    commit = receipts_doc["upstream_commit"]

    merged: dict[str, list[dict[str, Any]]] = {
        "people": [],
        "entity_identifiers": [],
        "crosswalk_judgements": [],
        "crosswalk_judgements_held": [],
        "anomalies": [],
    }
    for fname in ("legislators-current.yaml", "legislators-historical.yaml"):
        path = raw_dir / fname
        if not path.exists():
            continue
        parsed = parse_legislator_yaml(
            path.read_text(encoding="utf-8"),
            filename=fname,
            receipt=receipts[fname],
            upstream_commit=commit,
        )
        for key, rows in parsed.items():
            merged[key].extend(rows)

    output_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    for table_name, rows in merged.items():
        if rows:
            pq.write_table(pa.Table.from_pylist(rows), output_dir / f"{table_name}.parquet", compression="zstd")
        counts[table_name] = len(rows)
    return counts


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for building the P1 congress-legislators bundle."""
    parser = argparse.ArgumentParser(description="Build P1 congress-legislators candidate Parquet bundle.")
    parser.add_argument("--raw-dir", type=Path, required=True, help="Directory holding legislators-*.yaml")
    parser.add_argument("--output-dir", type=Path, required=True, help="Destination bundle directory")
    parser.add_argument("--receipts", type=Path, required=True, help="Path to P1 RECEIPTS.json")
    args = parser.parse_args(argv)
    counts = build_p1_bundle(args.raw_dir, args.output_dir, args.receipts)
    print(json.dumps(counts, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
