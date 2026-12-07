"""GOV-A / GOV-B acquisition helpers: agency fiscal code URNs and federal court label mapping.

Ports core deterministic normalization and disambiguation rules from GOV-A (`ga2_fiscal.py`:
REF-083 namespaced fiscal code URNs, Federal Hierarchy level disambiguation) and GOV-B
(`ga3_courts.py`: FJC seat-prefix-to-CourtListener ID derivation).
"""

from __future__ import annotations

import argparse
import collections
import csv
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

FISCAL_NAMESPACES: Mapping[str, str] = {
    "cgac": "urn:ref:cgac:",
    "frec": "urn:ref:frec:",
    "fpds-agency-code": "urn:ref:fpds-agency-code:",
    "omb-agency-code": "urn:ref:omb-agency:",
    "omb-agency-bureau-code": "urn:ref:omb-agency-bureau:",
    "treasury-agency-code": "urn:ref:treasury-agency:",
    "federal-hierarchy-org-id": "urn:ref:federal-hierarchy-org:",
    "usaspending-admin-org": "urn:ref:usaspending-admin-org:",
    "treasury-account-symbol-main": "urn:ref:tas-main:",
}

FISCAL_KINDS: Mapping[str, str] = {
    "fpds-agency-code": "identifier",
    "omb-agency-bureau-code": "identifier",
    "federal-hierarchy-org-id": "identifier",
    "cgac": "attribute",
    "frec": "attribute",
    "omb-agency-code": "attribute",
    "treasury-agency-code": "attribute",
}

FH_LEVEL_MAP: Mapping[str, str] = {
    "Department/Ind. Agency": "toptier",
    "Sub-Tier": "subtier",
}

# GOV-B GA3 Method B (`fjc-seat-prefix@v1`): explicit exceptions where FJC seat prefix != lowercased CourtListener ID.
SEAT_PREFIX_EXCEPTIONS: Mapping[str, str] = {
    "SCT": "scotus",
    "CLMS": "cc",
    "CUST": "cusc",
}
_SEAT_SUFFIX_RE = re.compile(r"^(.*?)([0-9]{4}|SR)$")


def fiscal_urn(namespace: str, value: str) -> str:
    """Format a REF-083 namespaced fiscal-code URN; never emit bare codes into mixed-family columns."""
    if namespace not in FISCAL_NAMESPACES:
        raise ValueError(f"Unknown fiscal namespace {namespace!r}")
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"Cannot build {namespace} URN from blank value")
    return FISCAL_NAMESPACES[namespace] + cleaned


def validate_no_bare_fiscal_values(rows: Iterable[Mapping[str, Any]], urn_columns: Sequence[str]) -> None:
    """Fail closed if any populated URN column holds a bare value outside `FISCAL_NAMESPACES`."""
    valid_prefixes = tuple(FISCAL_NAMESPACES.values())
    for row in rows:
        for col in urn_columns:
            value = row.get(col)
            if value and not str(value).startswith(valid_prefixes):
                raise ValueError(f"Bare non-URN fiscal value {value!r} in column {col!r}")


def disambiguate_fh_holder(
    hits: Sequence[Mapping[str, Any]],
    toptier_flag: str,
) -> tuple[Mapping[str, Any] | None, str]:
    """Attach a USAspending subtier row to a Federal Hierarchy record using the D5 level rule."""
    if not hits:
        return None, "unmatched"
    if len(hits) == 1:
        return hits[0], "exactSingle"
    want_level = "toptier" if str(toptier_flag).upper() == "TRUE" else "subtier"
    picked = [h for h in hits if FH_LEVEL_MAP.get(str(h.get("fhorgtype", ""))) == want_level]
    if len(picked) == 1:
        return picked[0], "levelDisambiguated"
    return None, f"ambiguous_{len(picked)}_of_{len(hits)}"


def extract_fjc_seat_prefix(seat_id: str) -> str | None:
    """Strip the trailing 4-digit or `SR` suffix from an FJC `seat_id_raw`."""
    match = _SEAT_SUFFIX_RE.match((seat_id or "").strip())
    return match.group(1) if match and match.group(1) else None


def seat_prefix_to_courtlistener_id(
    seat_prefix: str,
    federal_courtlistener_ids: Iterable[str],
) -> tuple[str | None, str]:
    """Apply `fjc-seat-prefix@v1` to derive a federal CourtListener court ID."""
    prefix = seat_prefix.strip()
    candidate = SEAT_PREFIX_EXCEPTIONS.get(prefix, prefix.lower())
    fed_set = set(federal_courtlistener_ids)
    if candidate in fed_set:
        note = "exception-table" if prefix in SEAT_PREFIX_EXCEPTIONS else "lowercase-prefix"
        return candidate, note
    return None, "not-a-federal-courtlistener-id"


def normalize_usaspending_agency_codes(
    agency_codes_csv: Path,
    fh_pages_dir: Path,
    output_dir: Path,
    *,
    release_label: str = "usaspending-agency-codes-2026-09-17",
) -> dict[str, int]:
    """Normalize USAspending `agency_codes.csv` against Federal Hierarchy JSON pages (GOV-A GA2)."""
    fh_records: list[dict[str, Any]] = []
    for page_path in sorted(fh_pages_dir.glob("fh-orgs-all-page-*.json")):
        payload = json.loads(page_path.read_text(encoding="utf-8"))
        for idx, rec in enumerate(payload.get("orglist", [])):
            rec_copy = dict(rec)
            rec_copy["_loc"] = f"{page_path.name}#orglist[{idx}]"
            fh_records.append(rec_copy)

    fh_by_code: dict[str, list[dict[str, Any]]] = collections.defaultdict(list)
    for rec in fh_records:
        if rec.get("agencycode"):
            fh_by_code[str(rec["agencycode"])].append(rec)

    with agency_codes_csv.open(encoding="utf-8-sig", newline="") as handle:
        usa_rows = list(csv.DictReader(handle))

    output_dir.mkdir(parents=True, exist_ok=True)
    normalized_rows: list[dict[str, Any]] = []
    proposed_ids: list[dict[str, Any]] = []
    proposed_attrs: list[dict[str, Any]] = []
    residue: list[dict[str, Any]] = []
    method = f"upstream-crosswalk@{release_label}"

    for line_no, r in enumerate(usa_rows, start=2):
        loc = f"{agency_codes_csv.name}#L{line_no}"
        cgac = r.get("CGAC AGENCY CODE", "").strip()
        frec = r.get("FREC", "").strip()
        subtier = r.get("SUBTIER CODE", "").strip()
        admin_org = r.get("ADMIN_ORG", "").strip()

        normalized_rows.append({
            "row_locator": loc,
            "cgac_urn": fiscal_urn("cgac", cgac) if cgac else "",
            "frec_urn": fiscal_urn("frec", frec) if frec else "",
            "fpds_agency_code_urn": fiscal_urn("fpds-agency-code", subtier) if subtier else "",
            "subtier_name": r.get("SUBTIER NAME", ""),
            "toptier_flag": r.get("TOPTIER_FLAG", ""),
            "is_frec": r.get("IS_FREC", ""),
            "frec_cgac_association": r.get("FREC CGAC ASSOCIATION", ""),
            "user_selectable": r.get("USER SELECTABLE ON USASPENDING.GOV", ""),
            "admin_org_urn_UNVERIFIED": fiscal_urn("usaspending-admin-org", f"{cgac}-{admin_org}") if admin_org else "",
            "comment_present": bool(r.get("COMMENT", "").strip()),
            "source_release": release_label,
        })

        if not subtier:
            residue.append({"source_release": release_label, "row_locator": loc, "code_urn": "", "reason": "no_subtier_code"})
            continue

        holder, rule = disambiguate_fh_holder(fh_by_code.get(subtier, ()), r.get("TOPTIER_FLAG", ""))
        if holder is None:
            residue.append({
                "source_release": release_label,
                "row_locator": loc,
                "code_urn": fiscal_urn("fpds-agency-code", subtier),
                "reason": rule,
            })
            continue

        holder_urn = fiscal_urn("federal-hierarchy-org-id", str(holder["fhorgid"]))
        prov = {
            "holder_urn": holder_urn,
            "holder_locator": holder["_loc"],
            "attach_rule": rule,
            "source_release": release_label,
            "row_locator": loc,
            "method": method,
            "evidence_grade": "E2-published-source",
            "judgement": "positive",
        }
        proposed_ids.append({
            "source_system": "usaspending-agency-codes",
            "source_identifier": subtier,
            "id_system": "fpds-agency-code",
            "id_kind": FISCAL_KINDS["fpds-agency-code"],
            "value_urn": fiscal_urn("fpds-agency-code", subtier),
            **prov,
        })
        if cgac:
            proposed_attrs.append({
                "source_system": "usaspending-agency-codes",
                "source_identifier": subtier,
                "attr_system": "cgac",
                "attr_kind": "attribute",
                "value_urn": fiscal_urn("cgac", cgac),
                **prov,
            })
        if frec and r.get("FREC CGAC ASSOCIATION", "").strip().upper() == "TRUE":
            proposed_attrs.append({
                "source_system": "usaspending-agency-codes",
                "source_identifier": subtier,
                "attr_system": "frec",
                "attr_kind": "attribute",
                "value_urn": fiscal_urn("frec", frec),
                **prov,
            })

    validate_no_bare_fiscal_values(normalized_rows, ("cgac_urn", "frec_urn", "fpds_agency_code_urn", "admin_org_urn_UNVERIFIED"))
    validate_no_bare_fiscal_values(proposed_ids, ("value_urn", "holder_urn"))
    validate_no_bare_fiscal_values(proposed_attrs, ("value_urn", "holder_urn"))

    def write_csv(filename: str, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        with (output_dir / filename).open("w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
            w.writeheader()
            w.writerows(rows)

    write_csv("usaspending_agency_codes_normalized.csv", normalized_rows)
    write_csv("proposed_identifiers.csv", proposed_ids)
    write_csv("proposed_attributes.csv", proposed_attrs)
    write_csv("fiscal_code_residue.csv", residue)
    return {
        "normalized": len(normalized_rows),
        "proposed_identifiers": len(proposed_ids),
        "proposed_attributes": len(proposed_attrs),
        "residue": len(residue),
    }


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for GOV-A/GOV-B acquisition utilities."""
    parser = argparse.ArgumentParser(description="GOV-A / GOV-B fiscal-code and government-body helpers.")
    sub = parser.add_subparsers(dest="command", required=True)

    nf = sub.add_parser("normalize-fiscal-codes", help="Normalize USAspending agency_codes.csv into REF-083 URNs")
    nf.add_argument("--agency-codes-csv", type=Path, required=True)
    nf.add_argument("--fh-pages-dir", type=Path, required=True)
    nf.add_argument("--output-dir", type=Path, required=True)
    nf.add_argument("--release-label", default="usaspending-agency-codes-2026-09-17")

    args = parser.parse_args(argv)
    counts = normalize_usaspending_agency_codes(
        args.agency_codes_csv,
        args.fh_pages_dir,
        args.output_dir,
        release_label=args.release_label,
    )
    print(json.dumps(counts, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
