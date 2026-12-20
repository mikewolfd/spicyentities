"""Review one Federal Audit Clearinghouse general CSV against existing organization identifiers.

The annual file is a submission cohort. Use the actual dates in each record.
Only public, most-recent reports enter the internal review. The FAC report ID
identifies the audit. No auditor, entity ID or judgement is issued here.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
from collections import Counter
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
from refspec.input_pin import read_verified_file_pin
from refspec.spicyentities.keys import EinKey, KeyErrorDiagnostic, UeiKey

from spicyentities.acquisitions.manifest import atomic_write_json

_FIELDS = ("report_id", "audit_year", "fac_accepted_date", "fy_start_date", "fy_end_date",
           "auditee_uei", "auditee_ein", "auditor_ein", "is_public", "resubmission_status",
           "resubmission_version", "is_multiple_eins", "is_additional_ueis", "is_secondary_auditors")
_SCHEMA = pa.schema([(name, pa.string()) for name in _FIELDS] +
                    [("source_record", pa.int64()), ("valid_identifiers", pa.bool_())])


def _reports(payload: bytes) -> tuple[pa.Table, dict]:
    reader = csv.DictReader(io.StringIO(payload.decode("utf-8-sig"), newline=""), strict=True)
    header = reader.fieldnames or []
    if len(set(header)) != len(header) or set(_FIELDS) - set(header):
        raise ValueError("Missing or duplicate FAC columns")
    counts, reports, keys = Counter(), [], set()
    for record, row in enumerate(reader, 2):
        if None in row or None in row.values():
            raise ValueError(f"Wrong FAC field count at record {record}")
        if row["is_public"] != "t":
            counts["nonpublic_or_unknown"] += 1
            continue
        if row["resubmission_status"] != "most_recent":
            counts["superseded_or_unknown"] += 1
            continue
        key = row["report_id"]
        if not key.strip() or key in keys:
            raise ValueError(f"Missing or duplicate current public report at record {record}")
        keys.add(key)
        allowed = {field: row[field] for field in _FIELDS}
        try:
            valid = (UeiKey.parse(row["auditee_uei"]).canonical_id == row["auditee_uei"]
                     and EinKey.parse(row["auditee_ein"]).canonical_id == row["auditee_ein"])
        except KeyErrorDiagnostic:
            valid = False
        reports.append({**allowed, "source_record": record, "valid_identifiers": valid})
    counts["current_public"] = len(reports)
    return pa.Table.from_pylist(reports, schema=_SCHEMA), dict(counts)


# UEI is the only candidate link. An EIN can flag contradictory evidence.
# Review forward from a dated catalog, without inferring historical validity.
_SCREEN = """
with valid as (
    select source_system, source_identifier, org_id from identifiers
    where entity_kind = 'organization' and source_system in ('sam', 'ein')
        and (valid_from is null or valid_from <= $as_of)
        and (valid_through is null or valid_through >= $as_of)
), owners as (
    select source_identifier, count(*) n, min(org_id) org_id
    from valid where source_system='sam' group by source_identifier
), taxes as (
    select org_id, count(distinct source_identifier) n, min(source_identifier) ein
    from valid where source_system='ein' group by org_id
), reports_by_uei as (
    select auditee_uei, count(distinct auditee_ein) n from reports group by auditee_uei
), screened as (
    select r.report_id, r.source_record, r.audit_year, r.fac_accepted_date,
        r.fy_start_date, r.fy_end_date, r.resubmission_version,
        r.is_secondary_auditors, r.auditee_ein = r.auditor_ein and r.auditee_ein <> '' as same_auditor_ein,
        u.org_id,
        case
          when not r.valid_identifiers then 'invalid_identifier'
          when (try_cast(r.fy_start_date as date) <= try_cast(r.fy_end_date as date)
             and try_cast(r.fy_end_date as date) <= try_cast(r.fac_accepted_date as date)
             and try_cast(r.fac_accepted_date as date) <= $as_of) is not true then 'date_review'
          when r.is_multiple_eins <> 'No' or r.is_additional_ueis <> 'No' then 'multiple_or_unknown'
          when b.n <> 1 then 'inconsistent_reported_ein'
          when u.n is null then 'uei_unmatched'
          when u.n <> 1 then 'uei_ambiguous'
          when (o.status = 'active' and o.audience = 'publishable') is not true then 'catalog_restricted'
          when t.n > 1 or t.ein <> r.auditee_ein then 'catalog_ein_conflict'
          else 'current_uei_match'
        end as outcome
    from reports r
    join reports_by_uei b on b.auditee_uei = r.auditee_uei
    left join owners u on u.source_identifier = r.auditee_uei
    left join organizations o on o.org_id = u.org_id
    left join taxes t on t.org_id = u.org_id
)
select * exclude(org_id), case when outcome = 'current_uei_match' then org_id end as candidate_org_id
from screened order by source_record
"""


def review(inputs: dict, out: Path) -> dict:
    from spicyentities.lobbying_profiles import _verified, release_bundle

    if out.resolve().is_relative_to(Path(__file__).resolve().parents[3]):
        raise ValueError("Keep FAC review evidence outside this repository")
    general = inputs["general"]
    reports, counts = _reports(read_verified_file_pin(
        Path(general["path"]), expected_byte_length=general["bytes"], expected_sha256="sha256:" + general["sha256"],
    ))
    tables, as_of = release_bundle(Path(inputs["catalog"]), inputs["lock"], inputs["release"])
    used = {key: tables[key] for key in ("in_identifiers", "in_organizations")}
    with duckdb.connect(config={"threads": "2", "memory_limit": "512MB"}) as con:
        con.register("reports", reports)
        for key, pin in used.items():
            con.execute(f"create view {key.removeprefix('in_')} as from read_parquet('{_verified(pin)}')")
        if not con.execute("select 1 from identifiers where source_system = 'sam' limit 1").fetchone():
            raise ValueError("The selected catalog has no SAM identifiers")
        result = con.execute(_SCREEN, {"as_of": date.fromisoformat(as_of)}).to_arrow_table()
        if result.num_rows != reports.num_rows:
            raise ValueError("FAC report coverage changed during the join")
        summary = {"audience": "internal_evidence_only", "inputs": inputs, "catalog_tables": used,
                   "as_of": as_of, "counts": counts, "outcomes": dict(Counter(result["outcome"].to_pylist())),
                   "same_auditor_ein": result["same_auditor_ein"].to_pylist().count(True)}
        out.mkdir(parents=True, exist_ok=False)
        con.from_arrow(result).write_parquet(str(out / "fac-review.parquet"))
    atomic_write_json(out / "summary.json", summary)
    return summary


def run_cli(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    summary = review(json.loads(args.inputs.read_text()), args.out)
    print(json.dumps({k: summary[k] for k in ("counts", "outcomes", "same_auditor_ein")}, indent=2))
    return 0
