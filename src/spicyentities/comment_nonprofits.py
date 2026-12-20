"""Reconcile reviewed nonprofit filers with the local release.

A pin authorizes a specific set of decisions. Rebuilds recheck the incumbent,
roster, own return, competing labels and holds. They never extend that approval
to another number or use a grant report to identify a filer.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import pyarrow as pa

from spicyentities.bundles import Pins, pinned_once
from spicyentities.history import runner
from spicyentities.nonprofit_review import bridge_key

SOURCE = "comment-nonprofits"
LEADS = "comment-filer-leads"
ELECTION = "election-nonprofits"
FILERS = "approved-filers"
VERSION = "comment-nonprofits@1"


def _name(value):
    return re.sub(r" (inc|incorporated)$", "", bridge_key(value).removeprefix("the "))


def _same_name(left, right, *, held):
    # Joined words can document a hold. Approval still requires the
    # original name key, including word boundaries.
    a, b = _name(left), _name(right)
    return a == b or (held and a.replace(" ", "") == b.replace(" ", ""))


def validate(packet):
    """Require the roster spelling and a dated, locatable return of the same filer."""
    if packet["version"] != VERSION or not packet["decisions"] or not packet["scope_sha256"]:
        raise ValueError("Missing or unsupported nonprofit review")
    seen = set()
    confirmed = packet.get("confirmed", [])
    if any(not row.get("existing") or row.get("anchor") or row.get("reason") for row in confirmed):
        raise ValueError("An existing filer confirmation cannot issue an ID")
    held = {r["ein"] for r in packet["held"]}
    for row in packet["held"] + packet["decisions"] + confirmed:
        ein, roster = row["ein"], row["roster"]
        if (ein in seen or not re.fullmatch(r"[0-9]{9}", ein) or roster["ein"] != ein
                or row["target"] != "nonprofit:" + ein or roster["status"] not in ("01", "02")
                or not roster["locator"] or not roster["source_sha256"] or not _name(roster["name"])):
            raise ValueError("Invalid or duplicate nonprofit roster decision")
        seen.add(ein)
        if not row["returns"] or any(
            r["ein"] != ein or not _same_name(r["name"], roster["name"], held=ein in held)
            or not r["period_begin"] or not r["period_end"] or r["period_begin"] > r["period_end"]
            or not all(r[k] for k in ("source_sha256", "record", "member_sha256", "archive_sha256"))
            for r in row["returns"]
        ):
            raise ValueError("Missing dated nonprofit filing evidence")
    if any(not row.get("reason") or row.get("anchor") for row in packet["held"]):
        raise ValueError("A held nonprofit cannot acquire an anchor")
    for row in packet["decisions"]:
        reg, roster = row["registration"], row["roster"]
        kind = "alias" if row["existing"] else "canonical"
        name = " ".join(roster["name"].split())
        # An identical incumbent label needs no additional alias.
        duplicate = reg and row["existing"] and reg.get("canonical_name") == reg["name"] == name
        expected = [] if duplicate else [[kind, name, None, None]]
        if row["uei"] or row["internal"] or row["labels"] != expected:
            raise ValueError("Expected only the reviewed nonprofit name")
        if row["existing"]:
            if (not reg or row["anchor"] != ["sam", reg["uei"]] or reg["org_id"] != row["existing"]
                    or not reg["match_basis"] or not reg["source_sha256"] or not reg["recheck_on_refresh"]):
                raise ValueError("Missing incumbent registration evidence")
        elif reg or row["anchor"] != ["ein", row["ein"]]:
            raise ValueError("Unapproved nonprofit anchor")
    return packet


@pinned_once
def lead_review(pins: Pins):
    packet = validate(json.loads(pins.bytes(LEADS)))
    if not packet["registration_sha256"] or not all(row["comparisons"] for row in packet["decisions"]):
        raise ValueError("Missing reviewed filer comparisons")
    return packet


@pinned_once
def review(pins: Pins):
    initial = validate(json.loads(pins.bytes(SOURCE)))
    leads = lead_review(pins)
    election = validate(json.loads(pins.bytes(ELECTION)))
    # The same filer can appear in multiple research scopes. Its prior
    # adjudication stays authoritative and contributes exactly one claim.
    by_ein = {r["ein"]: r for r in initial["decisions"] + leads["decisions"]}
    for row in election["already_reviewed"]:
        previous = by_ein.get(row["ein"])
        if (not previous or previous["anchor"] != ["ein", row["ein"]]
                or previous["roster"]["locator"] != row["roster"]["locator"]):
            raise ValueError("Previously approved nonprofit changed")
    filers = validate(json.loads(pins.bytes(FILERS)))
    cohorts = ((SOURCE, initial), (LEADS, leads), (ELECTION, election), (FILERS, filers))
    return validate({
        **initial,
        "decisions": [{**r, "review_source": source} for source, packet in cohorts for r in packet["decisions"]],
        "held": [r for _, packet in cohorts for r in packet["held"]],
        "confirmed": leads["confirmed"],
    })


def reconcile(con, packet, *, landed: bool):
    """Check the same decisions before issuance and against each rebuilt catalog.

    The tax evidence already checks for rival numbers, grant conflicts, roster
    status, identifier tenure and review holds. Bind a decision to the actual
    return and its period, not another filing with the same name.
    """
    records = []
    confirmed = packet.get("confirmed", [])
    owned = {row["ein"] for row in confirmed}
    for row in validate(packet)["decisions"] + packet["held"] + confirmed:
        reg = row.get("registration") or {}
        filing = row.get("filer_resolution") or {}
        for r in row["returns"]:
            records.append(dict(ein=row["ein"], confirmed=row["ein"] in owned, name=row["roster"]["name"], roster=row["roster"]["locator"],
                                existing=row.get("existing") or filing.get("org_id"),
                                fec=filing["primary"][1] if filing else None, uei=reg.get("uei"), legal=reg.get("name"),
                                registration_sha=reg.get("source_sha256"), reason=row.get("reason"),
                                sha=r["source_sha256"], record=r["record"], spelling=r["name"],
                                start_on=r["period_begin"], end_on=r["period_end"]))
    con.register("reviewed_returns", pa.Table.from_pylist(records))
    con.execute("""
        CREATE TEMP TABLE nonprofit_decisions AS
        WITH scope AS (
            SELECT DISTINCT ein,confirmed,name,roster,existing::VARCHAR AS existing,uei::VARCHAR AS uei,
                   fec::VARCHAR AS fec,legal::VARCHAR AS legal,registration_sha::VARCHAR AS registration_sha,
                   reason::VARCHAR AS reason FROM reviewed_returns
        ), evidence AS (
            SELECT r.ein, count(*) AS filings, min(e.org_id) AS first_id, max(e.org_id) AS last_id,
                   bool_and(e.tier IS NOT DISTINCT FROM 'catalog' AND e.org_id IS NOT NULL) AS linked,
                   bool_and(e.tier IS NOT DISTINCT FROM 'corroborated' AND e.org_id IS NULL) AS unlinked
            FROM reviewed_returns r LEFT JOIN tax_evidence e
              ON e.system='ein' AND e.role='filer' AND e.source_id=r.ein AND e.name=r.spelling
              AND e.start_on=r.start_on::DATE AND e.end_on=r.end_on::DATE
              AND (e.locator->>'source_sha256')=r.sha AND (e.locator->>'record')=r.record
              AND (e.locator->>'roster')=r.roster
            GROUP BY r.ein
        ), active AS (
            SELECT DISTINCT s.ein,i.org_id FROM scope s JOIN identifiers i
              ON i.source_system='sam' AND i.source_identifier=s.uei AND i.is_primary
            JOIN organizations o ON o.org_id=i.org_id AND o.status='active' AND o.audience='publishable'
            JOIN sam a ON a.source_id=s.uei AND a.source_sha256=s.registration_sha
              AND a.source_system='sam' AND a.kind='name' AND a.role='legal'
              AND bridge_key(a.value)=bridge_key(s.legal)
            WHERE NOT EXISTS (SELECT 1 FROM identifiers other WHERE other.org_id=i.org_id
                              AND other.source_system='ein' AND other.source_identifier<>s.ein)
            UNION
            SELECT s.ein,i.org_id FROM scope s JOIN identifiers i
              ON i.source_system='fec_committee' AND i.source_identifier=s.fec AND i.is_primary
            JOIN organizations o ON o.org_id=i.org_id AND o.status='active' AND o.audience='publishable'
            WHERE NOT EXISTS (SELECT 1 FROM identifiers other WHERE other.org_id=i.org_id
                              AND other.source_system='ein' AND other.source_identifier<>s.ein)
        ), owners AS (
            SELECT source_identifier AS ein,min(org_id) AS org_id,count(*) AS n
            FROM identifiers WHERE source_system='ein' GROUP BY 1
        )
        SELECT s.ein,s.name,CASE WHEN s.reason IS NOT NULL THEN 'held'
                    WHEN s.confirmed THEN 'confirmed'
                    WHEN s.existing IS NOT NULL THEN 'reuse' ELSE 'new' END AS decision,
               coalesce(i.org_id,s.existing) AS org_id,s.uei,e.filings,s.reason,
               CASE WHEN s.reason IS NOT NULL THEN i.org_id IS NULL
                    WHEN s.confirmed THEN i.n=1 AND s.existing=i.org_id AND
                         (CASE WHEN ? THEN e.linked AND e.first_id=i.org_id AND e.last_id=i.org_id
                               ELSE e.linked OR e.unlinked END)
                    WHEN s.existing IS NOT NULL AND a.org_id IS DISTINCT FROM s.existing THEN false
                    WHEN ? THEN i.n=1 AND e.linked AND e.first_id=i.org_id AND e.last_id=i.org_id
                        AND (s.existing IS NULL OR s.existing=i.org_id)
                    ELSE i.org_id IS NULL AND e.unlinked END AS verified
        FROM scope s JOIN evidence e USING(ein) LEFT JOIN active a USING(ein) LEFT JOIN owners i USING(ein)
        """, [landed, landed])
    failed = con.execute("SELECT ein FROM nonprofit_decisions WHERE verified IS NOT TRUE ORDER BY ein").fetchall()
    if failed:
        raise ValueError(f"Nonprofit evidence or owner changed for {len(failed)} filers including {failed[:3]}")
    return dict(con.execute("SELECT decision,count(*) FROM nonprofit_decisions GROUP BY 1").fetchall())


def collect(con, references: dict, out: Path, pins: Pins):
    """Retain a private disposition for each approved or held filer."""
    con.read_parquet(references["tax_evidence"]["path"]).create_view("tax_evidence")
    counts = reconcile(con, review(pins), landed=True)
    path = out / "nonprofit-decisions.parquet"
    con.execute("COPY (FROM nonprofit_decisions ORDER BY ein) TO ? (FORMAT parquet)", [str(path)])
    path.chmod(0o600)
    return {"counts": counts, "review_sha256": pins[SOURCE].sha256,
            "lead_review_sha256": pins[LEADS].sha256, "election_review_sha256": pins[ELECTION].sha256,
            "filer_review_sha256": pins[FILERS].sha256, "sha256": runner.digest(path)}
