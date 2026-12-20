"""Compare the identities on a filer and a registration, independently of comment wording.

This produces review evidence. Only an explicit, pinned decision may add an ID.
A distinct filing is evidence against a particular match, never proof by itself
that the filer is absent from the catalog.
"""
from __future__ import annotations

import re
from collections import defaultdict
from pathlib import Path

import pyarrow as pa

from spicyentities.guards import FEC_FILER_KINDS
from spicyentities.history import runner

from spicyentities.names import normalize_name, registered_key

_ENDING = re.compile(r" (inc|corp|llc|llp|lp|pllc|ltd|limited|company|co|pc)$")
_AFFILIATE = frozenset(
    "foundation endowment auxiliary friends boosters booster scholarship alumni holdings "
    "fund trust guild guilds".split()
)
_ABBR = {
    "assn": "association", "assoc": "association", "ctr": "center", "coop": "cooperative",
    "intl": "international", "natl": "national", "inst": "institute", "fndn": "foundation",
    "fdn": "foundation", "fnd": "foundation", "svcs": "services", "svc": "service",
    "dept": "department", "hosp": "hospital", "dist": "district", "mt": "mount",
    "univ": "university", "sch": "school", "fndtn": "foundation", "aux": "auxiliary", "vol": "volunteer",
    "dev": "development", "mgmt": "management", "corp": "corporation", "rehab": "rehabilitation",
}


def _parts(text):
    name = normalize_name((text or "").replace("’", "").replace("'", ""))
    name = name.removeprefix("the ").removesuffix(" the").removesuffix(" nfp")
    name = registered_key(re.sub(r" a (?:nj |new jersey )?non ?profit (corporation|corp)$", "", name))
    name = re.sub(r" p c$", " pc", name)
    name = re.sub(r"\bco op\b", "coop", re.sub(r"\bass n\b", "assn", name))
    form = _ENDING.search(name)
    words = [_ABBR.get(w, w) for w in _ENDING.sub("", name).split() if w not in {"of", "the", "and"}]
    return words, form[1] if form else ""


def _street(text):
    return re.split(r"\b(?:suite|ste|unit|floor|fl|room|rm)\b", normalize_name(text))[0].strip()


def _acronym(short, long):
    if len(short) < 3 or short != long[:-1]:
        return False
    return "".join(word[0] for word in short) == long[-1]


def assess(row):
    """One assessment per candidate, with names from only this filer's own filings."""
    filing, form = _parts(row["spelling"])
    reg, legal = _parts(row["label"])
    a, b = "".join(filing), "".join(reg)
    if not a or not b:
        return "review", "missing_name"
    local = row["locality"] in ("same_zip", "same_city")
    exact = a == b
    incompatible = bool(form and legal and form != legal and {form, legal} != {"co", "company"})
    same_office = row.get("street_match", False)
    qualifying = row["status"] == "active" and row["audience"] == "publishable"
    if not qualifying or row["org_kind"] in FEC_FILER_KINDS:
        return "review", "restricted_or_political"
    government = row.get("structure") == "U.S. Government Entity"
    business = row.get("profit") == "For Profit Organization"
    added = set(filing) - set(reg)
    removed = set(reg) - set(filing)
    if not row["alternate"] and not row.get("trade_match"):
        if not exact and row.get("concurrent_filings"):
            return "separate", "overlapping_returns"
        if business and row["locality"] == "different_state" and incompatible:
            return "separate", "different_business"
        if not exact:
            municipal = {"city", "county", "town", "township", "village", "parish", "borough"}
            if (government and municipal.intersection(reg) and len(reg) <= 4
                    and not removed - municipal and added - municipal
                    and not same_office and not set(reg) & {"fire", "housing", "school", "library"}):
                return "separate", "government_and_charity"
            # Keep clipped registration names open. A final FOUN, for example,
            # may be the start of Foundation, not a different entity.
            clipped = a.startswith(b) and (len(row["label"]) in (29, 30, 39, 40, 59, 60)
                                             or (reg[-1] not in filing and not legal))
            if (added & _AFFILIATE and not removed & _AFFILIATE and not b.startswith(a)
                    and not clipped and "and auxiliary" not in normalize_name(row["spelling"])):
                return "separate", "distinct_affiliate"
            if business and (incompatible or len(added) >= 2) and not clipped:
                return "separate", "different_business"
            # The fuzzy search overweights a long shared geographic prefix.
            # Require distinct substantive words on BOTH sides of that prefix.
            if (government and not same_office and len(added) >= 2 and len(removed) >= 2 and len(a) >= 20
                    and len(b) >= 20 and not a.startswith(b) and not b.startswith(a)
                    and all(len(t) >= 4 for t in added | removed)
                    and not any(s.startswith(t[:4]) for s in added for t in removed)):
                return "separate", "different_local_names"
    if (row.get("other_numbers") or row.get("other_id")):
        return "review", "another_number"
    if row["org_kind"] != "sam_registrant" or not row.get("uei") or not row.get("registered"):
        return "review", "registration_unverified"
    if not local:
        return "review", "location_unconfirmed"
    if incompatible or row.get("profit") == "For Profit Organization":
        return "review", "legal_form"
    if government and not (exact and same_office and not row["alternate"]):
        return "review", "public_registration"
    if exact and (len(a) >= 9 or same_office):
        return "match", "reported_spelling" if row["alternate"] else "local_registered_name"
    if (_acronym(filing, reg) or _acronym(reg, filing)) and len(min(a, b, key=len)) >= 15:
        return "match", "expanded_initials"
    if (same_office and len(a) >= 18 and len(a) == len(b) and sum(x != y for x, y in zip(a, b)) == 1
            and a.isalpha() and b.isalpha() and len(filing) == len(reg)
            and all(x == y or min(len(x), len(y)) >= 5 for x, y in zip(filing, reg))
            and not (added | removed) & _AFFILIATE):
        return "match", "one_letter_with_address"
    if same_office and row.get("trade_match") and not (set(filing) ^ set(reg)) & _AFFILIATE:
        return "match", "registered_trade_name"
    # A long right-truncated word is different from another complete word
    # (for example, the addition of Foundation or a local chapter).
    if (same_office and len(filing) == len(reg) and len(filing) >= 3 and filing[:-1] == reg[:-1]
            and min(len(filing[-1]), len(reg[-1])) >= 4 and min(len(a), len(b)) >= 22
            and (filing[-1].startswith(reg[-1]) or reg[-1].startswith(filing[-1]))
            and not (set(filing) ^ set(reg)) & _AFFILIATE):
        return "match", "truncated_word"
    return "review", "similar_or_short_name"


def compare(con, snapshot):
    """Use the same private evidence before issuance and on normal refreshes."""
    con.read_parquet(str(snapshot), file_row_number=True).create_view("filer_snapshot")
    con.execute("""
        CREATE TEMP TABLE filer_checks AS
        WITH snapshot AS (
            SELECT uei,legal_business_name AS legal_name,dba_name,
                   entity_structure_desc AS structure,profit_structure_desc AS profit,
                   file_row_number AS registration_row
            FROM filer_snapshot SEMI JOIN filer_candidates USING(uei)
            QUALIFY row_number() OVER (PARTITION BY uei ORDER BY entity_eft_indicator NULLS FIRST,
                    registration_date DESC,file_row_number)=1
        ), addresses AS (
            SELECT DISTINCT source_id,region,left(postal_code,5) AS zip,address_line1
            FROM sam WHERE source='sam:entityData' AND role='mailing' AND kind='address'
        ), roster AS (
            SELECT source_id, address_line1 FROM irs WHERE scope='roster' AND kind='name'
              AND role='roster_organization' AND source_system='ein'
        ), owners AS (
            SELECT org_id, list(DISTINCT source_identifier ORDER BY source_identifier) AS numbers
            FROM identifiers WHERE source_system='ein' GROUP BY org_id
        )
        SELECT f.ein,f.owner,f.candidate,f.uei,f.label,f.spelling,f.alternate,f.locality,f.status,
               f.audience,f.org_kind,f.locator,f.source_sha256,f.roster,f.city,f.state,f.zip,
               f.start_on::VARCHAR AS start_on, f.end_on::VARCHAR AS end_on,
               f.filing->>'record' AS filing_record,f.filing->>'source_sha256' AS filing_sha,
               to_json(f.concurrent_filings) AS periods,
               len(f.other_numbers)>0 AS other_numbers,len(f.concurrent_filings)>0 AS concurrent_filings,
               coalesce(len(list_filter(o.numbers,n->n<>f.ein))>0,false) AS other_id,
               s.* EXCLUDE(uei), r.address_line1 AS street,a.address_line1 AS mailing,
               i.org_id IS NOT NULL AND s.legal_name IS NOT NULL
                  AND bridge_key(s.legal_name)=bridge_key(f.label) AS registered
        FROM filer_patterns f LEFT JOIN snapshot s USING(uei)
        LEFT JOIN identifiers i ON i.org_id=f.candidate AND i.source_system='sam'
            AND i.source_identifier=f.uei AND i.is_primary
        LEFT JOIN owners o ON o.org_id=f.candidate
        LEFT JOIN roster r ON r.source_id=f.ein
        LEFT JOIN addresses a ON a.source_id=f.uei AND a.region=f.roster_state AND a.zip=f.roster_zip
        WHERE f.candidate IS NOT NULL
    """)
    cur = con.execute("FROM filer_checks ORDER BY ein,candidate,mailing")
    fields = [k for k, *_ in cur.description]
    pairs = {}
    for record in cur.fetchall():
        row = dict(zip(fields, record))
        key = row["ein"], row["candidate"]
        street = _street(row["street"])
        match = bool(street and street == _street(row["mailing"]))
        if key in pairs and (not match or pairs[key]["street_match"]):
            continue
        row["street_match"] = match
        row["trade_match"] = _parts(row["spelling"])[0] == _parts(row["dba_name"])[0]
        row["assessment"], row["basis"] = assess(row)
        pairs[key] = row
    return pairs


def resolve(pairs):
    """Require one claimant and one compatible owner after excluding distinct names."""
    by_filer, by_org = defaultdict(list), defaultdict(set)
    for (ein, candidate), row in pairs.items():
        by_filer[ein].append(row)
        if row["assessment"] != "separate" and row.get("owner") in (None, candidate):
            by_org[candidate].add(ein)
    for ein, options in by_filer.items():
        pending = [o for o in options if o["assessment"] != "separate"]
        if not pending:
            yield ein, "new", None, "distinct_from_all_candidates"
        elif len(pending) > 1:
            yield ein, "held", None, "multiple_registrations"
        else:
            row = pending[0]
            if row["assessment"] != "match":
                yield ein, "held", None, row["basis"]
            elif len(by_org[row["candidate"]]) != 1:
                yield ein, "held", None, "multiple_filers"
            else:
                yield ein, "reuse", row["candidate"], row["basis"]


def evidence(pair):
    """Preserve specific locators and periods for the comparisons behind a decision."""
    fields = ("candidate", "label", "spelling", "alternate", "start_on", "end_on", "uei",
              "filing_record", "filing_sha", "city", "state", "zip", "locator", "source_sha256",
              "locality", "registration_row", "street_match", "structure", "profit",
              "periods", "assessment", "basis")
    return {key: pair[key] for key in fields}


def verify(pairs, packet):
    """Re-evaluate all approved decisions. Held rows never authorize a new link."""
    assessed = {ein: (kind, org) for ein, kind, org, _ in resolve(pairs)}
    checks = defaultdict(list)
    for (ein, _), pair in sorted(pairs.items()):
        checks[ein].append(evidence(pair))
    for row in packet["decisions"]:
        ein = row["ein"]
        expected = "reuse" if row["existing"] else "new"
        if (assessed.get(ein) != (expected, row["existing"]) or not row["comparisons"]
                or checks[ein] != row["comparisons"]):
            raise ValueError(f"Nonprofit comparison changed for {ein}")


def collect(con, out: Path, config, packet):
    """Refresh the private assessment for every lead, including new and held ones."""
    history = runner.read_pinned(Path(config["history"]), config["history_sha256"])
    files = runner.inputs(Path(config["inputs"]), history["inputs_sha256"])
    snapshot, = (f for f in files if f["group"] == "bridge" and f["source"] == "sam-entities")
    runner.verify_files([snapshot])
    if snapshot["sha256"] != packet["registration_sha256"]:
        raise ValueError("Registration snapshot changed since nonprofit review")
    pairs = compare(con, snapshot["path"])
    verify(pairs, packet)
    path = out / "nonprofit-comparisons.parquet"
    con.register("compared_filings", pa.Table.from_pylist([
        dict(ein=ein, **evidence(pair)) for (ein, _), pair in pairs.items()
    ]))
    con.execute("COPY (FROM compared_filings ORDER BY ein,candidate) TO ? (FORMAT parquet, COMPRESSION zstd)",
                [str(path)])
    path.chmod(0o600)
    return {"sha256": runner.digest(path), "comparisons": len(pairs),
            "registration_sha256": snapshot["sha256"]}
