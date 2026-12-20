"""Dated SEC issuer spellings from selected history and pinned issuer captures.

Keep each former name with the current name from the very same SEC response.
The SEC reporting interval is not a date of legal succession.
"""

from collections import Counter
from pathlib import Path
import re

from spicyentities.history import legal, runner


def _roots(job):
    spec = job["issuer_submissions"]
    manifest = runner.read_pinned(Path(spec["path"]), spec["sha256"])
    if (manifest.get("format"), manifest.get("version")) != ("spicy-sec-edgar-captures", 1):
        raise ValueError("Expected SpicyRegs SEC captures")
    root = Path(job["pages"]["raw_root"]) / "objects/sha256"
    seen = set()
    for entry in manifest["sources"]:
        if entry["kind"] != "submissions" or entry["continuation"] is not None:
            continue
        cik = entry["cik"]
        sha = entry["sha256"].removeprefix("sha256:")
        if (not re.fullmatch("[0-9]{10}", cik) or cik in seen or not re.fullmatch("[0-9a-f]{64}", sha)
                or entry["url"] != f"https://data.sec.gov/submissions/CIK{cik}.json"):
            raise ValueError("Invalid or repeated SEC issuer capture")
        seen.add(cik)
        path = root / sha[:2] / sha
        if path.stat().st_size != entry["bytes"]:
            raise ValueError("Changed SEC submissions size")
        doc = runner.read_pinned(path, sha)
        if doc["cik"] != cik:
            raise ValueError("Wrong SEC issuer capture")
        yield dict(source="sec-edgar-submissions", path=path, sha256=sha, capture=entry["observed_at"],
                   original_url=entry["url"], version=entry["sha256"]), doc
    if not seen:
        raise ValueError("Missing SEC submissions root")


def check(job):
    if "organization_inputs" not in job:
        raise ValueError("Issuer captures require organization history")
    for source, doc in _roots(job):
        list(legal.submission_facts(source, Counter(), doc))


def prepare(con, job):
    """Expose name pairs only. The issuer check decides whether each can be searched."""
    con.execute("""
        CREATE TEMP TABLE sec_former_names AS
        SELECT DISTINCT n.source_id AS cik,n.value AS current_name,f.value AS former_name,
               f.valid_from,f.valid_through,coalesce(f.locator,n.locator) AS locator,n.source_sha256
        FROM legal n LEFT JOIN (
            FROM legal WHERE kind='former_name' AND date_basis='sec_former_name_from_to'
        ) f USING(source,source_system,source_id,source_sha256,scope,role)
        WHERE n.source='sec-edgar-submissions' AND n.source_system='sec' AND n.scope='operating'
          AND n.role='registrant' AND n.kind='name' AND n.locator='#/name'
    """)
    if "issuer_submissions" not in job:
        return
    for source, doc in _roots(job):
        facts = list(legal.submission_facts(source, Counter(), doc))
        if not facts:
            continue
        # A current name alone still matters when checking for competing owners.
        former = [f for f in facts if f["kind"] == "former_name"]
        for fact in former or [facts[0]]:
            con.execute("""
                INSERT INTO sec_former_names
                SELECT ?,?,?,?,?,?,? WHERE NOT EXISTS (
                    FROM sec_former_names WHERE source_sha256=? AND locator=?)
            """, [fact["source_id"], doc["name"], fact["value"] if former else None,
                  fact.get("valid_from"), fact.get("valid_through"), fact["locator"], fact["source_sha256"],
                  fact["source_sha256"], fact["locator"]])
