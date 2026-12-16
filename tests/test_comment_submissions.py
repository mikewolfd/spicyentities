"""A dated name must be traceable to its own complete, pinned SEC issuer root."""

from datetime import date
import hashlib
import json

import duckdb
import pytest

from spicyentities import comment_submissions as submissions
from spicyentities.history import runner


def capture(where, *, doc=None, **override):
    issuer = "0000123456"
    body = dict(cik=issuer, name="Example Incorporated", entityType="operating", addresses={},
                formerNames=[{"name": "Other Corp", "from": "2014-02-11T05:00:00.000Z", "to": "2024-02-14"}])
    raw = json.dumps({**body, **(doc or {})}).encode()
    sha = hashlib.sha256(raw).hexdigest()
    path = where / "objects/sha256" / sha[:2] / sha
    path.parent.mkdir(parents=True)
    path.write_bytes(raw)
    record = dict(cik=issuer, url=f"https://data.sec.gov/submissions/CIK{issuer}.json",
                  kind="submissions", continuation=None, observed_at="2026-12-01T00:00:00Z",
                  sha256="sha256:" + sha, bytes=len(raw))
    manifest = where / "captures.json"
    runner.commit_json(manifest, dict(format="spicy-sec-edgar-captures", version=1,
                                    sources=[dict(record, kind="companyfacts"), {**record, **override}]))
    return dict(issuer_submissions=dict(path=str(manifest), sha256=runner.digest(manifest)),
                pages=dict(raw_root=str(where)), organization_inputs={}), path


@pytest.mark.parametrize("former", [True, False])
def test_each_sec_root_keeps_its_own_dates_and_name(tmp_path, former):
    job, path = capture(tmp_path, doc={} if former else {"formerNames": []})
    submissions.check(job)
    with duckdb.connect() as db:
        db.execute("""
            CREATE TABLE legal AS SELECT 'sec-edgar-submissions' AS source,'sec' AS source_system,
                '0000999999' AS source_id,'operating' AS scope,'registrant' AS role,*
            FROM (VALUES ('name','Old Inc.','a','#/name',NULL,NULL,NULL),
                         ('name','New Inc.','b','#/name',NULL,NULL,NULL),
                         ('former_name','Earlier Corp','b','#/formerNames/0','sec_former_name_from_to',
                          DATE '2010-03-01',DATE '2012-02-02'))
            t(kind,value,source_sha256,locator,date_basis,valid_from,valid_through)
        """)
        submissions.prepare(db, job)
        assert db.execute("FROM sec_former_names ORDER BY cik,source_sha256").fetchall() == [
            ("0000123456", "Example Incorporated", "Other Corp" if former else None,
             date(2014, 2, 11) if former else None, date(2024, 2, 14) if former else None,
             "#/formerNames/0" if former else "#/name", path.name),
            ("0000999999", "Old Inc.", None, None, None, "#/name", "a"),
            ("0000999999", "New Inc.", "Earlier Corp", date(2010, 3, 1), date(2012, 2, 2), "#/formerNames/0", "b"),
        ]
    path.write_bytes(b"x" * path.stat().st_size)
    with pytest.raises(ValueError, match="Changed history file"):
        submissions.check(job)


@pytest.mark.parametrize("changes", [
    {"url": "https://data.sec.gov/submissions/CIK0000123400.json"},
    {"continuation": "older.json"}, {"sha256": "bogus"}, {"bytes": 0},
    {"doc": {"cik": "0000123400"}}, {"doc": {"formerNames": [{"name": "Old", "from": "2021-02-30"}]}},
])
def test_bad_or_incomplete_originals_refuse(tmp_path, changes):
    job, _ = capture(tmp_path, **changes)
    with pytest.raises(ValueError):
        submissions.check(job)
