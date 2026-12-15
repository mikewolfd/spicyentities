from collections import Counter
import gzip
import hashlib
from io import BytesIO
from zipfile import ZipFile

import pytest

from spicyentities.history import retained_registry as registry
from spicyentities.history import runner


def test_both_digests_and_scope_are_required(tmp_path):
    data = b'{"results":[]}'
    encoded = gzip.compress(data)
    sha = hashlib.sha256(data).hexdigest()
    key = f"objects/sha256/{sha[:2]}/{sha}.gz"
    path = tmp_path / key
    path.parent.mkdir(parents=True)
    path.write_bytes(encoded)
    item = dict(
        sha256=hashlib.sha256(encoded).hexdigest(),
        source_sha256=sha,
        encoding="gzip",
        collection=registry.USA,
        status="verified",
        object=key,
        bytes=len(encoded),
    )
    assert registry._original(tmp_path, item) == data
    for field, value in (
        ("status", "refused-source"),
        ("collection", "family:usaspending-awards"),
        ("object", "../x"),
    ):
        with pytest.raises(ValueError, match="scope"):
            registry._original(tmp_path, {**item, field: value})
    with pytest.raises(ValueError, match="stored"):
        registry._original(tmp_path, dict(item, sha256="0" * 64))
    other = gzip.compress(b"different")
    path.write_bytes(other)
    with pytest.raises(ValueError, match="decoded"):
        registry._original(tmp_path, dict(item, bytes=len(other), sha256=hashlib.sha256(other).hexdigest()))


def test_master_field_allowlist_and_office_mask(tmp_path):
    buf = BytesIO()
    with ZipFile(buf, "w") as z:
        z.writestr(
            "cm.txt",
            "C12345678|New PAC|Private|12 Main St|APT 1|Town|VA|12345||||||Other|Person\n"
            "C12345679|Past PAC|Private|PO BOX 123||Town|VA|12345||||||Other|Person\n",
        )
    rows = list(registry._master(buf.getvalue()))
    assert "Private" not in repr(rows) and "Other" not in repr(rows) and "Person" not in repr(rows)
    with runner.connect(tmp_path) as con:
        registry._stage(
            con,
            "masters",
            "sha pos committee_id name street1 street2 town state zip",
            (("a" * 64, str(pos), *v) for pos, *v in rows),
        )
        con.execute("CREATE TABLE fec_base AS SELECT committee_id,name,state FROM masters")
        con.execute("""CREATE TABLE selected_civic AS SELECT 'fec_committee' AS source_system,
            committee_id AS source_id,'Original PAC' AS name, street1 AS address_line1,street2 AS address_line2,
            town AS city,state AS region,zip AS postal_code,NULL::VARCHAR AS country FROM masters""")
        sql = registry._compare_fec(con, Counter(master_rows=2))
        assert con.execute(f"SELECT locator,address_line1,city FROM ({sql}) ORDER BY locator").fetchall() == [
            ("cm.txt#line=1", None, None),
            ("cm.txt#line=2", "PO BOX 123", "Town"),
        ]
    with ZipFile(buf, "a") as z:
        z.writestr("other.txt", "bad")
    with pytest.raises(ValueError, match="only"):
        list(registry._master(buf.getvalue()))


def test_old_recipient_requires_the_same_admitted_child_profile(tmp_path):
    with runner.connect(tmp_path) as con:
        con.execute("""CREATE TABLE pages AS SELECT 'sha' AS sha,* FROM (VALUES
            ('0','a-C','X','Current','C'),('1','a-C','X','Earlier','C'),
            ('2','b-C','X','Wrong profile','C'),('3','a-C','Y','Wrong UEI','C'),
            ('4','a-C','X','Parent','P'),('5','c-C','Z','Uncleared','C'))
            v(pos,rid,uei,name,lvl)""")
        con.execute("CREATE TABLE cleared AS SELECT 'a-C' AS rid,'X' AS uei")
        con.execute("CREATE TABLE recipient_base AS SELECT rid,uei,name,lvl FROM pages WHERE pos='0'")
        stats = Counter()
        sql = registry._compare_pages(con, stats)
        assert con.execute(f"SELECT value,locator FROM ({sql})").fetchall() == [("Earlier", "results[1]")]
        assert stats["different_recipient_tuples"] == 5
        assert stats["profile_held_tuples"] == 4
        assert stats["admitted_recipient_tuples"] == 1
