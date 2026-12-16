"""Only named parties from the actual source record can enter the private lookup."""

from pathlib import Path
import json

import duckdb
import pytest

from spicyentities import comment_recovery as recovery
from spicyentities.history.runner import digest


def test_reported_names_keep_the_source_namespace_and_date():
    with duckdb.connect() as c:
        c.execute("""
            CREATE TABLE observed AS SELECT 'sam' source_system, '123456789' source_id,
              'Registered company' AS "value", 'usaspending:recipient-profile' "source",
              'alternate' AS "role", DATE '2020-04-01' observed_on, 'line=5' locator,
              'digest' source_sha256, 'profile-id' record_id, 'name' AS kind,
              'recipient_profile' AS "scope", 'capture' AS date_basis;
            CREATE VIEW sam AS FROM observed UNION ALL SELECT * REPLACE ('listed_parent' AS role) FROM observed
              UNION ALL SELECT * REPLACE ('legal' AS role,'sam:registration-snapshot' AS source,
                  'snapshot' AS record_id, NULL AS observed_on) FROM observed;
            CREATE TABLE irs AS SELECT * REPLACE ('ein' AS source_system,'roster_organization' AS role,
              'roster' AS scope, 'irs' AS source) FROM observed;
            INSERT INTO irs SELECT * REPLACE ('reported_recipient' AS role) FROM irs;
            CREATE TABLE civic AS SELECT * REPLACE ('lda_client' AS source_system,'client' AS role,
              'lobbying_filings' AS source,'representation_filing' AS scope,
              'filing_posted_utc' AS date_basis,'first' AS record_id) FROM observed;
            INSERT INTO civic SELECT * REPLACE ('lda_registrant' AS source_system,
              'registrant' AS role, 'second' AS record_id) FROM civic;
            INSERT INTO civic SELECT * REPLACE ('held_ambiguous_party' AS kind) FROM civic;
            INSERT INTO civic SELECT * REPLACE ('third' AS record_id, NULL AS observed_on) FROM civic;
            INSERT INTO civic SELECT * REPLACE ('ignored' AS record_id, 'profile_snapshot' AS date_basis) FROM civic;
        """)
        actual = c.execute(f"SELECT source_system, record_id, year(observed_on) FROM ({recovery._SOURCE_NAMES}) "
                           "ORDER BY 1,2").fetchall()
        assert actual == [
            ("ein", "profile-id", 2020), ("lda_client", "first", 2020),
            ("lda_registrant", "second", 2020), ("sam", "profile-id", 2020),
            ("sam", "snapshot", None),
        ]


def test_source_names_flag_must_be_boolean(tmp_path: Path):
    p = tmp_path / "config.json"
    p.write_text(json.dumps({"prior_tax_review": {}, "source_names": "false"}))
    with pytest.raises(ValueError, match="source_names"):
        recovery.settings({"recovery": p, "recovery_sha256": digest(p)})
