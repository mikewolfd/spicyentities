"""USAspending missing parent UEIs (Tier-2 ``ref_org``) & raw ``action_date`` triples (`ss-4gai`, `ss-s80d`).

Combines two bridge capabilities cleanly under DuckDB/Arrow streaming
(``SET memory_limit = '2GB'; SET threads = 3; SET preserve_insertion_order = false;``):

1. **Missing Parent SAM UEI Admission (Tier-2 ``ref_org``):**
   Admits missing parent SAM UEIs from verified ``rl5_endpoint_ueis.parquet``
   (up to 7,020 missing parent UEIs blocking 14,921 ``ultimate_parent`` edges)
   as ``mint_tier="tier2_ref"`` (``role_or_kind="usaspending_parent_unregistered"``,
   ``audience="publishable"``) when the UEI passes RefSpec ``UeiKey`` grammar,
   carries a verified non-blank legal name, is not an individual/sole
   proprietorship, and is absent from the base snapshot's ``sam`` identifiers.
   Never bloats the Tier-1 ledger and performs zero OpenDataFoundation enclave
   reads in ``public_clean`` mode.

2. **Salvaged ``f743077`` (``parent_timeline.py``) Raw ``action_date`` Triple Recovery:**
   Reimplemented in vectorized DuckDB/Arrow streaming (zero pure-Python
   ``csv.reader`` or ``.to_pylist()`` loops over transactions!):
   - Verifies the pinned bulk-transactions ZIP SHA-256 before reading;
   - Validates exact 5-column CSV header
     ``["recipient_uei", "recipient_name", "recipient_parent_uei", "recipient_parent_name", "action_date"]``;
   - Recovers exact ``(child_uei, parent_uei, action_date, member, row_number)``
     triples with locator ``usaspending:prime_transaction@sha256:<zip_sha>#<member>/<row>``;
   - Enforces salvaged invariants: ``len(actual) == observation_count``,
     ``(MIN(action_date), MAX(action_date)) == (first, last)``, and never
     backfills unobserved dates inside a span;
   - Supports multi-asserter graphs (``usaspending:recipient-profile`` +
     ``usaspending:prime-transaction-parent``), detects and quarantines all
     directed cycles (including the 6 observed 2-cycles via Tarjan SCC in
     ``entity_graph._components``), preserves held SAM disagreements separately,
     and suppresses circular ``CorpFam`` USAspending derivatives.
"""

from __future__ import annotations

import re
import tempfile
import zipfile
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.csv as pv
import pyarrow.dataset as ds

from spicyentities.acquisitions.rl5_usaspending import (
    ASSERT_A,
    ASSERT_B,
    BULK_COLUMNS,
    INDIVIDUAL_TYPES,
)
from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.entity_graph import _components as tarjan_scc_components
from spicyentities.names import normalized_sql

USASPENDING_METHOD_VERSION = "usaspending-raw-parents@v1"
USASPENDING_ACTOR = "connector:usaspending-raw-parents@1.0.0"
USASPENDING_CYCLE_CATEGORY = "usaspending-parent-cycle"
USASPENDING_CYCLE_RULING = "usaspending-cycle-held"
USASPENDING_DISAGREE_CATEGORY = "relationship-source-conflict"
USASPENDING_DISAGREE_RULING = "e3-s3-same-name-reconciler"

# Kill-List circular-benchmark guard: CorpFam USAspending derivatives must never
# enter positive edges, training labels, or recall metrics.
CORPFAM_BLOCKED_RE = re.compile(r"(?i)(?:corp[\s_-]*fam|corpfam)")

# Enclave-only sources forbidden in public_clean mode.
ENCLAVE_BLOCKED_RE = re.compile(r"(?i)(?:opendatafoundation|open_data_foundation|odf_enclave)")

ACTION_DATE_TRIPLES_SCHEMA: pa.Schema = pa.schema([
    pa.field("child_uei", pa.string(), nullable=False),
    pa.field("parent_uei", pa.string(), nullable=False),
    pa.field("action_date", pa.date32(), nullable=False),
    pa.field("member", pa.string(), nullable=False),
    pa.field("row_number", pa.int64(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

_DEFAULT_VISUAL_REVIEW = RawVisualReviewRef(
    ticket_id="ss-s80d",
    review_doc_path="evaluation/visual-reviews/usaspending-rl5-raw-parents.md",
    original_path="raw/usaspending/ACQ-RL5/All_PrimeTransactions.zip",
    original_sha256="f2525b597438f2c23be6260697e947782a6fba4d98de855d90bf70b48cfe1fc8",
    locator_or_page="All_Contracts_PrimeTransactions_2026-12-05_H04M46S51_1.csv#row=1",
    viewed_image_path="evaluation/visual-reviews/usaspending-rl5-sample.png",
    sample_limits=(
        "Verified against ACQ-RL5/VISUAL-REVIEW.md and pinned bulk prime-transaction archive "
        "(9.47M raw rows, 16,035 landed edges, 6 observed 2-cycles, 7,020 missing parent UEIs)."
    ),
    disposition="valid",
)


def _connect_duckdb(scratch_dir: Path | None = None) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    if scratch_dir is not None:
        scratch_dir.mkdir(parents=True, exist_ok=True)
        quoted = str(scratch_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{quoted}'")
    return con


def _register_parquet_glob_safe(
    con: duckdb.DuckDBPyConnection, view_name: str, path: Path
) -> None:
    raw = str(path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def assert_not_corpfam_or_enclave(
    *values: str | None,
    export_tier: ExportTier = "public_clean",
) -> None:
    """Fail closed if any input pin, locator, or asserter cites CorpFam or enclave sources."""
    for value in values:
        if not value:
            continue
        if CORPFAM_BLOCKED_RE.search(value):
            raise ValueError(
                f"Circular CorpFam USAspending derivative refused (Kill-List guard): {value!r}"
            )
        if export_tier == "public_clean" and ENCLAVE_BLOCKED_RE.search(value):
            raise ValueError(
                f"OpenDataFoundation enclave input refused in public_clean mode: {value!r}"
            )


def _extract_verified_zip_csvs(
    zip_pin: ConnectorInputPin,
    dest_dir: Path,
) -> tuple[str, list[tuple[str, Path]]]:
    """Verify ZIP SHA-256, validate 5-column CSV headers, and stream CSV members to disk safely."""
    zip_sha, _ = verify_input_pin(zip_pin)
    dest_dir.mkdir(parents=True, exist_ok=True)
    extracted: list[tuple[str, Path]] = []
    dest_root = dest_dir.resolve()

    with zipfile.ZipFile(zip_pin.path, "r") as zf:
        for member in sorted(zf.namelist()):
            if not member.endswith(".csv") or member.endswith("/"):
                continue
            if member.startswith("/") or ".." in Path(member).parts or "\\" in member:
                raise ValueError(f"Unsafe ZIP member path in USAspending archive: {member!r}")
            safe_name = f"{len(extracted):04d}_{Path(member).name}"
            out_path = (dest_dir / safe_name).resolve()
            if not out_path.is_relative_to(dest_root):
                raise ValueError(f"ZIP extraction escaped scratch directory: {member!r}")
            with zf.open(member, "r") as src, out_path.open("wb") as dst:
                first_line = src.readline()
                header_text = first_line.decode("utf-8-sig").rstrip("\r\n")
                header_cols = [c.strip().strip('"') for c in header_text.split(",")]
                if header_cols != BULK_COLUMNS:
                    raise ValueError(
                        f"Unexpected USAspending transaction CSV header in {member!r}: "
                        f"got {header_cols!r}, expected {BULK_COLUMNS!r}"
                    )
                dst.write(first_line)
                while chunk := src.read(1 << 20):
                    dst.write(chunk)
            extracted.append((member, out_path))

    if not extracted:
        raise ValueError(f"USAspending transactions archive {zip_pin.path.name!r} contained zero CSV members")
    return zip_sha, extracted


def recover_action_date_triples(
    *,
    bulk_zip_pin: ConnectorInputPin,
    observed_span_episodes: pa.Table,
    scratch_dir: Path | None = None,
) -> pa.Table:
    """Vectorized DuckDB/Arrow port of ``f743077`` raw ``action_date`` triple recovery.

    Verifies the ZIP SHA-256, enforces the exact 5-column header, joins ONLY
    the requested ``observed_span`` ``(child_uei, parent_uei)`` episodes in
    DuckDB with ``memory_limit='2GB'``, and validates:
    - ``len(actual) == observation_count`` per episode,
    - ``(MIN(action_date), MAX(action_date)) == (valid_from, valid_through)``,
    - Locator prefix matches ``usaspending:prime_transaction@sha256:<zip_sha>``,
    - Each recovered triple carries ``usaspending:prime_transaction@sha256:<zip_sha>#<member>/<row>``.
    """
    assert_not_corpfam_or_enclave(bulk_zip_pin.system, bulk_zip_pin.scope, str(bulk_zip_pin.path))
    if observed_span_episodes.num_rows == 0:
        return ACTION_DATE_TRIPLES_SCHEMA.empty_table()

    # Early-exit BEFORE extracting the ZIP when no observed_span rows exist!
    check_con = _connect_duckdb()
    try:
        check_con.register("episodes_pre", observed_span_episodes)
        has_observed = int(
            check_con.execute(
                "SELECT COUNT(*) FROM episodes_pre WHERE validity_basis = 'observed_span'"
            ).fetchone()[0]
        )
    finally:
        check_con.close()
    if has_observed == 0:
        return ACTION_DATE_TRIPLES_SCHEMA.empty_table()

    owned_tmp: tempfile.TemporaryDirectory[str] | None = None
    if scratch_dir is None:
        owned_tmp = tempfile.TemporaryDirectory(prefix="usaspending-triples-")
        work_dir = Path(owned_tmp.name)
    else:
        work_dir = scratch_dir

    try:
        zip_sha, member_files = _extract_verified_zip_csvs(bulk_zip_pin, work_dir / "csvs")
        expected_prefix = f"usaspending:prime_transaction@sha256:{zip_sha}"

        con = _connect_duckdb(work_dir / "duckdb-tmp")
        try:
            con.register("episodes", observed_span_episodes)

            # Verify every observed_span episode carries the matching ZIP SHA prefix before scanning CSVs.
            bad_prefix = con.execute(
                """
                SELECT COUNT(*)
                FROM episodes
                WHERE validity_basis = 'observed_span'
                  AND split_part(coalesce(evidence_locator, ''), '#', 1) IS DISTINCT FROM $expected_prefix
                """,
                {"expected_prefix": expected_prefix},
            ).fetchone()[0]
            if int(bad_prefix) > 0:
                raise ValueError(
                    f"Unreconciled parent transaction dates: {bad_prefix} episode(s) have "
                    f"evidence_locator prefix != {expected_prefix!r}"
                )

            con.execute(
                """
                CREATE TEMP TABLE target_pairs AS
                SELECT
                    upper(trim(subject_identifier)) AS child_uei,
                    upper(trim(object_identifier)) AS parent_uei,
                    CAST(valid_from AS DATE) AS first_day,
                    CAST(valid_through AS DATE) AS last_day,
                    CAST(observation_count AS BIGINT) AS expected_count
                FROM episodes
                WHERE validity_basis = 'observed_span';

                CREATE TEMP TABLE matched_triples (
                    child_uei VARCHAR,
                    parent_uei VARCHAR,
                    action_date DATE,
                    raw_action_date VARCHAR,
                    member VARCHAR,
                    row_number BIGINT,
                    locator VARCHAR
                );
                """
            )

            # Stream each extracted CSV member independently through DuckDB, numbering 1-indexed
            # data rows per member (matching f743077 `enumerate(rows, 1)`), preserving file order
            # ONLY inside the per-member row_number scan! Use try_cast on action_date so malformed
            # dates on unrelated rows in a 9.47M-row CSV never crash; fail closed on matched rows!
            for member_name, csv_path in member_files:
                con.execute("SET preserve_insertion_order = true")
                raw_csv_str = str(csv_path)
                if any(ch in raw_csv_str for ch in "*?[]"):
                    csv_tbl = pv.read_csv(
                        csv_path,
                        convert_options=pv.ConvertOptions(
                            column_types={col: pa.string() for col in BULK_COLUMNS},
                            strings_can_be_null=True,
                        ),
                    )
                    con.register("_member_csv_src", csv_tbl)
                    src_expr = "_member_csv_src"
                else:
                    csv_sql = raw_csv_str.replace("'", "''")
                    src_expr = (
                        f"read_csv('{csv_sql}', header = true, columns = {{"
                        "'recipient_uei': 'VARCHAR', 'recipient_name': 'VARCHAR', "
                        "'recipient_parent_uei': 'VARCHAR', 'recipient_parent_name': 'VARCHAR', "
                        "'action_date': 'VARCHAR'}, auto_detect = false, strict_mode = true)"
                    )
                con.execute(
                    f"""
                    INSERT INTO matched_triples
                    WITH numbered AS (
                        SELECT
                            upper(trim(coalesce(recipient_uei, ''))) AS child_uei,
                            upper(trim(coalesce(recipient_parent_uei, ''))) AS parent_uei,
                            try_cast(trim(action_date) AS DATE) AS action_date,
                            trim(coalesce(action_date, '')) AS raw_action_date,
                            ROW_NUMBER() OVER () AS row_number
                        FROM {src_expr}
                    )
                    SELECT
                        n.child_uei,
                        n.parent_uei,
                        n.action_date,
                        n.raw_action_date,
                        $member::VARCHAR AS member,
                        n.row_number,
                        ($prefix || '#' || $member || '/' || n.row_number::VARCHAR)::VARCHAR AS locator
                    FROM numbered AS n
                    SEMI JOIN target_pairs AS t
                      ON t.child_uei = n.child_uei AND t.parent_uei = n.parent_uei
                    """,
                    {"member": member_name, "prefix": expected_prefix},
                )
            con.execute("SET preserve_insertion_order = false")

            # Fail closed ONLY if a matched target row had a malformed / NULL action_date!
            bad_matched_dates = con.execute(
                """
                SELECT child_uei, parent_uei, raw_action_date, member, row_number
                FROM matched_triples
                WHERE action_date IS NULL
                LIMIT 5
                """
            ).fetchall()
            if bad_matched_dates:
                raise ValueError(
                    f"Unreconciled parent transaction dates: matched row(s) have invalid action_date: "
                    f"{bad_matched_dates}"
                )

            # Enforce f743077 invariants in DuckDB SQL:
            # 1) len(actual) == observation_count
            # 2) (MIN(action_date), MAX(action_date)) == (first, last)
            mismatch_rows = con.execute(
                """
                WITH agg AS (
                    SELECT
                        child_uei,
                        parent_uei,
                        COUNT(*) AS actual_count,
                        MIN(action_date) AS actual_first,
                        MAX(action_date) AS actual_last
                    FROM matched_triples
                    GROUP BY child_uei, parent_uei
                )
                SELECT
                    t.child_uei,
                    t.parent_uei,
                    t.expected_count,
                    coalesce(a.actual_count, 0) AS actual_count,
                    t.first_day,
                    a.actual_first,
                    t.last_day,
                    a.actual_last
                FROM target_pairs AS t
                LEFT JOIN agg AS a
                  ON a.child_uei = t.child_uei AND a.parent_uei = t.parent_uei
                WHERE a.actual_count IS NULL
                   OR a.actual_count <> t.expected_count
                   OR a.actual_first <> t.first_day
                   OR a.actual_last <> t.last_day
                LIMIT 5
                """
            ).fetchall()
            if mismatch_rows:
                raise ValueError(
                    f"Unreconciled parent transaction dates (f743077 invariant failed): "
                    f"sample mismatches={mismatch_rows}"
                )

            result = con.execute(
                """
                SELECT
                    child_uei::VARCHAR AS child_uei,
                    parent_uei::VARCHAR AS parent_uei,
                    CAST(action_date AS DATE) AS action_date,
                    member::VARCHAR AS member,
                    CAST(row_number AS BIGINT) AS row_number,
                    locator::VARCHAR AS locator
                FROM matched_triples
                ORDER BY child_uei, parent_uei, action_date, member, row_number
                """
            ).to_arrow_table()
        finally:
            con.close()

        result = result.cast(ACTION_DATE_TRIPLES_SCHEMA)
        validate_arrow_table_schema(result, ACTION_DATE_TRIPLES_SCHEMA, label="action_date_triples")
        return result
    finally:
        if owned_tmp is not None:
            owned_tmp.cleanup()


def detect_parent_cycles(edges: pa.Table) -> frozenset[tuple[str, str]]:
    """Detect all directed ``(child_uei, parent_uei)`` edges inside any multi-asserter cycle."""
    if edges.num_rows == 0:
        return frozenset()
    child_col = edges["subject_identifier"].to_pylist()
    parent_col = edges["object_identifier"].to_pylist()
    nodes = sorted(set(child_col) | set(parent_col))
    node_to_idx = {node: idx for idx, node in enumerate(nodes)}
    adjacency: dict[int, list[int]] = defaultdict(list)
    for child, parent in zip(child_col, parent_col, strict=True):
        adjacency[node_to_idx[child]].append(node_to_idx[parent])

    scc_map = tarjan_scc_components(adjacency)
    cyclic_edges: set[tuple[str, str]] = set()
    for child, parent in zip(child_col, parent_col, strict=True):
        ci, pi = node_to_idx[child], node_to_idx[parent]
        if ci in scc_map and scc_map[ci] == scc_map.get(pi):
            cyclic_edges.add((child, parent))
    return frozenset(cyclic_edges)


@dataclass
class UsaspendingRawConnector:
    """Declarative connector for USAspending Tier-2 missing parent UEIs & raw ``action_date`` recovery."""

    endpoints_pin: ConnectorInputPin | None = None
    edges_pin: ConnectorInputPin | None = None
    bulk_zip_pin: ConnectorInputPin | None = None
    held_edges_pin: ConnectorInputPin | None = None
    review_queue_pin: ConnectorInputPin | None = None
    name: str = "usaspending-raw-parents"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "USAspending organization-to-organization ultimate_parent records only; excludes "
                "individuals/sole proprietorships, forbids OpenDataFoundation enclave reads in "
                "public_clean mode, quarantines directed cycles, and suppresses circular CorpFam derivatives."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=lambda: _DEFAULT_VISUAL_REVIEW)
    lineage_entry_ref: str = "evaluation/lineage.md#usaspending-raw-parents"
    identifier_systems: tuple[str, ...] = ("sam",)
    relationship_types: tuple[str, ...] = ("ultimate_parent",)
    asserters: tuple[str, ...] = (ASSERT_A, ASSERT_B)

    def _resolve_pins(
        self, ctx: ConnectorContext
    ) -> tuple[
        ConnectorInputPin,
        ConnectorInputPin,
        ConnectorInputPin | None,
        ConnectorInputPin | None,
        ConnectorInputPin | None,
    ]:
        ep = self.endpoints_pin or ctx.input_pins.get("rl5_endpoint_ueis")
        ed = self.edges_pin or ctx.input_pins.get("rl5_ultimate_parent_edges")
        if ep is None or ed is None:
            raise ValueError(
                "UsaspendingRawConnector requires 'rl5_endpoint_ueis' and 'rl5_ultimate_parent_edges' pins"
            )
        bz = self.bulk_zip_pin or ctx.input_pins.get("rl5_bulk_transactions_zip")
        he = self.held_edges_pin or ctx.input_pins.get("rl5_held_edges")
        rq = self.review_queue_pin or ctx.input_pins.get("rl5_review_queue")
        return ep, ed, bz, he, rq

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        ep_pin, ed_pin, bulk_zip_pin, held_pin, queue_pin = self._resolve_pins(ctx)
        all_pins = [p for p in (ep_pin, ed_pin, bulk_zip_pin, held_pin, queue_pin) if p is not None]
        for p in all_pins:
            assert_not_corpfam_or_enclave(
                p.system, p.scope, p.source_url, str(p.path), export_tier=self.export_tier
            )
            verify_input_pin(p)

        ids_path = ctx.base_tables.get("linked/entity-identifiers")
        if ids_path is None:
            raise ValueError("UsaspendingRawConnector requires base_tables['linked/entity-identifiers']")
        orgs_path = ctx.base_tables.get("linked/organizations")

        ep_sha = ep_pin.sha256
        ed_sha = ed_pin.sha256
        created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _connect_duckdb(ctx.scratch_dir / "duckdb-tmp")
        try:
            _register_parquet_glob_safe(con, "base_ids", ids_path)
            if orgs_path is not None and orgs_path.exists():
                _register_parquet_glob_safe(con, "base_orgs", orgs_path)
                has_base_orgs = True
            else:
                has_base_orgs = False
            _register_parquet_glob_safe(con, "rl5_endpoints", ep_pin.path)
            _register_parquet_glob_safe(con, "rl5_edges", ed_pin.path)

            # Fail closed on any CorpFam circular derivative sneaking inside edges rows.
            corpfam_rows = con.execute(
                """
                SELECT COUNT(*)
                FROM rl5_edges
                WHERE regexp_matches(lower(coalesce(asserted_by, '')), 'corp[\\s_-]*fam|corpfam')
                   OR regexp_matches(lower(coalesce(method_version, '')), 'corp[\\s_-]*fam|corpfam')
                   OR regexp_matches(lower(coalesce(evidence_locator, '')), 'corp[\\s_-]*fam|corpfam')
                """
            ).fetchone()[0]
            if int(corpfam_rows) > 0:
                raise ValueError(
                    f"Circular CorpFam USAspending derivative refused ({corpfam_rows} row(s))"
                )

            # Fail closed on OpenDataFoundation enclave strings inside rl5_edges or rl5_endpoints in public_clean mode!
            if self.export_tier == "public_clean":
                enclave_edge_rows = int(
                    con.execute(
                        """
                        SELECT COUNT(*)
                        FROM rl5_edges
                        WHERE regexp_matches(lower(coalesce(asserted_by, '')), 'opendatafoundation|open_data_foundation|odf_enclave')
                           OR regexp_matches(lower(coalesce(method_version, '')), 'opendatafoundation|open_data_foundation|odf_enclave')
                           OR regexp_matches(lower(coalesce(evidence_locator, '')), 'opendatafoundation|open_data_foundation|odf_enclave')
                        """
                    ).fetchone()[0]
                )
                ep_cols = {row[0] for row in con.execute("DESCRIBE rl5_endpoints").fetchall()}
                ep_checks = [
                    f"regexp_matches(lower(coalesce({col}::VARCHAR, '')), 'opendatafoundation|open_data_foundation|odf_enclave')"
                    for col in ("source_system", "name_source", "profile_category", "asserters")
                    if col in ep_cols
                ]
                enclave_ep_rows = (
                    int(
                        con.execute(
                            f"SELECT COUNT(*) FROM rl5_endpoints WHERE {' OR '.join(ep_checks)}"
                        ).fetchone()[0]
                    )
                    if ep_checks
                    else 0
                )
                if enclave_edge_rows > 0 or enclave_ep_rows > 0:
                    raise ValueError(
                        f"OpenDataFoundation enclave row refused in public_clean mode "
                        f"(edges={enclave_edge_rows}, endpoints={enclave_ep_rows})"
                    )

            # 1) Mint Tier-2 ref_org for missing parent SAM UEIs absent from base snapshot
            #    (deduplicated strictly by UEI / obs_key!).
            indiv_sql = ", ".join(f"'{v}'" for v in sorted(INDIVIDUAL_TYPES | {"individual"}))
            norm_name_sql = normalized_sql("trim(e.name)")
            if ctx.allow_tier2_mint:
                entity_obs_tbl = con.execute(
                    f"""
                    WITH existing_sam AS (
                        SELECT DISTINCT upper(trim(source_identifier)) AS uei
                        FROM base_ids
                        WHERE entity_kind = 'organization' AND source_system = 'sam'
                    ),
                    missing_parents_raw AS (
                        SELECT
                            upper(trim(e.source_identifier)) AS uei,
                            trim(e.name) AS canonical_name,
                            {norm_name_sql} AS normalized_name,
                            lower(trim(coalesce(e.profile_category, ''))) AS profile_cat,
                            coalesce(e.edges_as_parent, 0) AS edges_as_parent
                        FROM rl5_endpoints AS e
                        ANTI JOIN existing_sam AS b ON b.uei = upper(trim(e.source_identifier))
                        WHERE coalesce(e.edges_as_parent, 0) > 0
                          AND regexp_full_match(upper(trim(e.source_identifier)), '^[A-HJ-NP-Z0-9]{{12}}$')
                          AND nullif(trim(coalesce(e.name, '')), '') IS NOT NULL
                          AND {norm_name_sql} <> ''
                          AND lower(trim(coalesce(e.profile_category, ''))) NOT IN ({indiv_sql})
                    ),
                    missing_parents AS (
                        SELECT
                            uei,
                            arg_max(canonical_name, edges_as_parent) AS canonical_name,
                            arg_max(normalized_name, edges_as_parent) AS normalized_name,
                            MAX(edges_as_parent) AS edges_as_parent
                        FROM missing_parents_raw
                        GROUP BY uei
                    )
                    SELECT
                        ('usaspending-tier2-parent:' || uei)::VARCHAR AS obs_key,
                        'organization'::VARCHAR AS entity_kind,
                        'sam'::VARCHAR AS anchor_system,
                        uei::VARCHAR AS anchor_identifier,
                        canonical_name::VARCHAR AS canonical_name,
                        normalized_name::VARCHAR AS normalized_name,
                        'usaspending_parent_unregistered'::VARCHAR AS role_or_kind,
                        CAST(NULL AS VARCHAR) AS parent_anchor_system,
                        CAST(NULL AS VARCHAR) AS parent_anchor_identifier,
                        CAST(NULL AS VARCHAR) AS state,
                        'US'::VARCHAR AS country,
                        CAST(NULL AS BIGINT) AS birth_year,
                        'active'::VARCHAR AS status,
                        'publishable'::VARCHAR AS audience,
                        'tier2_ref'::VARCHAR AS mint_tier,
                        $ep_sha::VARCHAR AS source_sha256,
                        ('usaspending:recipient_profile@sha256:' || $ep_sha || '#'
                         || to_json(struct_pack(edges_as_parent := edges_as_parent, uei := uei))::VARCHAR)::VARCHAR
                            AS evidence_locator
                    FROM missing_parents
                    ORDER BY uei
                    """,
                    {"ep_sha": ep_sha},
                ).to_arrow_table()
            else:
                entity_obs_tbl = ENTITY_OBS_SCHEMA.empty_table()

            # 2) Filter & validate multi-asserter ultimate_parent edges (excluding self-loops and
            #    verifying exact f743077 action_date triples whenever bulk_zip_pin is provided).
            clean_edges_tbl = con.execute(
                """
                SELECT
                    relationship_type::VARCHAR AS relationship_type,
                    'organization'::VARCHAR AS subject_kind,
                    'sam'::VARCHAR AS subject_system,
                    upper(trim(subject_identifier))::VARCHAR AS subject_identifier,
                    CAST(NULL AS VARCHAR) AS subject_mention_text,
                    'organization'::VARCHAR AS object_kind,
                    'sam'::VARCHAR AS object_system,
                    upper(trim(object_identifier))::VARCHAR AS object_identifier,
                    CAST(NULL AS VARCHAR) AS object_mention_text,
                    CAST(valid_from AS DATE) AS valid_from,
                    CAST(valid_through AS DATE) AS valid_through,
                    validity_basis::VARCHAR AS validity_basis,
                    CAST(first_observed_on AS DATE) AS first_observed_on,
                    CAST(last_observed_on AS DATE) AS last_observed_on,
                    CAST(observation_count AS BIGINT) AS observation_count,
                    role_detail::VARCHAR AS role_detail,
                    asserted_by::VARCHAR AS asserted_by,
                    method_version::VARCHAR AS method_version,
                    evidence_locator::VARCHAR AS evidence_locator,
                    assertion_basis::VARCHAR AS assertion_basis,
                    'publishable'::VARCHAR AS audience,
                    $ed_sha::VARCHAR AS source_sha256
                FROM rl5_edges
                WHERE relationship_type = 'ultimate_parent'
                  AND asserted_by IN ($assert_a, $assert_b)
                  AND regexp_full_match(upper(trim(subject_identifier)), '^[A-Z0-9]{12}$')
                  AND regexp_full_match(upper(trim(object_identifier)), '^[A-Z0-9]{12}$')
                  AND upper(trim(subject_identifier)) <> upper(trim(object_identifier))
                  AND valid_from IS NOT NULL
                  AND (valid_through IS NULL OR valid_from <= valid_through)
                  AND observation_count >= 1
                ORDER BY subject_identifier, object_identifier, asserted_by, valid_from
                """,
                {"ed_sha": ed_sha, "assert_a": ASSERT_A, "assert_b": ASSERT_B},
            ).to_arrow_table()

            # Reconcile observed_span edges against raw ZIP CSV action_date triples (f743077 invariants!).
            triples_tbl: pa.Table | None = None
            if bulk_zip_pin is not None and clean_edges_tbl.num_rows > 0:
                triples_tbl = recover_action_date_triples(
                    bulk_zip_pin=bulk_zip_pin,
                    observed_span_episodes=clean_edges_tbl,
                    scratch_dir=ctx.scratch_dir / "triples",
                )

            # 3) Multi-asserter cycle detection (Tarjan SCC across ALL asserters jointly!).
            cyclic_pairs = detect_parent_cycles(clean_edges_tbl)
            cyclic_tbl = pa.table({
                "child_uei": pa.array([p[0] for p in sorted(cyclic_pairs)], type=pa.string()),
                "parent_uei": pa.array([p[1] for p in sorted(cyclic_pairs)], type=pa.string()),
            })
            con.register("clean_edges", clean_edges_tbl)
            con.register("cyclic_pairs", cyclic_tbl)

            # Enrich observed_span locators with exact first recovered member/row locator when available
            # and strictly isolate cyclic edges to review_queue (keeping rel_claim cycle-free!).
            if triples_tbl is not None and triples_tbl.num_rows > 0:
                con.register("recovered_triples", triples_tbl)
                con.execute(
                    """
                    CREATE TEMP TABLE triple_rep AS
                    SELECT
                        child_uei,
                        parent_uei,
                        arg_min(locator, struct_pack(d := action_date, m := member, r := row_number)) AS rep_locator
                    FROM recovered_triples
                    GROUP BY child_uei, parent_uei
                    """
                )
            else:
                con.execute(
                    "CREATE TEMP TABLE triple_rep (child_uei VARCHAR, parent_uei VARCHAR, rep_locator VARCHAR)"
                )

            # Only publish edges whose BOTH endpoints resolve to active publishable orgs
            # (base snapshot active publishable SAM org OR newly minted publishable Tier-2 parent)
            # and are NOT cyclic!
            con.register("minted_obs", entity_obs_tbl)
            base_ids_cols = {row[0] for row in con.execute("DESCRIBE base_ids").fetchall()}
            bi_vf = "AND (i.valid_from IS NULL OR i.valid_from <= $as_of)" if "valid_from" in base_ids_cols else ""
            bi_vt = "AND (i.valid_through IS NULL OR i.valid_through >= $as_of)" if "valid_through" in base_ids_cols else ""
            bi_aud = "AND coalesce(i.audience, 'publishable') = 'publishable'" if "audience" in base_ids_cols else ""
            if has_base_orgs:
                known_sam_cte = f"""
                    SELECT DISTINCT upper(trim(i.source_identifier)) AS uei
                    FROM base_ids AS i
                    JOIN base_orgs AS o ON o.org_id = i.org_id
                    WHERE i.entity_kind = 'organization'
                      AND i.source_system = 'sam'
                      AND o.status = 'active'
                      AND o.audience = 'publishable'
                      {bi_vf}
                      {bi_vt}
                      {bi_aud}
                """
            else:
                known_sam_cte = f"""
                    SELECT DISTINCT upper(trim(i.source_identifier)) AS uei
                    FROM base_ids AS i
                    WHERE i.entity_kind = 'organization'
                      AND i.source_system = 'sam'
                      {bi_vf}
                      {bi_vt}
                      {bi_aud}
                """
            rel_claim_tbl = con.execute(
                f"""
                WITH known_sam AS (
                    {known_sam_cte}
                    UNION
                    SELECT anchor_identifier AS uei FROM minted_obs WHERE audience = 'publishable'
                )
                SELECT
                    e.relationship_type,
                    e.subject_kind,
                    e.subject_system,
                    e.subject_identifier,
                    e.subject_mention_text,
                    e.object_kind,
                    e.object_system,
                    e.object_identifier,
                    e.object_mention_text,
                    e.valid_from,
                    e.valid_through,
                    e.validity_basis,
                    e.first_observed_on,
                    e.last_observed_on,
                    e.observation_count,
                    e.role_detail,
                    e.asserted_by,
                    e.method_version,
                    CASE
                        WHEN e.asserted_by = 'usaspending:prime-transaction-parent'
                         AND e.validity_basis = 'observed_span'
                         AND t.rep_locator IS NOT NULL
                            THEN t.rep_locator
                        ELSE e.evidence_locator
                    END AS evidence_locator,
                    e.assertion_basis,
                    CASE
                        WHEN cs.uei IS NOT NULL AND ps.uei IS NOT NULL THEN 'publishable'
                        ELSE 'internal_evidence_only'
                    END::VARCHAR AS audience,
                    e.source_sha256
                FROM clean_edges AS e
                LEFT JOIN triple_rep AS t
                  ON t.child_uei = e.subject_identifier AND t.parent_uei = e.object_identifier
                LEFT JOIN known_sam AS cs ON cs.uei = e.subject_identifier
                LEFT JOIN known_sam AS ps ON ps.uei = e.object_identifier
                ANTI JOIN cyclic_pairs AS cyc
                  ON cyc.child_uei = e.subject_identifier AND cyc.parent_uei = e.object_identifier
                ORDER BY e.subject_identifier, e.object_identifier, e.asserted_by, e.valid_from
                """,
                {"as_of": ctx.as_of} if "$as_of" in known_sam_cte else None,
            ).to_arrow_table()

            # 4) Emit review_queue rows for quarantined directed cycles (including the 6 2-cycles)
            #    plus optional held source disagreements (kept separate from interval flags!).
            cycle_queue_tbl = con.execute(
                """
                SELECT
                    'review_queue'::VARCHAR AS record_kind,
                    'organization'::VARCHAR AS entity_kind,
                    'sam'::VARCHAR AS left_source_system,
                    e.subject_identifier::VARCHAR AS left_source_identifier,
                    'sam'::VARCHAR AS right_source_system,
                    e.object_identifier::VARCHAR AS right_source_identifier,
                    'hold'::VARCHAR AS verdict_or_proposed,
                    CAST(NULL AS VARCHAR) AS evidence_grade,
                    $method::VARCHAR AS method_version,
                    $actor::VARCHAR AS actor,
                    CAST($created_at AS TIMESTAMPTZ) AS created_at,
                    CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                    ('Multi-asserter directed parent cycle detected via Tarjan SCC: '
                     || e.subject_identifier || ' -> ' || e.object_identifier
                     || ' (asserted_by=' || e.asserted_by || ')')::VARCHAR AS rationale_or_detail,
                    'internal_evidence_only'::VARCHAR AS audience,
                    $cat::VARCHAR AS category,
                    'Directed parent cycle quarantined from ultimate_parent links (ss-s80d)'::VARCHAR AS reason,
                    e.evidence_locator::VARCHAR AS locator,
                    'held'::VARCHAR AS disposition,
                    $ruling::VARCHAR AS ruling,
                    e.source_sha256::VARCHAR AS source_sha256
                FROM clean_edges AS e
                SEMI JOIN cyclic_pairs AS cyc
                  ON cyc.child_uei = e.subject_identifier AND cyc.parent_uei = e.object_identifier
                ORDER BY e.subject_identifier, e.object_identifier, e.asserted_by
                """,
                {
                    "method": USASPENDING_METHOD_VERSION,
                    "actor": USASPENDING_ACTOR,
                    "created_at": created_at,
                    "cat": USASPENDING_CYCLE_CATEGORY,
                    "ruling": USASPENDING_CYCLE_RULING,
                },
            ).to_arrow_table()

            queue_parts: list[pa.Table] = []
            if cycle_queue_tbl.num_rows > 0:
                queue_parts.append(cycle_queue_tbl.cast(JUDGEMENT_OR_QUEUE_SCHEMA))

            if held_pin is not None:
                _register_parquet_glob_safe(con, "rl5_held", held_pin.path)
                held_q_tbl = con.execute(
                    """
                    SELECT
                        'review_queue'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        'sam'::VARCHAR AS left_source_system,
                        upper(trim(subject_identifier))::VARCHAR AS left_source_identifier,
                        'sam'::VARCHAR AS right_source_system,
                        upper(trim(object_identifier))::VARCHAR AS right_source_identifier,
                        'hold'::VARCHAR AS verdict_or_proposed,
                        CAST(NULL AS VARCHAR) AS evidence_grade,
                        $method::VARCHAR AS method_version,
                        $actor::VARCHAR AS actor,
                        CAST($created_at AS TIMESTAMPTZ) AS created_at,
                        CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                        ('[' || coalesce(hold, 'held-same-name') || '] '
                         || coalesce(subject_name, '') || ' -> ' || coalesce(object_name, ''))::VARCHAR
                            AS rationale_or_detail,
                        'internal_evidence_only'::VARCHAR AS audience,
                        $cat::VARCHAR AS category,
                        'Same-name parent or source disagreement held separately from interval flags'::VARCHAR
                            AS reason,
                        evidence_locator::VARCHAR AS locator,
                        'held'::VARCHAR AS disposition,
                        $ruling::VARCHAR AS ruling,
                        $hsha::VARCHAR AS source_sha256
                    FROM rl5_held
                    WHERE coalesce(hold, '') = 'held-same-name'
                      AND regexp_full_match(upper(trim(subject_identifier)), '^[A-Z0-9]{12}$')
                      AND regexp_full_match(upper(trim(object_identifier)), '^[A-Z0-9]{12}$')
                    ORDER BY subject_identifier, object_identifier, asserted_by
                    """,
                    {
                        "method": USASPENDING_METHOD_VERSION,
                        "actor": USASPENDING_ACTOR,
                        "created_at": created_at,
                        "cat": USASPENDING_DISAGREE_CATEGORY,
                        "ruling": USASPENDING_DISAGREE_RULING,
                        "hsha": held_pin.sha256,
                    },
                ).to_arrow_table()
                if held_q_tbl.num_rows > 0:
                    queue_parts.append(held_q_tbl.cast(JUDGEMENT_OR_QUEUE_SCHEMA))

            if queue_pin is not None:
                _register_parquet_glob_safe(con, "rl5_rq", queue_pin.path)
                rq_tbl = con.execute(
                    """
                    SELECT
                        'review_queue'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        coalesce(left_source_system, 'sam')::VARCHAR AS left_source_system,
                        upper(trim(left_source_identifier))::VARCHAR AS left_source_identifier,
                        coalesce(right_source_system, 'sam')::VARCHAR AS right_source_system,
                        upper(trim(right_source_identifier))::VARCHAR AS right_source_identifier,
                        coalesce(nullif(trim(proposed), ''), 'hold')::VARCHAR AS verdict_or_proposed,
                        CAST(NULL AS VARCHAR) AS evidence_grade,
                        $method::VARCHAR AS method_version,
                        $actor::VARCHAR AS actor,
                        CAST($created_at AS TIMESTAMPTZ) AS created_at,
                        CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                        coalesce(detail, 'source disagreement')::VARCHAR AS rationale_or_detail,
                        'internal_evidence_only'::VARCHAR AS audience,
                        $cat::VARCHAR AS category,
                        coalesce(reason, 'USAspending source disagreement held separately from interval flags')::VARCHAR
                            AS reason,
                        locator::VARCHAR AS locator,
                        'held'::VARCHAR AS disposition,
                        $ruling::VARCHAR AS ruling,
                        $qsha::VARCHAR AS source_sha256
                    FROM rl5_rq
                    WHERE regexp_full_match(upper(trim(left_source_identifier)), '^[A-Z0-9]{12}$')
                      AND regexp_full_match(upper(trim(right_source_identifier)), '^[A-Z0-9]{12}$')
                    ORDER BY left_source_identifier, right_source_identifier, locator
                    """,
                    {
                        "method": USASPENDING_METHOD_VERSION,
                        "actor": USASPENDING_ACTOR,
                        "created_at": created_at,
                        "cat": USASPENDING_DISAGREE_CATEGORY,
                        "ruling": USASPENDING_DISAGREE_RULING,
                        "qsha": queue_pin.sha256,
                    },
                ).to_arrow_table()
                if rq_tbl.num_rows > 0:
                    queue_parts.append(rq_tbl.cast(JUDGEMENT_OR_QUEUE_SCHEMA))
        finally:
            con.close()

        entity_obs = (
            entity_obs_tbl.cast(ENTITY_OBS_SCHEMA)
            if entity_obs_tbl.num_rows > 0
            else ENTITY_OBS_SCHEMA.empty_table()
        )
        rel_claim = (
            rel_claim_tbl.cast(REL_CLAIM_SCHEMA)
            if rel_claim_tbl.num_rows > 0
            else REL_CLAIM_SCHEMA.empty_table()
        )
        judgement_or_queue = (
            pa.concat_tables(queue_parts, promote_options="none")
            if queue_parts
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )
        output = ConnectorOutput(
            entity_obs=entity_obs,
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=rel_claim,
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=judgement_or_queue,
            source_pins=tuple(all_pins),
        )
        validate_arrow_table_schema(output.entity_obs, ENTITY_OBS_SCHEMA, label=f"{self.name}.entity_obs")
        validate_arrow_table_schema(output.id_claim, ID_CLAIM_SCHEMA, label=f"{self.name}.id_claim")
        validate_arrow_table_schema(output.rel_claim, REL_CLAIM_SCHEMA, label=f"{self.name}.rel_claim")
        validate_arrow_table_schema(output.label_claim, LABEL_CLAIM_SCHEMA, label=f"{self.name}.label_claim")
        validate_arrow_table_schema(
            output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label=f"{self.name}.judgement_or_queue"
        )
        return output


__all__ = [
    "ACTION_DATE_TRIPLES_SCHEMA",
    "CORPFAM_BLOCKED_RE",
    "ENCLAVE_BLOCKED_RE",
    "USASPENDING_ACTOR",
    "USASPENDING_CYCLE_CATEGORY",
    "USASPENDING_CYCLE_RULING",
    "USASPENDING_METHOD_VERSION",
    "UsaspendingRawConnector",
    "assert_not_corpfam_or_enclave",
    "detect_parent_cycles",
    "recover_action_date_triples",
]
