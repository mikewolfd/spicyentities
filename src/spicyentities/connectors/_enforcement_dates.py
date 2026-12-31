"""Date evidence shared by the direct agency and licensed enforcement feeds."""

from collections.abc import Mapping
from datetime import date
import re

import pyarrow as pa

from spicyentities.connectors._io import (
    clean_text,
    open_bounded_duckdb,
    parse_date,
    parse_iso_date,
)

_DATE_FORMATS = (
    "%m/%d/%Y",
    "%m/%d/%y",
    "%Y/%m/%d",
    "%b %d, %Y",
    "%B %d, %Y",
    "%d-%b-%Y",
    "%d-%b-%y",  # FDIC Closing Date
)


def parse_enforcement_date(value: object, *, min_year: int = 1900) -> date | None:
    """Only an actual day can date an action. A reporting year cannot."""
    raw = clean_text(value)
    if not raw:
        return None
    if ":" in raw and raw.lower().startswith("date"):
        raw = clean_text(raw.split(":", 1)[1])
    raw = re.sub(r"\bSept\b", "Sep", raw, flags=re.I)
    raw = re.sub(r"\b([A-Za-z]{3})\.\s+", r"\1 ", raw)
    return parse_iso_date(
        raw, allow_compact_yyyymmdd=True, min_year=min_year, max_year=2100
    ) or parse_date(
        raw,
        formats=_DATE_FORMATS,
        min_date=date(min_year, 1, 1),
        max_date=date(2100, 12, 31),
    )


def enforcement_date(
    row: Mapping[str, object],
    fields: tuple[str, ...],
    listed_on: date,
    *,
    min_year: int = 1900,
) -> tuple[date, str, dict[str, str]]:
    """Try each field in priority order. Keep the source of the selected day in the locator."""
    for key in fields:
        if key in row:
            parsed = parse_enforcement_date(row[key], min_year=min_year)
            if parsed is not None:
                return parsed, "stated", {"date_field": key}
    return listed_on, "snapshot", {"date_basis": "listed_as_of"}


def check_enforcement_dates(claims: pa.Table, as_of: date) -> None:
    """Catch a default day even when other agencies supply millions of correctly dated rows."""
    if claims.num_rows < 5:
        return
    with open_bounded_duckdb() as con:
        con.register("enforcement_claims", claims)
        # Public seed-v74 had 3,291 on the build day vs 84 on the next busiest day.
        # Also catch a smaller feed with at least five rows and half its dates on that day.
        spike = con.execute(
            """
            SELECT split_part(role_detail, ';', 1) AS source,
                   count(*) FILTER (WHERE valid_from = ? AND validity_basis <> 'snapshot') AS hits,
                   count(*) AS total
            FROM enforcement_claims
            WHERE relationship_type = 'enforcement_action_against'
            GROUP BY source
            HAVING hits >= 100 OR (hits >= 5 AND hits * 2 >= total)
            ORDER BY hits DESC, source LIMIT 1
            """,
            [as_of],
        ).fetchone()
    if spike:
        source, hits, total = spike
        raise ValueError(
            f"Enforcement {source}: {hits}/{total} rows dated on build date {as_of} "
            "without snapshot basis. Check source dates and mark undated listings as snapshots."
        )
