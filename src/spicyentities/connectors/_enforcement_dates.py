"""Date evidence shared by the direct agency and licensed enforcement feeds."""

from collections.abc import Collection, Mapping
from datetime import UTC, date, datetime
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
    "%Y/%m/%d",
    "%b %d, %Y",
    "%B %d, %Y",
    "%d-%b-%Y",
)


def capture_day(observed_at: str) -> date:
    """Verified input pins include an offset. Compare calendar days in UTC."""
    return datetime.fromisoformat(observed_at).astimezone(UTC).date()


def parse_enforcement_date(
    value: object, *, max_date: date, min_year: int = 1900
) -> date | None:
    """Only an actual day can date an action. A reporting year cannot."""
    raw = clean_text(value)
    if not raw:
        return None
    if ":" in raw and raw.lower().startswith("date"):
        raw = clean_text(raw.split(":", 1)[1])
    raw = re.sub(r"\bSept\b", "Sep", raw, flags=re.I)
    raw = re.sub(r"\b([A-Za-z]{3})\.\s+", r"\1 ", raw)
    parsed = parse_iso_date(raw, allow_compact_yyyymmdd=True) or parse_date(
        raw, formats=_DATE_FORMATS
    )
    if parsed is None:
        # Python reads 00–68 as 2000–2068. Only an abbreviated year can
        # refer to the previous century. Never shift a stated four-digit year.
        parsed = parse_date(raw, formats=("%m/%d/%y", "%d-%b-%y"))
        if parsed is not None and parsed > max_date:
            try:
                parsed = parsed.replace(year=parsed.year - 100)
            except ValueError:  # February 29 may not exist in that century.
                return None
    if parsed is None or parsed.year < min_year or parsed > max_date:
        return None
    return parsed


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
            parsed = parse_enforcement_date(
                row[key], max_date=listed_on, min_year=min_year
            )
            if parsed is not None:
                return parsed, "stated", {"date_field": key}
    return listed_on, "snapshot", {"date_basis": "listed_as_of"}


def check_enforcement_dates(claims: pa.Table, check_dates: Collection[date]) -> None:
    """Catch a default day even when other agencies supply millions of correctly dated rows."""
    if claims.num_rows < 5:
        return
    with open_bounded_duckdb() as con:
        con.register("enforcement_claims", claims)
        # Public seed-v74 had 3,291 on the build day vs 84 on the next busiest day.
        # Also catch a smaller feed with at least five rows and half its dates on that day.
        spike = con.execute(
            """
            WITH counts AS (
                SELECT split_part(role_detail, ';', 1) AS source,
                       CASE WHEN validity_basis IS DISTINCT FROM 'snapshot'
                                  AND valid_from IN (SELECT unnest(?::DATE[]))
                            THEN valid_from END AS suspect_day,
                       count(*) AS hits
                FROM enforcement_claims
                WHERE relationship_type = 'enforcement_action_against'
                GROUP BY source, suspect_day
            )
            SELECT source, suspect_day, hits, sum(hits) OVER (PARTITION BY source) AS total
            FROM counts
            QUALIFY suspect_day IS NOT NULL AND (hits >= 100 OR (hits >= 5 AND hits * 2 >= total))
            ORDER BY hits DESC, source, suspect_day LIMIT 1
            """,
            [sorted(check_dates)],
        ).fetchone()
    if spike:
        source, day, hits, total = spike
        raise ValueError(
            f"Enforcement {source}: {hits}/{total} rows dated on build or capture day {day} "
            "without snapshot basis. Check source dates and mark undated listings as snapshots."
        )
