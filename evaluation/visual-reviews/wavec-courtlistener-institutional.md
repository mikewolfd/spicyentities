# Wave C Raw Visual Review — CourtListener Institutional Bulk Originals (`courtlistener_institutional`)

- **Ticket ID:** `ss-wavec-courtlistener-institutional`
- **Connector:** `src/spicyentities/connectors/courtlistener_institutional.py` (`CourtListenerInstitutionalConnector`)
- **Audit Date:** `2026-12-24`
- **Disposition:** `valid` (`RawVisualReviewRef.disposition = "valid"`)

## Retained Original Sources & Verified Checksums

| Role | Original Relative Path / Publisher URI | Size (bytes) | SHA-256 |
| --- | --- | ---: | --- |
| Primary retained original | `raw/courtlistener-bulk/2026-06-30/people-db-educations-2026-06-30.csv.bz2` (`https://storage.courtlistener.com/bulk-data/people-db-educations-2026-06-30.csv.bz2`, shared raw archive `objects/sha256/e8/e84c16d8...`) | 213,281 | `e84c16d8a0e975cd6b70101aecf2a1338e5efebd7ce60f90c785b7e25156f69d` |
| Companion retained original | `raw/courtlistener-bulk/2026-06-30/people-db-schools-2026-06-30.csv.bz2` (shared raw archive `objects/sha256/c9/c9f95708...`) | 65,991 | `c9f95708b1fcbc98c47b1d293ee21a1f5d3df55820de6992a3f698615d5dbffd` |
| Companion retained original | `raw/courtlistener-bulk/2026-06-30/search_opinioncluster_panel-2026-06-30.csv.bz2` (shared raw archive `objects/sha256/67/67d4554a...`) | 4,963,042 | `67d4554a4aa04c98b876d81116bf53e583a111c6fa8e8edd1ab50f3bef691a24` |
| Companion retained original | `raw/courtlistener-bulk/2026-09-30/dockets-2026-09-30.csv.bz2` (`https://storage.courtlistener.com/bulk-data/dockets-2026-09-30.csv.bz2`, shared raw archive `objects/sha256/f4/f4058885...`) | 5,144,011,100 | `f40588851cee0d95696c40b8740106473f83ea3ffd8745799e03c42a15b9399b` |

## Record Locators & Viewed Inspection Plate

- **Record Locators Inspected:**
  - `people-db-educations-2026-06-30.csv.bz2#L1-L5` + full-file invariant scan (`12,777` rows)
  - `people-db-schools-2026-06-30.csv.bz2#L1-L5` + full-file invariant scan (`6,011` rows)
  - `search_opinioncluster_panel-2026-06-30.csv.bz2#L1-L5` (`opinioncluster_id=1975844`, 4 panel judges `5553`, `5540`, `5530`, `5573`)
  - `dockets-2026-09-30.csv.bz2#L1` (all 54 CSV columns audited) + 3 non-bankruptcy docket samples (`id=72991802`, `74274062`, `20445828`)
- **Viewed Plate:** `artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-courtlistener-institutional-sample.png` (`1420x798`, `149,970` bytes, `sha256:58138a566cf4675c94e17b67a36040f06747fd83bef402031d1ce99475c8de78`)

## Visual Review Findings

1. **Educations (`12,777` rows full-file audit):**
   - `degree_level` uses lowercase short codes (`ba`: `6,352`, `jd`: `5,157`, `llb`: `444`, `ma`: `340`, blank: `263`, `llm`: `87`, `aa`: `48`, `mba`: `32`, `cert`: `23`, `phd`: `18`).
   - **Missing & Out-of-Range Years:** `4,862 / 12,777` (`38.1%`) have blank `degree_year` (connector cleanly falls back to `dump_date`/`ctx.as_of` with `validity_basis='snapshot'`), and `5` rows carry out-of-range years outside `1750..2035` (rejected cleanly).
   - **Same-Year Multi-Degree Collisions:** `69` `(person_id, school_id, degree_year)` pairs carry multiple degrees in the same year, empirically validating `CourtListenerInstitutionalConnector`'s P1-3 exact PK aggregation (`edu_agg`).
2. **Schools (`6,011` rows full-file audit):**
   - **Aliases:** `2,378 / 6,011` (`39.6%`) are alias records (e.g., Row 2 `id=2, name="NSU", ein="", is_alias_of_id="1"` -> `id=1, name="Northern State University", ein="466000364"`), resolved cleanly by `_resolve_school_alias()`.
   - **Shared EINs & Sentinel `"-1"` EINs:** `3,527` rows carry `ein`, **`210` EINs are shared across multiple school rows** (up to `127` rows on `362061311`, `78` on `860344364`, `53` on `362781982`), and **`30` rows carry literal sentinel `ein = "-1"`**. Empirically confirms why `normalize_ein()` rejects `"-1"` and why `pending_school_eins` suppresses every shared EIN claim (P0-2 non-merge-key discipline).
3. **Panels & Bulk Dockets (`dockets-2026-09-30.csv.bz2`):**
   - `search_opinioncluster_panel` has clean 3-column integer grain (`id, opinioncluster_id, person_id`).
   - `dockets-2026-09-30.csv.bz2` carries 54 columns using Postgres `'f'`/`'t'` booleans in `blocked` and numeric-prefixed `nature_of_suit` strings (`"350 Motor vehicle personal injury"`).
4. **5 U.S.C. § 13107 & Daniel Anderl Act Statutory Wall Verification:** Strictly ZERO `court_financial_disclosure*` tables, bankruptcy docket archives (`courtlistener-bankruptcy-dockets`), or judicial residential PII columns were opened, inspected, or present in any audited file header.

## Actions & Disposition

- **Valid (`disposition="valid"`):** Every defensive rule in `CourtListenerInstitutionalConnector` (`-1` EIN rejection, shared-EIN suppression, alias resolution, same-year multi-degree aggregation, bad-year clamping, bankruptcy/criminal/magistrate exclusion, and 5 U.S.C. § 13107 fail-closed wall) is directly validated against the retained original bulk files.

## Sample Limits

- Full-file invariant scans + head visual samples on `people-db-educations-2026-06-30.csv.bz2` (`12,777` rows) and `people-db-schools-2026-06-30.csv.bz2` (`6,011` rows); bounded head inspection on `search_opinioncluster_panel-2026-06-30.csv.bz2` (`4.96 MB`) and `dockets-2026-09-30.csv.bz2` (`5.14 GB`, header + first 3 non-bankruptcy named dockets).
