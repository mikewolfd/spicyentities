# Wave C Raw Visual Review — Federal LDA Lobbying Targets & Convictions (`lobbying_targets`)

- **Ticket ID:** `ss-wavec-lobbying-targets`
- **Connector:** `src/spicyentities/connectors/lobbying_targets.py` (`LobbyingTargetsConnector`)
- **Audit Date:** `2026-12-24`
- **Disposition:** `corrected` (`RawVisualReviewRef.disposition = "corrected"`)

## Retained Original Sources & Verified Checksums

| Role | Original Relative Path / Publisher URI | Size (bytes) | SHA-256 |
| --- | --- | ---: | --- |
| Primary retained original | `raw/lobbying-filings/lda_api_v1_filings_20260926_20261026.json` (`https://lda.gov/api/v1/filings/?filing_dt_posted_after=2026-09-26&filing_dt_posted_before=2026-10-26`, shared raw archive `objects/sha256/a1/a11b38c0...`) | 129,068 | `a11b38c0938fdf2aec029ddbc7911eae4a5174ca2245da843bc03ac891735cbf` |
| Companion retained original | `raw/lobbying-filings/lda_api_v1_filings_page_b.json` (shared raw archive `objects/sha256/5c/5ca09323...`) | 126,817 | `5ca0932357cd0356a94b51627ed278c1a72f76667c167d45a5d41d45235939a2` |
| Companion retained original | `raw/lobbying-filings/lda_api_v1_filings_page_c.json` (shared raw archive `objects/sha256/c9/c9384130...`) | 107,037 | `c9384130357d28bffae1549974b5496854cef91ca9877085d9ad1ae17d17454b` |

## Record Locators & Viewed Inspection Plate

- **Record Locators Inspected:**
  - `a11b38c0...#results[0..3]` (`filing_uuid`: `4c7ae27e-b134-4740-ae9b-9582b35587b2`, `50e0b960-c798-4c9e-ba71-6d4e2240ce69`, `6413df44-e662-4f5b-b36b-ea58435aeb20`, `3ab1e504-d174-4642-880f-c5d7c5512110`)
  - Aggregate audit across all 75 filings across the 3 retained Senate LDA API v1 JSON pages (`lobbying_activities[*].government_entities`, `filing_type`, `income`, `expenses`, `conviction_disclosures`)
- **Viewed Plate:** `artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-lobbying-targets-sample.png` (`1420x1038`, `201,715` bytes, `sha256:1e82ce7728f32db2f950580b74e7164eda76bef284ce9a8dbf0b5828eab97019`)

## Visual Review Findings

1. **Units & Monetary Fields:** `income` (outside lobbying firms, e.g. `ALCALDE & FAY` `"40000.00"`, `LIBERTY PARTNERS GROUP, LLC` `"50000.00"`) and `expenses` (in-house self-filers where `registrant.name == client.name`, e.g. `FLORIDA CRYSTALS CORPORATION` `"320000.00"`) are mutually exclusive USD decimal strings or JSON `null`. No-activity filings (`filing_type="Q3Y"`, e.g. `AMERICAN BANKERS ASSOCIATION SECURITIES ASSOCIATION`) carry `income: null`, `expenses: null`, and empty `lobbying_activities: []`.
2. **Aggregation Level & Filing Types:** Raw records are quarterly LD-2 filings (`Q3`: 65, `Q3Y`: 4, `3T`: 2, `3TY`: 2, `3A` amendment: 1, `RR` registration: 1 across the 75 sampled filings). Each filing embeds nested `lobbying_activities[*].government_entities` objects of shape `{"id": int, "name": str}`, validating why deduplicating via `lobbying_quarterly_profiles.selection_status = 'selected'` before unnesting is mandatory.
3. **Real Agency-Crosswalk Gap Caught Visually (`BUG`):**
   - Inspecting the actual `government_entities[*].name` distribution across 75 real filings revealed high-frequency Senate LDA labels that failed `resolve_agency_target()` when base `source/federal-agencies` was absent or used official Federal Register names:
     - `'Army, Dept of (Corps of Engineers)'` (6x) and `'Army, Dept of (Other)'` (1x): stripping trailing parenthetical yields `'army dept of'`, which was absent from `CURATED_FEDERAL_AGENCY_NAMES` (only `'department of the army'` was registered).
     - `'President of the U.S.'` (4x): absent from `CURATED_FEDERAL_AGENCY_NAMES` (only `'white house office'` and `'executive office of the president'` were registered).
     - `'Executive Office of the President (EOP)'` (7x): resolved via name fallback, while code `'EOP'` was missing from `CURATED_FEDERAL_AGENCY_SLUGS`.
   - Labels such as `'Council on Environmental Quality (CEQ)'` (2x) do not have a dedicated slug in `_federal_agencies.py`; they remain intentionally held in `review_queue` (`lda-target-agency-unmapped-held`) unless mapped in `source/federal-agencies` (zero fuzzy guessing).
4. **Statutory & Privacy-Wall Verification:** Strictly reads public Senate LDA disclosures (`registrant`, `client`, `lobbying_activities`, `conviction_disclosures`); zero `52 U.S.C. § 30111(a)(4)` campaign-donor or `5 U.S.C. § 13107` financial-disclosure inputs touched.

## Actions & Disposition

- **Corrected (`disposition="corrected"`):** Updated `src/spicyentities/connectors/_wavec_common.py` strictly using verified official slugs from `_federal_agencies.py`:
  - Added `"army dept of": ("federal_agencies", "army-department")`, `"navy dept of": ("federal_agencies", "navy-department")`, `"air force dept of": ("federal_agencies", "air-force-department")`, `"president of the u s": ("federal_agencies", "executive-office-of-the-president")`, and `"president of the united states": ("federal_agencies", "executive-office-of-the-president")` to `CURATED_FEDERAL_AGENCY_NAMES`.
  - Added `"EOP": "executive-office-of-the-president"` and `"EXIM": "export-import-bank"` to `CURATED_FEDERAL_AGENCY_SLUGS`.
  - Added regression tests in `tests/test_wavec_registry_and_walls.py`.

## Sample Limits

- Visually inspected 4 full raw JSON filing payloads plus the complete `government_entities` and `filing_type` census across 3 retained Senate LDA API v1 JSON pages (`75` filings, `2026-09-26..2026-10-26`).
- **Explicit Sample Gap (`conviction_disclosures`):** All 75 filings in the sampled standard quarterly pages had `conviction_disclosures: []` (0 conviction entries in the bounded sample; live DDK `lobbying_conviction_disclosures.parquet` has `1,609` historical rows). The connector's conviction extractor remains validated by unit tests and schema pins; any future raw conviction JSON capture should be appended here.
