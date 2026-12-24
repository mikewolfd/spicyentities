# Wave C Raw Visual Review — Regulations.gov Rulemaking Comments (`rulemaking_comments`)

- **Ticket ID:** `ss-wavec-rulemaking-comments`
- **Connector:** `src/spicyentities/connectors/rulemaking_comments.py` (`RulemakingCommentsConnector`)
- **Audit Date:** `2026-12-24`
- **Disposition:** `corrected` (`RawVisualReviewRef.disposition = "corrected"`)

## Retained Original Sources & Verified Checksums

| Role | Original Relative Path / Publisher URI | Size (bytes) | SHA-256 |
| --- | --- | ---: | --- |
| Primary retained original | `raw/regulations-mirrulations/ACF-2026-0595-36558.json` (Mirrulations `raw-data/ACF/ACF-2026-0595/text-ACF-2026-0595/comments/ACF-2026-0595-36558.json`, shared raw archive `objects/sha256/ba/babc0f38...`) | 2,408 | `babc0f388c2efe539deb285f9580c9dd31589e5f9c9f64639cea1a90c4165749` |
| Companion retained original (corp) | `raw/regulations-mirrulations/ACF-2026-0595-37694.json` (shared raw archive `objects/sha256/4d/4d092514...`) | 2,363 | `4d0925148faf38c731d6a96088b01cedf48e56dac1f07dee8a88f1cf346b7ad6` |
| Companion retained original (corp) | `raw/regulations-mirrulations/ACF-2026-0595-33088.json` (shared raw archive `objects/sha256/8e/8e1c929b...`) | 3,685 | `8e1c929b4e3a460b6940643b6289e91c2d9a718d4697bd294c082ed1145e306f` |
| Companion retained original (API v4) | `https://api.regulations.gov/v4/comments/CFTC-2026-0595-0006` (shared raw archive `objects/sha256/f8/f85fa489...`) | 2,327 | `f85fa4897bc4600c9f8453c7f5f477cf20ef1968c6a25e9e4ead4f00f515f0c0` |
| Companion retained original (API v4) | `https://api.regulations.gov/v4/comments/ODNI-2009-0003-0002` (shared raw archive `objects/sha256/e1/e1bdf658...`) | 2,240 | `e1bdf658057279ed4dca8fd6f7e17022e2ba1335bf21eec3cf31aed3c3861ff1` |
| Companion retained original (privacy control, redacted) | `raw/regulations-mirrulations/ACF-2026-0595-30061.json` (shared raw archive `objects/sha256/65/655d0aec...`) | 2,688 | `655d0aec7043bdeaafde468a90b945bce3ab330b3a3ef5ff2695c89e3788a291` |

## Record Locators & Viewed Inspection Plate

- **Record Locators Inspected:**
  - `ACF-2026-0595-36558.json#data.attributes` (`organization = "Sunbelt Human Advancement Resources, Inc. (SHARE)"`)
  - `ACF-2026-0595-37694.json#data.attributes` (`organization = "Boston Children's Hospital"`)
  - `ACF-2026-0595-33088.json#data.attributes` (`organization = "Community Organizing and Family Issues (COFI) and POWER-PAC Illinois"`)
  - `CFTC-2026-0595-0006#data.attributes`, `ODNI-2009-0003-0002#data.attributes`, and redacted individual comment `ACF-2026-0595-30061.json#data.attributes`
- **Viewed Plate:** `artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-rulemaking-comments-sample.png` (`1420x768`, `171,159` bytes, `sha256:4e6dbd0bde2e4f76b6f8b35df5b00901ba680130cf15d15c3073aac6064047a4`)

## Visual Review Findings

1. **Units, Timestamps & Grain:** Each JSON document represents one Regulations.gov public comment (`data.type = "comments"`, `data.id = "<AGENCY>-<YYYY>-<NNNN>-<SEQ>"`). Dates (`postedDate`, `receiveDate`) are ISO-8601 UTC timestamps (`"2026-10-06T04:00:00Z"`, `"2009-09-03T04:00:00Z"`), matching `RulemakingCommentsConnector`'s `SUBSTRING(..., 1, 10)` date extraction.
2. **Missing Values & Null Handling:**
   - `stateProvinceRegion`, `submitterRep`, `city`, and `zip` are `null` on all 3 corporate comment JSONs inspected (`ACF-2026-0595-36558/37694/33088`), confirming why `org_mention` fallback (strictly gated by `has_corporate_or_institutional_marker`) is needed when domicile state is absent (never bare-name merging into the base spine!).
   - `docketId` can be `null` on legacy comments (`ODNI-2009-0003-0002`), confirming why `COALESCE(NULLIF(d.agency_code, ''), NULLIF(c.agency_code, ''), '')` is essential.
3. **Agency Code Crosswalk Catch:** `ODNI-2009-0003-0002` carries `agencyId = "ODNI"`, which existed in `_federal_agencies.py` (`"national-intelligence-office-of-the-national-director"`) but was absent from `CURATED_FEDERAL_AGENCY_SLUGS`. Meanwhile `agencyId = "ACF"` (Administration for Children and Families) is not a top-level slug in `_federal_agencies.py`; when not supplied by `source/federal-agencies`, it is held safely in `review_queue` (`reg-comments-agency-unmapped-held`) without fuzzy guessing.
4. **Natural-Person Privacy Wall Verification:** Raw individual comment JSONs (`ACF-2026-0595-30061.json`, `ODNI-2009-0003-0002`) carry `organization: null` while populating personal `firstName`/`lastName`. Those personal fields are redacted from the plate/report and are NEVER selected in `RulemakingCommentsConnector`'s DuckDB SQL; blank-org rows are dropped 100% before leaving DuckDB.

## Actions & Disposition

- **Corrected (`disposition="corrected"`):** Added `"ODNI": "national-intelligence-office-of-the-national-director"` to `CURATED_FEDERAL_AGENCY_SLUGS` in `src/spicyentities/connectors/_wavec_common.py` (with unit regression test).

## Sample Limits

- Visually inspected 6 retained Regulations.gov v4 / Mirrulations raw comment JSON payloads (3 corporate-org submissions + 3 blank-org/individual privacy controls) out of `27.24M` total comments in the live DDK corpus.
- **Explicit Sample Limit (`submitterRep`):** All 6 retained comment JSONs inspected had `submitterRep: null`; law-firm representation extraction (`represented_commenter`) remains validated against the live `comment_attributes.parquet` schema and strict `is_likely_law_firm()` unit tests.
