# Wave C Raw Visual Review — IRS Form 990 Schedule I & 990-PF Grants (`irs990_grants`)

- **Ticket ID:** `ss-wavec-irs990-grants`
- **Connector:** `src/spicyentities/connectors/irs990_grants.py` (`Irs990GrantsConnector`)
- **Audit Date:** `2026-12-24`
- **Disposition:** `corrected` (`RawVisualReviewRef.disposition = "corrected"`)

## Retained Original Sources & Verified Checksums

| Role | Original Relative Path / Publisher URI | Size (bytes) | SHA-256 |
| --- | --- | ---: | --- |
| Primary retained original | `raw/irs-form990/2023_TEOS_XML_01A.zip` (IRS TEOS Form 990 bulk XML archive; shared raw archive `objects/sha256/7c/7c23a1be...`) | 123,052,879 | `7c23a1be7eca07a7d1c00088369df03fa308fef6f3ba54fae762cc71bed78452` |

## Record Locators & Viewed Inspection Plate

- **Record Locators Inspected:**
  - Form 990 Schedule I (`<IRS990ScheduleI><RecipientTable>`):
    - `2023_TEOS_XML_01A/202300109349300315_public.xml` (Filer EIN `952018760`, `NARRAMORE CHRISTIAN FOUNDATION INC`, `TaxYr=2021`, `TaxPeriodBeginDt=2021-07-01`, `TaxPeriodEndDt=2022-06-30`, 3 grant rows)
    - `2023_TEOS_XML_01A/202300109349300320_public.xml` (Filer EIN `363225673`, `GREATER ORGANIZATION FOR LESS FORTUNATE`, `TaxYr=2021`, `2021-07-01..2022-06-30`, 2 grant rows)
  - Form 990-PF (`<IRS990PF><GrantOrContributionPdDurYrGrp>`):
    - `2023_TEOS_XML_01A/202300109349100000_public.xml` (Filer EIN `363781852`, `JOSEPH C BELDEN FOUNDATION`, `TaxYr=2021`, 1 grant row)
    - `2023_TEOS_XML_01A/202300109349100005_public.xml` (Filer EIN `452590105`, `Marriott Daughters Foundation`, `TaxYr=2021`, `2021-09-01..2022-08-31`, 1 grant row)
    - `2023_TEOS_XML_01A/202300109349100205_public.xml` (Filer EIN `742300129`, `VELMA LEE & JOHN HARVEY ROBINSON CHARITABLE FOUNDA`, `TaxYr=2021`, `2021-10-01..2022-09-30`, 44 grant rows)
- **Viewed Plate:** `artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-irs990-grants-sample.png` (`1420x732`, `166,142` bytes, `sha256:5f370d3446a3d7dc0ab1b7951ce50f24b7ce4e85b2aa80f17e5c24744da32209`)

## Visual Review Findings

1. **Units & Monetary Fields:** `CashGrantAmt`, `NonCashAssistanceAmt`, and Form 990-PF `Amt` are whole-dollar integer USD strings (`"100000"`, `"52112"`, `"5491710"`), with no decimal cents. `NonCashAssistanceAmt` is either `"0"` (`202300109349300315_public.xml`) or omitted completely (`202300109349300320_public.xml`).
2. **Aggregation Level & Temporal Grain:** Each XML `<RecipientTable>` / `<GrantOrContributionPdDurYrGrp>` element is a single grant line item inside an organization's annual tax return. Critically, the `2023` TEOS submission batch (`submission_year=2023`) contains `TaxYr=2021` returns whose fiscal periods span two calendar years (`2021-07-01..2022-06-30`, `2021-09-01..2022-08-31`), confirming why joining `irs990_filings.tax_year` and `tax_period_begin`/`tax_period_end` in `Irs990GrantsConnector` is required to avoid 2-year temporal drift.
3. **Missing Values, Truncation & Schema Divergence (Form 990-PF):**
   - **Form 990-PF omits `RecipientEIN` entirely in the IRS XML schema:** Every sampled Form 990-PF `<GrantOrContributionPdDurYrGrp>` lacks a `RecipientEIN` element. Raw 990-PF rows therefore require an upstream corroborated recipient-EIN enrichment table (`irs990_pf_grants`) before org-to-org `granted_to` edges can be emitted.
   - **Placeholder Recipient Text in Raw 990-PF Filings (Visual Catch):** `202300109349100000_public.xml` places `"SEE SCHEDULE ATTACHED"` (`$46,162`) inside `RecipientPersonNm`, and `202300109349100005_public.xml` places `"SEE STATEMENT"` (`$5,491,710`) inside `RecipientBusinessName`.
   - **Filer Name Truncation:** IRS `<Filer><BusinessNameLine1Txt>` truncates long foundation names at 50 characters (`"VELMA LEE & JOHN HARVEY ROBINSON CHARITABLE FOUNDA"`). Note also that `<ReturnHeader><PreparerFirmGrp>` carries the accounting firm's `<BusinessNameLine1Txt>` alongside `<Filer>`, so upstream parsers must anchor strictly on `<Filer>`.
   - **Tag Drift on `RecipientPersonNm`:** Form 990-PF filers frequently enter organizations (e.g., `"Baptist General Conv of Texas"`, `"First Baptist Church"`) inside `<RecipientPersonNm>`. The connector's strict `_PERSON_XML_FIELDS_SQL` exclusion conservatively drops `RecipientPersonNm` rows so zero natural-person scholarship/assistance recipients can leak.
4. **Statutory & Privacy-Wall Verification:** Strictly org-to-org only (both valid non-placeholder 9-digit grantor EIN and recipient EIN required); zero individual recipient columns admitted; zero `52 U.S.C. § 30111(a)(4)` donor or `5 U.S.C. § 13107` disclosure tables touched; Tier-2 anchor keyed on `irs990-org:<sha16(ein|norm_name)>` (never bare EIN).

## Actions & Disposition

- **Corrected (`disposition="corrected"`):** Added `"see statement"`, `"see schedule attached"`, `"see attached"`, `"see attached schedule"`, and `"see attached statement"` to `NATURAL_PERSON_ORG_PLACEHOLDERS` in `src/spicyentities/connectors/_wavec_common.py` (with regression test in `tests/test_wavec_registry_and_walls.py`) so IRS attachment-pointer strings are never minted as Tier-2 organizations.
- **Documented Upstream Scope Limit:** Raw IRS Form 990-PF XML does not carry `RecipientEIN`; PF grant edges emit only when a pinned `irs990_pf_grants` input carries corroborated 9-digit recipient EINs.

## Sample Limits

- Visually inspected 5 complete XML filings (2 Form 990 Schedule I with 5 grant entries + 3 Form 990-PF with 46 grant entries) out of `21,513` XML files inside retained `2023_TEOS_XML_01A.zip`, paired with DDK `irs-form990` catalog metadata (`5,385,429` grant rows across multi-year batches).
