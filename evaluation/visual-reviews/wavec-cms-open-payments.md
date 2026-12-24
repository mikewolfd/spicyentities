# Wave C Raw Visual Review — CMS Open Payments (Hospitals & Manufacturers) & Part B (`cms_open_payments`)

- **Ticket ID:** `ss-wavec-cms-open-payments`
- **Connector:** `src/spicyentities/connectors/cms_open_payments.py` (`CmsOpenPaymentsConnector`)
- **Audit Date:** `2026-12-24`
- **Disposition:** `valid` (`RawVisualReviewRef.disposition = "valid"`)

## Retained Original Sources & Verified Checksums

| Role | Original Relative Path / Publisher URI | Size (bytes) | SHA-256 |
| --- | --- | ---: | --- |
| Primary retained original | `raw/cms-open-payments/openpayments_teaching_hospitals_217ad1a7.json` (`https://openpaymentsdata.cms.gov/api/1/datastore/query/217ad1a7-b659-41f6-8159-c41b73f47de...`, shared raw archive `objects/sha256/4c/4c38e4e3...`) | 267,346 | `4c38e4e3ff1aa44eea91b97e2ecab1c7911e27fce0fc86e24cc0e1deb8de5db9` |
| Companion retained original | `raw/cms-open-payments/openpayments_entities_d5762bed.json` (`https://openpaymentsdata.cms.gov/api/1/datastore/query/d5762bed-26ca-4035-91c9-9d67297dc77...`, shared raw archive `objects/sha256/98/98a4ab5c...`) | 364,781 | `98a4ab5c8bcb2023b0ff82605f9982a3ce05cdbaa9cd63fc58fabd7e8aba2e39` |
| Companion retained original | `raw/cms-part-b/part-b-page-0.body` (`https://data.cms.gov/data-api/v1/dataset/f48ced88-541a-4c51-947b-149197e5eaf3/data`, shared raw archive `objects/sha256/57/57b85ce6...`) | 1,197,875 | `57b85ce6d4c882b469440df498f4cf559fbbacce25b668c97d2b66ca7d6b4420` |
| Companion retained original | `raw/cms-part-b/manufacturers-xlsx.body` (CMS Medicare Part B Brand, Generic and Manufacturer Information XLSX, shared raw archive `objects/sha256/e8/e8dc0b0a...`) | 217,162 | `e8dc0b0a0c24bd9adcc7867194a702e96b8c4b0bfcb3ac95c079f26ffc4bf922` |

## Record Locators & Viewed Inspection Plate

- **Record Locators Inspected:**
  - Teaching Hospitals JSON `4c38e4e3...#results[0..3]` (`record_number`: `19651` `SLIDELL MEMORIAL HOSPITAL` CCN `190040`, `19691` `HIGHLAND MEDICAL CENTER` CCN `190041`, `19731` `TOURO INFIRMARY` CCN `190046`, `19771` `LAKE CHARLES MEMORIAL HOSPITAL` CCN `190060`)
  - Reporting Entities JSON `98a4ab5c...#results[0..2]` (`amgpo_making_payment_id`: `100000196819` `GRAMERCY EXTREMITY ORTHOPEDICS LLC`, `100000196820` `EMD SERONO RESEARCH & DEVELOPMENT INSTITUTE, INC.`, `100000196828` `BIEDERMANN MOTECH, INC.`)
  - Part B Drug Spending JSON `57b85ce6...#[0]` (`HCPCS_Cd="90371"`, `Brnd_Name="HyperHEP B*"`)
  - Part B Manufacturers XLSX `e8dc0b0a...#Manufacturer Summary!R4:R8`
- **Viewed Plate:** `artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-cms-open-payments-sample.png` (`1420x846`, `188,395` bytes, `sha256:28514382383ea11dde88e87e99aa5f4f4034907d4e9c5a21c34aeea2cdcae4b7`)

## Visual Review Findings

1. **Units & Monetary Precision:** Open Payments totals (`general_total_payment`, `research_total_payment`, `total_amount_general`, `total_amount_research`) are USD decimal strings to 2 decimal places (`"2894.50"`, `"127028.54"`, `"1353404.66"`); transaction counts (`general_total_transactions`, `trans_general_teachinghospital`) are integer strings; `program_year` is a 4-digit calendar year (`"2024"`).
2. **Identifiers & Missing Values:**
   - Teaching hospital summaries provide 6-character `teaching_hospital_ccn` (`"190040"`) and institutional business addresses, with **no NPI field** on the summary endpoint (`npi` is properly nullable in `CmsOpenPaymentsConnector`).
   - Reporting entities provide 12-digit `amgpo_making_payment_id` (`"100000196819"`), cleanly matching `^cms-amgpo:[A-Za-z0-9_-]{1,32}$`.
3. **Upstream Truncation & Formatting Quirks (Documented Source Determination):**
   - **CMS Part B Manufacturers XLSX truncates manufacturer names to ~15 characters upstream:** Visually verified verbatim in `Manufacturer Summary!R5:R8` (`"Grifols Therape"`, `"Adma Biologics,"`, `"Biotest Pharm"`). Because `CmsOpenPaymentsConnector` never bare-name merges manufacturers and requires corroborated `(exact_name, state)` within `{"sam", "sec"}` before spine-linking, truncated Part B manufacturer strings safely remain isolated as `org_mention` without risking false-positive merges.
   - **Part B Brand Name Footnote Asterisks:** `part-b-page-0.body` appends `"*"` to brand/generic names (`"HyperHEP B*"`); not used as entity keys.
4. **Clinician Privacy-Wall & Non-Merge-Key Verification:** Zero physician, clinician, or non-physician-practitioner raw payloads were inspected or read. `cms_ccn` is strictly non-primary and never used as an anchor or merge key (`cms-hosp-op:<sha16(ccn|norm_name)>`).

## Actions & Disposition

- **Valid (`disposition="valid"`):** All connector invariants (clinician exclusion, nullable NPI, CCN non-merge-key isolation, and safe `org_mention` handling of CMS's 15-char truncated Part B manufacturer names) are empirically validated against retained original publisher bytes.

## Sample Limits

- Visually inspected bounded samples from 4 retained original CMS publisher files: 4 of 500 Teaching Hospital summary rows (`4c38e4e3...`), 3 of 500 Reporting Entity rows (`98a4ab5c...`), Part B Drug Spending record 0 of 799 (`57b85ce6...`), and rows 4–8 of `Manufacturer Summary` in `manufacturers-xlsx.body` (`e8dc0b0a...`).
- **Explicit Scope Note:** Detailed transaction-level manufacturer-to-hospital pair CSVs (`cms_open_payments_hospital_payments`) are not retained locally; the summary and Part B tables are covered directly by the retained originals above.
