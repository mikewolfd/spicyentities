# Wave C Raw Visual Review — Institutional FEC Campaign & Enforcement Bulk Originals (`fec_institutional`)

- **Ticket ID:** `ss-wavec-fec-institutional`
- **Connector:** `src/spicyentities/connectors/fec_institutional.py` (`FecInstitutionalConnector`)
- **Audit Date:** `2026-12-24`
- **Disposition:** `valid` (`RawVisualReviewRef.disposition = "valid"`)

## Retained Original Sources & Verified Checksums

| Role | Original Relative Path / Publisher URI | Size (bytes) | SHA-256 |
| --- | --- | ---: | --- |
| Primary retained original | `raw/fec-bulk/2024/independent_expenditure_2024.csv` (`https://cg-519a459a-0ea3-42c2-b7bc-fa1143481f74.s3-us-gov-west-1.amazonaws.com/bulk-downloads/2024/independent_expenditure_2024.csv`, shared raw archive `objects/sha256/23/23ac08e7...`) | 19,534,174 | `23ac08e7bbab001eece387ca1d3b7ac7783cede449974c93db82d39065cc6846` |
| Companion retained original | `raw/fec-bulk/2026/oppexp26.zip` (`oppexp.txt` pipe-delimited Operating Expenditures, shared raw archive `objects/sha256/30/30788d29...`) | 45,038,375 | `30788d29aebc89ba4be28f6158174ef768f8a209b7b587198c0afec3394967ce` |
| Companion retained header | `raw/fec-bulk/data_dictionaries/oppexp_header_file.csv` (shared raw archive `objects/sha256/74/74809562...`) | 247 | `7480956254f3034fda83dacd1099111df3586ded3f7acbf6253040867c318582` |
| Companion retained original (reused from Wave 2) | `raw/fec-bulk/lobbyist.csv` (Form 3L Lobbyist Registrations, shared raw archive `objects/sha256/06/06fdcf57...`) | 2,021,711 | `06fdcf57b448b3ef6d907e4136a67c91a88becbb7c0fad65f116d3af883c9b17` |
| Companion retained original (enforcement) | `raw/fec-legal/murs/4307/00000902.pdf` (`https://www.fec.gov/files/legal/murs/4307/00000902.pdf`, shared raw archive `objects/sha256/90/904dc360...`) | 264,585 | `904dc360a3051e96f2c77626e6ea1c558ad66f4753e6efe5546efda40b137d6a` |

## Record Locators & Viewed Inspection Plate

- **Record Locators Inspected:**
  - `independent_expenditure_2024.csv#L1-L5` (header + rows 1–4)
  - `oppexp26.zip::oppexp.txt#L1-L10000` (quantitative audit + targeted samples L1, L2, L10 `[IND]`, L35 `[MEMO_CD='X']`, L73 `[negative]`) paired with `oppexp_header_file.csv#L1`
  - `lobbyist.csv#L1-L3` (header + rows 1–2)
- **Viewed Plate:** `artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-fec-institutional-sample.png` (`1420x810`, `195,703` bytes, `sha256:8e2846af6b125537b19028aa2f3bcf2eccfc54e8f993a5c58f1521923d21b454`)

## Visual Review Findings

1. **Units & Date Formats:**
   - Schedule E `exp_amo` / `agg_amo` and Schedule B `TRANSACTION_AMT` are USD numeric strings (integers or decimals such as `"9000"`, `"3716.38"`, `"2.5"`, `"-50"`).
   - Date formats differ by bulk feed: `DD-MON-YY` (`"27-SEP-24"`, `"30-OCT-24"`) in `independent_expenditure_2024.csv` and `lobbyist.csv`, versus `MM/DD/YYYY` (`"03/28/2025"`) in `oppexp.txt` (normalized to ISO `DATE` in DDK `fec-query`).
2. **Real-Data Quirks Empirically Validating Connector Filters:**
   - **Leading whitespace & blank `exp_date` in Schedule E:** Row 1 (`C00866517`) has leading space in `spe_nam` (`" Go America PAC"`) and blank `exp_date=""` while `dissem_dt="30-OCT-24"` is populated — confirming why `TRIM(...)` and `COALESCE(expenditure_date, dissemination_date)` in `FecInstitutionalConnector` are essential.
   - **Presidential blank state & self-payee rows:** Presidential candidates (`P80000722`) have `can_office_state=""` and `can_office_dis="00"`. Row 3 shows a committee paying itself (`pay="1000 Women Strong PAC"`); safe because IE edges connect `fec_committee -> fec_candidate`.
   - **Operating Expenditures (`oppexp26.zip`, first 10,000 rows):**
     - **`2,992 / 10,000` (`29.9%`) carry `MEMO_CD = 'X'`** (e.g., L35 `TMA DIRECT, INC. $210`) — confirming pre-aggregation `memo_indicator <> 'X'` is mandatory to prevent double-counting.
     - **`1,028 / 10,000` (`10.3%`) have `ENTITY_TP = 'IND'`** (redacted on plate) and **`118` (`1.2%`) have `ENTITY_TP = 'CAN'`** — stripped cleanly by `_NON_VENDOR_ENTITY_TYPES`.
     - **`1,045 / 10,000` (`10.5%`) match payroll/salary/refund/reimbursement purposes**, and **`168 / 10,000` (`1.7%`) are non-positive amounts** (e.g., L73 `-$50 CALIFORNIA SECRETARY OF STATE`) — stripped cleanly before `GROUP BY`.
3. **52 U.S.C. § 30111(a)(4) Statutory Wall Verification:** Strictly ZERO donor, receipt, individual contributor, Schedule A (`itcont`, `indiv`), inaugural donation, bundler, or intercommittee contribution files were opened, inspected, or referenced.

## Actions & Disposition

- **Valid (`disposition="valid"`):** All connector filters (`memo_indicator <> 'X'`, `amount > 0`, `IND`/`CAN` exclusion, payroll/refund exclusion, `COALESCE(expenditure_date, dissemination_date)`, and strict `^C[0-9]{8}$` / `^[HSP][0-9][A-Z0-9]{2}[0-9]{5}$` grammars) match observed raw publisher files without defects.

## Sample Limits

- Visually inspected rows 1–4 of `independent_expenditure_2024.csv` (`19.5 MB`), rows 1–2 of `lobbyist.csv` (`2.0 MB`), and an empirical 10,000-row scan plus targeted edge-case rows of `oppexp26.zip::oppexp.txt` (`45.0 MB`).
- **Explicit Local-Retention Gap:** Raw bulk `CommunicationCosts_2024.csv` and `ElectioneeringComm_2024.csv` files were not retained in the local raw object store (their DDK tables `fec_communication_costs.parquet` `25,716` rows and `fec_electioneering_communications.parquet` `1,697` rows are schema-verified via `publication.v2.json` and unit-tested).
