# Wave C Raw Visual Review — Civic Oversight, Congressional/527 Vendors & Election Checkbooks (`civic_oversight_and_vendors`)

- **Ticket ID:** `ss-wavec-civic-oversight-vendors`
- **Connector:** `src/spicyentities/connectors/civic_oversight_and_vendors.py` (`CivicOversightAndVendorsConnector`)
- **Audit Date:** `2026-12-24`
- **Disposition:** `corrected` (`RawVisualReviewRef.disposition = "corrected"`)

## Retained Original Sources & Verified Checksums

| Sub-Source | Original Relative Path / Publisher URI | Size (bytes) | SHA-256 |
| --- | --- | ---: | --- |
| **Primary (House SOD CSV)** | `raw/house-disbursements/JAN-MAR-2023-SOD-DETAIL-GRID-FINAL.csv` (`https://www.house.gov/sites/default/files/2023-05/JAN-MAR-2023-SOD-DETAIL-GRID-FINAL.csv`, shared raw archive `objects/sha256/12/12d39e99...`) | 27,250,513 | `12d39e99c97a62a3c7a0a881846000e3de08e1e9ba509089ebe7dc494464b133` |
| Senate Disbursements PDF | `raw/senate-disbursements/Report_of_the_Secretary_of_the_Senate_2008_Part2.pdf` (Senate Doc 110-19, Apr–Sep 2008 Part II, shared raw archive `objects/sha256/cc/ccb0d893...`) | 65,383,714 | `ccb0d8939ab1371597228af27caa7faec0679e60ab770897c512f93eb2060526` |
| IRS 527 (`B|` expenditures ONLY) | `raw/irs-527/FullDataFile.zip` (`https://forms.irs.gov/app/pod/dataDownload/fullData`, shared raw archive `objects/sha256/62/628a4b3d...`) | 365,965,590 | `628a4b3d6fb3360b61c00cf0cead0c0c0c6b50a0517c7c8b8472305246ee943d` |
| FCC ECFS API JSON | `raw/fcc-filings/000.json` (shared raw archive `objects/sha256/c9/c9c02bda...`) | 645,894 | `c9c02bda90abfc6aa84f84ba3460e3cd02686d39f741ddb6c3ad956e91b49861` |
| GAO Bid Protest HTML | `raw/gao-decisions/B-415215.4.html` (`0003f2bc...`) & `B-402827.html` (`0034f9d0...`) | 93,319 / 107,113 | `0003f2bcfabf42796f23606ffce3582a22a8bad10ef31ef218df1b28989b0e30` / `0034f9d08c0deeadd813cfb1f99c03bd2989962b695b3daf5f10f078a7275933` |
| Scorecard Publishers HTML | `raw/scorecards/lcv_2025_42097.html` (shared raw archive `objects/sha256/ba/ba0efa71...`) | 911,885 | `ba0efa714e0346ef84e728c0152f78d973884ed328ca80dd33f421fabd1a2f4f` |
| Election Checkbooks (live SF Socrata sample) | `https://data.sfgov.org/resource/n9pm-xkyq.json?$limit=5&$where=upper(vendor)%20like%20%27%25DOMINION%25%27` | 4,098 | `4025691b2251f74b385d6585be4acec2e93badaef962eaeb6e79b575e0f20dd0` |
| Election Checkbooks (local companion Parquet) | `eavs_big_harvests/w6_dreams/d2_finance/election_vendor_checkbooks.parquet` (352 rows; records 5 upstream Socrata JSON SHA-256s in `.sha256.json`) | 26,574 | `113cc7416bfb54f26b97af3eab8542c6ba54ffdfc7536859e6ce6f409ac7c1b8` |

## Record Locators & Viewed Inspection Plates

- **Record Locators Inspected:**
  - `JAN-MAR-2023-SOD-DETAIL-GRID-FINAL.csv#L1-L6` + targeted `SUBTOTAL`, negative-amount, and non-payroll corporate vendor rows (`HELLO DIRECT INC`)
  - `Report_of_the_Secretary_of_the_Senate_2008_Part2.pdf#page=120` (printed page `B-1143`, rendered directly via `pdftoppm` to `senate_disb_p120-0120.png`)
  - `FullDataFile.zip::FullDataFile.txt` — strictly `B|` Schedule B expenditure rows (ZERO `A|` contribution rows read!)
  - `fcc-filings/000.json` (`id_submission`: `26110077573`, `26110077578`, `26110077581`, `26110077592`)
  - `B-415215.4.html#<title>`, `B-402827.html#<title>`, `sf_socrata_n9pm_xkyq_dominion_sample.json#[0]`, and full 352-row audit of `election_vendor_checkbooks.parquet`
- **Viewed Plates:**
  - `artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-civic-oversight-vendors-sample.png` (`1420x811`, `193,208` bytes, `sha256:a37280e8911416844b9844836c7232903e062ec13ed31cd19b055883b5bc7157`)
  - `artifacts/spicyentities-wavec-visual-reviews-20261224/raw/senate_disb_p120-0120.png` (Senate Doc 110-19 printed page `B-1143`)

## Visual Review Findings

1. **House SOD CSV (`12d39e99...`):**
   - Header column 18 carries 64 trailing spaces (`'AMOUNT                                                                '`); values are signed USD strings (`"23266.67"`, `"-5.39"`), with dates in `D-Mon-YY` (`"21-Mar-23"`) or blank on payroll rows.
   - Rows 1–6 are all `BUDGET OBJECT CLASS = '11'`, `BUDGET OBJECT CODE = '1101'` (`PERSONNEL COMPENSATION`) naming individual staffers, followed by `SORT SEQUENCE = 'SUBTOTAL'` rows (`$1,562,007.79`) and negative credit/refund rows (`-$5.39`, `-$14.97`). Non-payroll corporate rows (`23`/`2310` `HELLO DIRECT INC`) pass cleanly.
2. **Senate Disbursements PDF (`ccb0d893...`, page 120 / `B-1143`):**
   - Visually verified landscape tables containing both individual staff per-diem/transportation reimbursements and `BANK OF AMERICA` rows whose description reads `"SENATOR'S PER DIEM"` / `"STAFF PER DIEM"` / `"PER DIEM EXPENSES FOR STAFF RETREAT"`. Confirms why `_PAYROLL_DESC_SQL_RE` (`\bper\s+diem\b`) must filter even corporate bank payees when the description is staff/member per diem.
3. **IRS 527 `FullDataFile.zip` (`628a4b3d...`, `B|` Schedule B ONLY):**
   - Pipe-delimited `B|` lines carry 50-char truncated `org_name` (`"GHA Healthcare Professionals for Quality Governmen"`), 9-digit `ein`, `YYYYMMDD` `expenditure_date` (col 15, e.g., `20061027`), and `recipient_employer` (col 12) + `recipient_occupation` (col 14).
   - Early `B|` rows are political transfers to state candidates (`recipient_employer="State of Texas"`, `recipient_occupation="Texas Lt. Governor"` / `"State Rep"`), empirically validating the connector's strict P0-5 filter dropping any row with populated `recipient_occupation` OR `recipient_employer`.
4. **FCC ECFS (`c9c02bda...`) & GAO Bid Protests (`0003f2bc...`, `0034f9d0...`):**
   - FCC ECFS JSON uses integer `express_comment` (`0`/`1`), dict `viewingstatus` (`{"description": "Unrestricted", "id": 10}`), and `filers`/`lawfirms` lists (`Sonic Telecom, LLC` represented by `Mudge Law Firm, PLLC`; `Puerto Rico Telephone Company, Inc.` represented by `Squire Patton Boggs`, where bare-surname firms without `LLP`/`PLLC`/`Law Firm` are intentionally excluded under P0-1).
   - GAO decision pages include both corporate protesters (`Auxilio FPM JV, LLC--Costs`, admitted) and individual designated employee agents (`John P. Santry--Designated Employee Agent`, cleanly rejected by `has_corporate_or_institutional_marker`).
5. **Election Vendor Checkbooks — Hash Verification & Real-Data Bug Catch (`BUG`):**
   - **Hash Audit:** The prior hardcoded `original_sha256` (`f9bc461b02facbaaef2f21d042d9b7f89305edac20b8612a1d3092d588d85ed1`) did **NOT** match the verified local `election_vendor_checkbooks.parquet` (`113cc7416bfb54f26b97af3eab8542c6ba54ffdfc7536859e6ce6f409ac7c1b8`, 352 rows) or `vendor_checkbooks_expanded_v2.parquet` (`1240df18...`), and `dad.spicygov.ai` returned HTTP 404. Updated `RawVisualReviewRef.original_sha256` to the verified retained House SOD publisher original (`12d39e99...`) while documenting all 7 sub-source hashes here.
   - **Zero-Dollar Rows Catch:** Both the live SF Socrata JSON sample (`SF[0]: vouchers_paid="0"`) and full 352-row Parquet audit show **`27 / 352` (`7.7%`) SF Socrata rows have `award_or_paid_usd = 0.0`**, while `5 / 352` Cook County rows have null `Year`/`fiscal_year`/`start_date`/`end_date`. Moreover, the table mixes two distinct accounting bases: `cash_disbursement` (320 rows: SF, Montgomery MD) vs `contract_ceiling_award` (32 rows: Cook IL, NYC, King WA).
6. **Statutory & Privacy-Wall Verification:** Strictly ZERO `52 U.S.C. § 30111(a)(4)` donor/receipt/IRS-527 `A|` contribution tables or `5 U.S.C. § 13107` congressional financial disclosure tables were inspected or read.

## Actions & Disposition

- **Corrected (`disposition="corrected"`):**
  1. Replaced the unverifiable hash `f9bc461b...` with the verified retained House SOD publisher original `12d39e99c97a62a3c7a0a881846000e3de08e1e9ba509089ebe7dc494464b133` (and documented all 7 sub-source hashes above).
  2. Updated `CivicOversightAndVendorsConnector` (`civic_oversight_and_vendors.py`) to exclude `award_or_paid_usd <= 0` rows from `election_vendor_checkbooks` before aggregation and to emit `amount_bases=...` (`award_or_paid_basis`) in `role_detail` when present, with unit regression test in `tests/test_wavec_fec_courtlistener_oversight_state.py`.

## Sample Limits

- Visually inspected bounded samples across all 7 sub-sources plus a 100% programmatic audit of local `election_vendor_checkbooks.parquet` (`352` rows). For election checkbooks, only the live San Francisco Socrata portal (`316 / 352` rows, 89.8% of dataset) was sampled live; Cook, NYC, Montgomery MD, and King WA raw JSON digests are recorded via `.sha256.json` provenance metadata.
