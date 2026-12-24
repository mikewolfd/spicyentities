# Wave C Raw Visual Review — 6-State Lobbying & Senate Privately Sponsored Travel (`state_lobbying_and_travel`)

- **Ticket ID:** `ss-wavec-state-lobbying-travel`
- **Connector:** `src/spicyentities/connectors/state_lobbying_and_travel.py` (`StateLobbyingAndTravelConnector`)
- **Audit Date:** `2026-12-24`
- **Disposition:** `corrected` (`RawVisualReviewRef.disposition = "corrected"`)

## Retained Original Sources & Verified Checksums

### Part A — U.S. Senate Privately Sponsored Travel (Live Official Publisher Originals)

| Role | Original Relative Path / Publisher URI | Size (bytes) | SHA-256 |
| --- | --- | ---: | --- |
| Primary retained original | `raw/senate-travel/giftruledata.zip` (`https://giftrule-disclosure.senate.gov/media/giftruledownloads/giftruledata.zip`, containing `giftrule.xml` `825,156` B, `2,000` travel records) | 95,843 | `edff153e26ed2f57b783492884214eb97bfbdcd75e1427f82168e21c758e6000` |
| Companion linked Member RE-3 PDF | `https://giftrule-disclosure.senate.gov/media/2023/7BjNuKvaSUiUS5IUnAYCKw.pdf` (2-page scanned Member Reimbursed Travel amendment filing) | 5,464,546 | `e28fc64e1478156c190e5e9eaf68647a003b1a4fa0d298f1b61a306031a36ef0` |

### Part B — Frontier 1 6-State Lobbying Originals (Reused from `VISUAL-REVIEW-F1.md`, Full On-Disk SHA-256 Re-Verified)

| State / Source | Retained Raw File | Size (bytes) | Verified Full SHA-256 |
| --- | --- | ---: | --- |
| WA PDC (`xhn7-64im`) | `state_lobbying/wa/wa_xhn7-64im.csv` | 24,681,013 | `6e4d62cd7f3f79525ec82976ab2af98bc13e41812e877faedac1f26d0392fd5e` |
| WA PDC (`ef7g-tyg8`, L-7 dual emp) | `state_lobbying/wa/wa_ef7g-tyg8.csv` | 26,397 | `df2b3f36ff4d51ff4e414c67a1c792a81650209f105cb507c1587ec30fa9cd7d` |
| WA PDC (`biux-xiwe`) | `state_lobbying/wa/wa_biux-xiwe.csv` | 645,421 | `d1d2eb7a95e7a06e63a6fb6c5733cb94d5609c0715b854ac3fab769ae47418c1` |
| CO SOS (`vp65-spyn`) | `state_lobbying/co/co_vp65-spyn.csv` | 32,982,083 | `5cdbb586f2faff41c4659759ac4f123a51d08f42e71a627f0dc6f5de6d397f94` |
| CO SOS (`yk7f-aegj`) | `state_lobbying/co/co_yk7f-aegj.csv` | 28,266,536 | `257cdf716845166d92aefb6a2715d087661f7f34e34c5edf32573722d6c15c34` |
| MN CFB (`ActiveLobbyists`) | `state_lobbying/mn/ActiveLobbyists-LobbyistInformation-Lobbying.csv` | 388,154 | `1d2d255112ad08f59bc134a96d16117c8e35ba15b66f75409701be06b66f4817` |
| MN CFB (`PrincipalExpenditures`) | `state_lobbying/mn/PrincipalExpenditures-2009-Present-PrincipalExpenditures-Lobbying.csv` | 15,826,612 | `a442fede1189233aed6fe0e5373d09dbb10179987e131c601a36b71ef3b9306c` |
| TX TEC (`TEC_LA_CSV.zip`) | `state_lobbying/tx/TEC_LA_CSV.zip` | 17,410,116 | `72805f4caf01abd03a847b48dc608d3f92d8589a0d08cb6584620eaa5294c9a3` |
| CA Cal-Access (`dbwebexport.zip`, lobbying TSVs ONLY) | `state_lobbying/ca/dbwebexport.zip` | 1,613,089,528 | `b5ee10722de59f47ea8366738a8bdc88210b6614342da8e416d6844c9fd7975d` |
| NY COELIG (`8bmh-tuz3`) | `state_lobbying/ny/ny_8bmh-tuz3.csv` | 32,833,657 | `7ba77ec30879096abe1de704d74856c60b98521268df8ebe27bd247f67cc383a` |
| NY COELIG (`m8it-6x3c`) | `state_lobbying/ny/ny_m8it-6x3c.csv` | 1,688,691 | `e53201b2c0d9127e6c83f45c81b457517ee0ffb236f604c6f93918d3bdb191a7` |
| NY COELIG (`238s-kr2h` RBR) | `state_lobbying/ny/ny_238s-kr2h.csv` | 12,032 | `0fa4ade1f0478f90232bc5d6df7ac8025b515fd9847e147f2fc0b06d4efb1bc2` |
| NY COELIG (`kn2d-a3m3` & `jtad-7m6s`) | `state_lobbying/ny/ny_kn2d-a3m3.csv` / `ny_jtad-7m6s.csv` | 109,005 / 67,114 | `5825bdf44e5b1f498845d7bdfcfd149200cdae7f714dc1a3fb869c771c6eaf9d` / `5b8413a7f45ae58ed7c4a1681d0305c5cf6d50d6ea63810fc992e49f7fe4a972` |

## Record Locators & Viewed Inspection Plates

- **Record Locators Inspected:**
  - Full-XML schema & attribute audit of `giftruledata.zip::giftrule.xml` (`2,000` `<dbo.Document>` / `<dbo.Reports>` records across `2022..2026`: `1,891` `Employee Reimbursed Travel`, `109` `Member Reimbursed Travel`)
  - Direct visual inspection of rendered PDF pages 1–2 of `7BjNuKvaSUiUS5IUnAYCKw.pdf` (`senate_travel_member_p-1.png`, `senate_travel_member_p-2.png`)
  - Reused Frontier 1 plates `plate_05_lobbying_wa_co_mn_raw.png`, `plate_06_lobbying_tx_ca_ny_raw.png`, and `plate_07_ny_coelig_disclosures_raw.png` (`VISUAL-REVIEW-F1.md`)
- **Viewed Plates:**
  - `artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-state-lobbying-travel-sample.png` (`1420x726`, `174,549` bytes, `sha256:0650b4a8f1c29698b0c834746813b1588b4163ae540fec6746f8c1ebcaa665de`)
  - `artifacts/spicyentities-wavec-visual-reviews-20261224/raw/senate_travel_member_p-1.png` & `senate_travel_member_p-2.png`

## Visual Review Findings

1. **CRITICAL STRUCTURAL FINDING — `giftrule.xml` Omits Sponsor & Destination (Documented Upstream Gap):**
   - Inspecting 100% of tags and attributes in live `giftrule.xml` proves that the XML index contains ONLY:
     - `dbo.filer`: `FirstName`, `LastName`
     - `dbo.Office`: `OfficeName` (100% formatted as `"LAST, FIRST"` or `"LAST, FIRST MIDDLE"`, e.g. `"COLLINS, SUSAN"`, `"CAPITO, SHELLEY MOORE"`, `"RISCH, JAMES E"`)
     - `dbo.Document`: `BeginTravelDate`, `EndTravelDate`, `DateReceived`, `TransactionDate` (all `MM/DD/YYYY`), `ReportingYear` (4-digit year), `Pages`
     - `dbo.Reports`: `ReportTitle`, `DocURL`
   - **Zero** `SponsorName`, `Sponsor`, or `Destination` attributes exist anywhere in all `2,000` XML records.
   - Visually inspecting rendered pages 1–2 of `7BjNuKvaSUiUS5IUnAYCKw.pdf` confirms that the PDF is **scanned image-only** (zero embedded text layer):
     - Page 1 (`COVER SHEET FOR AMENDMENT OF POST-TRAVEL SUBMISSION`) names `Travel Expenses Paid by: The Aspen Institute, Inc. (Congressional Program)` and `Travel Date(s): August 30 - Spetember 2, 2022` (verbatim upstream spelling typo).
     - Page 2 (`RE-3 Senators and Officers Post Travel Disclosure`) visually clips the Sponsor form field to `"The Aspen Institute, Inc. (Congress Pr"`, reports whole-dollar USD totals (`$2616` transportation, `$855` lodging, `$360` meals, `$716` other), AND includes an **accompanying family member / spouse name** that MUST NEVER be ingested under the personal-PII / `5 U.S.C. § 13107` wall.
   - Consequence: Passing raw `giftruledata.zip` alone to `StateLobbyingAndTravelConnector` yields 0 sponsor edges; OCR/PDF-extracted `senate_travel` Parquet (stripping spouse/family fields and preserving unclipped cover-sheet sponsors) is required for live travel sponsor edges.
2. **Real Senator Name-Matching Bug Caught Visually (`BUG`):**
   - Real `giftrule.xml` `OfficeName` entries carry middle names and middle initials (e.g., `"CAPITO, SHELLEY MOORE"`, `"RISCH, JAMES E"`). Previously `_probe_base_senators()` only indexed `f"{toks[-1]} {toks[0]}"` (`"capito shelley"`, `"risch james"`), which failed to match `"CAPITO, SHELLEY MOORE"` or `"RISCH, JAMES E"`, causing unnecessary fallback to `us-senate`.
3. **Frontier 1 State Lobbying Findings Carried Forward (`VISUAL-REVIEW-F1.md`):**
   - CA `dbwebexport.zip` strictly allowlists ONLY lobbying TSVs (`0` campaign-finance donor TSVs read or extracted under `52 U.S.C. § 30111(a)(4)`).
   - All email, phone, street-address, and JSON certifier PII columns are stripped across WA, CO, MN, TX, CA, and NY; NY `&#x0D;` entities, literal `"NULL"` strings, and 4-digit year values in `238s-kr2h` were fixed upstream in Frontier 1.
   - Daniel Anderl Act & Senate-only chamber guard verified: judicial people and House Representatives are excluded fail-closed.

## Actions & Disposition

- **Corrected (`disposition="corrected"`):**
  1. Extended `_probe_base_senators()` in `src/spicyentities/connectors/state_lobbying_and_travel.py` to index `"LAST FIRST MIDDLE"` (`f"{toks[-1]} {' '.join(toks[:-1])}"`) and `"LAST FIRST MIDDLE_INITIAL"` (`f"{toks[-1]} {toks[0]} {toks[1][0]}"`) alongside `"LAST FIRST"`, with regression test in `tests/test_wavec_fec_courtlistener_oversight_state.py`.
  2. Documented the live `giftrule.xml` sponsor-in-scanned-PDF structural boundary explicitly so `seed-v72` operators know OCR-normalized `senate_travel` Parquet is required to populate `sponsored_official_travel` edges.

## Sample Limits

- Full 2,000-record XML attribute audit of live `giftruledata.zip` (`2022..2026`), direct visual inspection of 1 linked 2-page Member Reimbursed Travel PDF (`7BjNuKvaSUiUS5IUnAYCKw.pdf`, `1 / 2,000` PDFs), plus full reused Frontier 1 raw visual reviews covering 6 states (`WA, CO, MN, TX, CA, NY`) with exact on-disk SHA-256 verification.
