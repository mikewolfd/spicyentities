# Review federal audit and bank identifiers before landing (ss-8itd, ss-uwf3)

## Federal Audit Clearinghouse

Use the existing SAM Unique Entity Identifier (UEI) for a reporting auditee.
The [Clearinghouse dictionary](https://www.fac.gov/data/download/current-dictionary/)
defines `report_id` for the audit and `auditee_uei` for the auditee. A separate
`fac_auditee` anchor would assign some organizations one identity per filing.
A report may also cover multiple tax numbers or UEIs.

Run the internal review against an original [general CSV](https://www.fac.gov/data/download/current/)
and a selected local catalog. The external JSON file takes `catalog`, `lock`
(the lock SHA-256), `release` (the release ID), and `general`, the acquisition
receipt containing a local `path`, `bytes` and hex `sha256`. Retain the source
URL, capture time and version in the receipt.

```sh
uv run python -m spicyentities.acquisitions run fac-review --inputs <inputs.json> --out <new-private-directory>
```

Review `summary.json` and `fac-review.parquet`. The review filters to the
latest public reports, retaining counts of withheld reports. Each report
keeps its own audit period, acceptance date, revision and source record number
(count the header as one). The annual file name alone cannot establish the
audited period. The script checks the released SAM identifiers and current
organization status and audience on the catalog's effective date. It holds
ambiguous, contradictory and incomplete records separately. A candidate
match answers which organization currently holds that UEI. It cannot establish
that organization's entire historical authority or coverage.

The review never issues identities or attaches auditors. In the retained
2025 file the auditor and auditee sometimes report the same tax number
even when the firm and reporting body have different names. An auditor link
needs independent evidence identifying the firm, including any secondary
auditors. Review additional UEIs and taxpayer numbers through the publisher's
companion files before attaching them. Keep contact details and nonpublic
records outside catalog outputs.

## Bank institutions and control

The Federal Financial Institutions Examination Council publishes [National
Information Center files](https://www.ffiec.gov/npw/FinancialReport/DataDownload)
for active institutions, closed institutions, branches, relationships and
transformations. Its [data dictionary](https://www.ffiec.gov/npw/StaticData/DataDownload/NPW%20Data%20Dictionary.pdf)
defines the permanent `ID_RSSD` identifier on page 24. Add a RefSpec scheme
when original files are available for a tested consumer.

Before landing, retain the dated release and verify original records
visually. Distinguish a branch from the bank, and verify institution IDs
against existing certificate and legal entity identifier evidence. The
dictionary on pages 5 and 34–35 gives relationship keys and control data.
Preserve parent, offspring, level and start date together. Check the active
interval and control indicator. Indirect relationships and noncontrolling
ownership cannot establish a direct parent. Test conflicts and cycles before
letting verified controls enter the existing graph.
