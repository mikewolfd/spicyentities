# Witness organizations and grants, 20 December 2026

**The v56 crosswalk adds a tax identifier for 61 existing represented organizations.**
Of those, 53 appear in Schedule I recipient records. After checking filing versions,
names and periods, 36 organizations have records worth reviewing. For 16, a witness
listing falls within both parties' reporting periods. These results support research
into reported grants. They establish no payment for testimony.

[Original visual review and gaps](/Users/mikewolfd/Work/artifacts/spicyentities-witness-grants-20261220/review.md)
· [Measurements](/Users/mikewolfd/Work/artifacts/spicyentities-witness-grants-20261220/proof/results.json)
· [Organization decisions](/Users/mikewolfd/Work/artifacts/spicyentities-witness-grants-20261220/proof/organizations.csv)

## Reproduce the baseline separately

The [atlas baseline](/Users/mikewolfd/Work/artifacts/federal-data-atlas-20261212/readiness/evidence.json)
uses the public v42 crosswalk. The comparison uses the same Schedule I records for
both releases, covering 5,385,429 entries in the 2019–2026 submission partitions.
Both releases represent the same 6,146 organizations. Count each grant report by
filing and entry number. Reports can include amendments. Do not add amounts across them.

| Public scope | Organizations | Employer identification numbers (EINs) | Recipient EINs | Grantmakers | Reports |
| --- | ---: | ---: | ---: | ---: | ---: |
| v42 and v56, higher education, current | 391 | 391 | 377 | 7,436 | 112,647 |
| v42 and v56, higher education, including history | 407 | 430 | 391 | 7,509 | 115,103 |
| v56, System for Award Management registrants | 60 | 60 | 52 | 444 | 1,670 |
| v56, IRS exempt organization | 1 | 1 | 1 | 82 | 230 |

The last two rows apply to both current and historical queries. The lone IRS
organization is National Women's Law Center. All 61 organizations existed without
current EINs in v42. The increase comes from accepted identifiers. No matching
operation here creates a new organization or merges sponsors, affiliates or recipients.

Of the educational institutions, 23 have multiple EINs. Only 112,122 of 115,103
historical reports fit fully inside an identifier interval. Another 877 begin before
the interval, 103 cross its end and 2,001 begin after it. For Alabama A&M University,
EIN 636001109 ends in 2023 and 636001097 begins in 2024. Filing 201901439349300605
uses the latter number for September 2017 through August 2018. Exclude it from the
dated result and retain the reported number.

## Screen the new reports

The 61 new EINs lack explicit validity dates. A matching filing provides dated
evidence of use. It cannot establish continuous ownership. Across 485 distinct
grantmakers and 1,390 filings, the 1,900 reports divide into the following groups.
Eight further organizations have no recipient record.

| First applicable decision | Reports |
| --- | ---: |
| Group exemption requires review | 50 |
| Possible fiscal sponsor or named beneficiary | 5 |
| Amended or repeated grantmaker period, including 39 amended entries | 66 |
| Recipient name varies from registry | 968 |
| No unambiguous overlapping recipient return under the registry name | 170 |
| Eligible for further review | 641 |

The sponsor check holds The Fellowship BMEC's entries for the Center for Black
Educator Development with purpose “Fiscal Sponsorship” in filings 202141379349309019
and 202221369349303272. Three MaineHealth entries explicitly name beneficiaries.
Keep each role separate. Shared numbers alone cannot resolve those roles.

The screen uses the existing name normalization and sponsor checks. It tolerates
a leading “the” and trailing “inc” or “incorporated”. It requires an active owner,
a qualifying registry record and a separate recipient filing for an overlapping
period. It excludes repeated and amended periods on either side. Among registrants,
633 entries for 35 organizations pass. The IRS organization adds eight entries.
An exact listing day within both parties' periods narrows these to 73 entries for
15 registrants and four entries for one IRS organization. The 77 distinct reports
yield 87 pairs with 25 listings. A tax period gives no payment date.

## Farm Bill hearings

The March 1 and July 20, 2022 House Agriculture events (114443 and 115023) have
14 witness listings. Ten lack a public represented organization. Two link to
American Soybean Association and Watts and Associates without an EIN. Two link
to National Corn Growers Association, EIN 420897662. The [July written statement,
page 1](https://agriculture.house.gov/uploadedfiles/haag_testimony_package.pdf#page=1)
confirms the affiliation. The witness rows have a listing status and no value
for actual testimony.

Six reports overlap at least one hearing, producing 11 pairs. None passes all the
day checks. The association filed 202300269349301320 and amendment 202301229349302605
for October 2021 through September 2022. That makes its own period ambiguous for
both hearings. Missouri Corn Merchandising Council reported $1,511,000 cash for
“MARKET DEVELOPMENT” in that period (202302279349303890, entry 2).
Kentucky Corn Growers Association reported $400,000 for “SUPPORT MISSION” in
September 2021 through August 2022 (202310129349301201, entry 1), repeated in
amendment 202430189349301363. Hold both versions. Neither purpose states that
the grant supported an appearance.

## Repeat the local review for ss-zhmb

The [manifest](/Users/mikewolfd/Work/artifacts/spicyentities-witness-grants-20261220/sources.json)
fixes the local v42 and v56 public tables, compiled v56 tables, IRS registry,
annual filing and grant partitions, and WIT-S1 witness and meeting records.
Use the catalog's witness generation for the topic sample. Its 49,467 listing
keys match the represented relationships. The atlas used a different hearing
extract. The baseline compares crosswalk and Schedule I data independently of
that enrichment.

```sh
review=../artifacts/spicyentities-witness-grants-20261220
PYTHONPATH=src uv run --frozen python evaluation/witness_grants.py \
  --inputs "$review/sources.json" --output "$review/recheck"
diff -r "$review/proof" "$review/recheck"
```

Use a fresh output directory. The script verifies file hashes, checks public keys
against the compiled v56 catalog and stops on competing EIN owners. Keep listing
keys and intermediate files local. This review changes no catalog, ledger or publication.
