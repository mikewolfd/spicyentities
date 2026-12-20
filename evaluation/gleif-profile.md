# GLEIF corporate parents, ss-9hoc

**Do not add a parent link or issue a standalone organization ID from this review.**
The full relationship file yields only two records with both endpoints already
linked by legal entity identifier (LEI) in the local seed-v54 export. Neither
record cites accounts. Both are entity-supplied direct parent claims.

| Child and parent | Relationship CSV line | Decision |
| --- | --- | --- |
| Bank Of Jackson Hole Trust → NBH Bank | 289325 | Hold. Published relationship, other official documents, no validation reference. |
| FAC PROPERTYS LLC → Charles Schwab Bank, SSB | 322429 | Hold. Lapsed registration, other official documents, no validation reference. |

The [GLEIF Golden Copy](https://goldencopy.gleif.org/api/v2/golden-copies/publishes)
snapshot is 2026-12-04 08:00 UTC, matching the existing SEC and FDIC inputs.
The comparison catalog's effective date is November 22. This measures prospective
coverage. It does not backdate a relationship to that release.

## Coverage

Of 3,517,020 Level 1 records, 390,457 report US legal jurisdiction or headquarters.
335,357 remain after excluding funds, SEC series and private fund keys, and fund
relationships. 117,089 have active entities with issued registrations. Of these,
114,735 lack a matching catalog LEI, including 114,291 in the general category.
These are unmatched identifiers. A registrant may already have a different
identifier in the catalog. The vendor name check for ss-394s returned no leads.

All 8,262 catalog LEIs reopened in the snapshot. 883 belong to inactive catalog
organizations. Of the 7,379 active owners, 4,749 use a primary SEC identifier
and 2,630 use an FDIC certificate. None shares an endpoint with a SAM parent
assertion. No cross-source parent conflict can be ruled out on that basis.

| [Relationship records](https://www.gleif.org/en/lei-data/access-and-use-lei-data/level-2-data-relationship-record-rr-cdf-2-1-format) | Direct | Ultimate |
| --- | ---: | ---: |
| All consolidation records | 127,883 | 134,093 |
| US child | 17,613 | 19,655 |
| US child, published active relationship in period, neither end a fund | 10,310 | 11,754 |
| Also require both entities active with issued registrations | 9,584 | 11,071 |
| Also require fully corroborated accounts filing | 1,040 | 1,209 |
| Either geography, both owners linked before evidence checks | 2 | 0 |
| Both owners linked and qualifying accounts evidence | 0 | 0 |

An accounts filing is a lead for review. Verify the cited statements and
consolidation scope before calling a link audited. The separate
[reporting exceptions](https://www.gleif.org/en/lei-data/access-and-use-lei-data/level-2-data-reporting-exceptions-2-1-format)
file contains 337,932 direct and 335,712 ultimate US records. Multiple reasons
can appear on a single record. Never infer a parent from an exception.

The existing graph check found six cyclic components across all SAM history,
zero among 230 current pairs and zero among the 91 current undisputed pairs.
The published, active GLEIF reports in period form 121,368 distinct directed
child-parent pairs across both kinds, with zero cycles. Adding eligible evidence
leaves the current undisputed graph at 91 pairs and zero cycles.

## Conditions for a future link

1. Resolve both LEIs through active catalog owners. Keep lapsed identifiers
   as historical evidence. Hold retired, merged, successor, duplicate and
   conflicting records for review. Never recover an ID from a parent alone.
2. Keep direct and ultimate accounting consolidation as distinct predicates.
   `ultimate_parent` currently admits SAM endpoints only. Add reviewed LEI
   endpoint rules, GLEIF source and locator rules, and both predicates to the
   graph's parent checks before exposing them in `projected_relationships`.
3. Preserve the relationship period, source digest and record locator. The
   accounting period and document filing date are different facts. Retain
   disputed and historical assertions outside current links. Test self-links
   and cycles across all accepted predicates together.

## Reproduce

From this repository, with the project environment active, run

```sh
PYTHONPATH=src python evaluation/gleif_profile.py \
  --raw-root ../corpora/spicyregs/raw \
  --public-dir ../artifacts/spicyentities-finish-20261220/local54
```

The [profiler](gleif_profile.py) checks the exact CSV archives and release
inputs, streams bounded batches and removes its temporary database. See
`../artifacts/spicyentities-gleif-20261220/review.md` for raw rows, hashes,
images and limits. The recorded counts apply to the verified snapshot only.
