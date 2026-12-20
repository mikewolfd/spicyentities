# Witness release checks

Use the registry audit paired with a Congressional Tech archive to check which hearing appearances can still support the same person and organization links. This is an offline replay for review. It issues no decisions or IDs.

Run `python -m spicyentities.witness_revisions --inputs /private/inputs.json --output /private/results` from this repository. Use a private output directory dedicated to this check. The script checks retained files in place. It neither downloads nor publishes anything.

## Required evidence

Use absolute paths. Each file pin in the input JSON has a `path` and a `sha256` computed from the approved bytes.

- `archives` lists one or more Congressional Tech archive manifest pins, oldest first after the registry input. Each pin includes the expected `releaseId` and a `receipt` pin for the corresponding publisher record with a `live` section. Keep the archive’s original witness, key map and meeting Parquets beside its manifest. The first comparison can span multiple releases. Subsequent receipts must name the previous entry. The registry baseline comes from `wit-ct-manifest` in the acquisition pins.
- `publication` pins the SpicyEntities public `publication.v1.json`. Keep its release directory beside it. `catalogData` is the absolute path to the matching compiled catalog data directory. The audit binds its metadata and review queue by digest.
- `audit` pins the Congressional Tech ownership audit’s `summary.json`. Keep its `attribution.json` beside the summary and its `veto.json` one directory above. The veto records the source, eligibility and conflict checks for the selected registry lock. A different release pair needs another reviewed audit.
- Optional `cases` pins the review’s gap CSV. It checks each listed witness key, profile, source reference, locator, record digest and status against the selected release. Omit this historical file when the cases have changed.

## Read the result

`selected.json` contains the release identities, dates and aggregate counts for the Sources page. Its SHA-256 names the private result directory. A failed refresh leaves the previous selection in place. `files.json` identifies the exact retained rows. The script rechecks all current appearances when replaying the same inputs and refuses changed outputs under the same snapshot.

- `changes_*.parquet` records each comparison. `net_changes.parquet` compares the original input to the target. `history_*.parquet` records changes in replacement status and candidates. The unresolved replacement of a missing witness does not authorize a transfer.
- `appearances.parquet` separates newly observed keys, exclusions, holds, changed claims and direct matches. Reorderings can change an original record digest and slot without changing who spoke. A matching appointment, name, profile, event, slot or alias alone never supplies an owner.
- `relationships.parquet` carries forward only approved organization links with verified current endpoints and unchanged claims. Use the digest and locator on that appearance to reopen its evidence. Keep all row-level outputs private. The directory counts describe the selected Explorer audit. They differ from the more restrictive count of directly reusable links.

For a repeat check against the reviewed December 13 cases, set `SPICYENTITIES_WITNESS_REVISION_INPUTS` to the retained input JSON and run `pytest -q tests/test_witness_revisions.py`. The full test checks both roster changes, the signed-off population, a second unchanged replay, a mismatched publication receipt and a missing input.
