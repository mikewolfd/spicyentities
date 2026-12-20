# Sub-federal geography and courts under review (ss-m9gv)

The proposed catalog needs a decision about identity before issuance.
A Census area locates activity. A government body exercises authority.
A court can serve an area and change jurisdiction. Attaching all three
roles to one identifier would create false organizational matches.
For example, the Census notice [2022-12063](https://www.govinfo.gov/content/pkg/FR-2022-06-06/html/2022-12063.htm)
records that the former Connecticut counties stopped functioning as
government and administrative bodies in 1960. Census continued to publish
those areas for decades.

## Review the retained evidence

Use `python -m spicyentities.gov_unit_review --inputs <inputs.json>`.
Keep the printed JSON and its input manifest outside the repository.
The manifest maps each name below to an object with `path`, `bytes`
and `sha256` (including the `sha256:` prefix). Use regular original paths.
Each input is read and checked against its pin before parsing.

* `dim_state`, `dim_county_2020`, `dim_county_2022` and
  `bridge_county_2020_2022` are EAVS companion Parquet dimensions.
  `towns` is EAVS's Connecticut town CSV and `eavs` is the EAVS geography
  bridge Parquet. Historical overrides in the older roster need separate
  dates. Inclusion alone cannot establish that a code was valid in 2020.
* `succession` is the sealed RefSpec county succession JSON (ss-3z3v).
  The review compares every town, county link and supplied vintage pair
  to the pinned walk. It preserves rows with no current county, including
  historical, statewide, multi-county and unmapped records.
* `opinions` is the EAVS CourtListener companion Parquet. `courts` is
  the original compressed CourtListener bulk CSV named by that companion.
  The report compares the court ID, full name and jurisdiction. Its grain
  is one opinion cluster. Reported states are leads for review. The raw
  parent court and its name remain available even when a state is missing.
  A court's `in_use` flag alone cannot date its existence.

For a retained-input regression test, set `SPICYENTITIES_GOV_UNIT_INPUTS`
to the manifest path and run `pytest -q tests/test_gov_unit_review.py`.

## Proposed conditions for issuance

* Approve which records name a government, a court or a statistical area.
  Keep these separate from federal agencies and SAM registrations. Require
  a RefSpec identifier scheme per kind before adding ledger anchors. For a
  court, use the publisher's court ID. Docket IDs identify cases.
* Identify the authoritative state or territorial parent for each court.
  Hold Attorney General reports outside the court list. Tribal courts need
  their own authority model. Resolve opinion dates outside their court's
  recorded lifespan separately, preserving the original assertion.
* Require one permanent owner per dated source identifier. Preserve prior
  identifiers on documented renames. Distinguish a code change from a
  legal merger. Preserve each branch of a split, with effective date and
  observation time from the sealed source. Reject cycles and invalid
  parent dates. Never allocate a county total to several regions from
  a town count.
* Before selecting a catalog, test the published identifier and succession
  answers against both consumer files, including date boundaries. Require
  DDK validation and zero DocSpec violations. This review only checks the
  supplied evidence and writes no catalog or ledger records.
