# Joint fundraising statements (ss-m438)

Use the SpicyRegs Form 1 replay to answer who a committee reported in each
filing. Keep the official filing or Senate file number, amendment reference,
form version and original field positions. The Senate submissions in this
sample come from the FEC's unofficial Senate series. Never combine their
numbers with the same digits in a different series.

Review one digest-pinned `spicy_regs.transforms.fec_statement_participants.replay`
JSON output alongside a lock-pinned SpicyEntities release. The external
input manifest supplies `filings` (local `path`, hex `sha256`, `bytes`),
`catalog`, `lock` and `release`. Use a new output path outside the repository.

```sh
uv run python -m spicyentities.fec_statement_review --inputs <manifest.json> --out <review.json>
```

Read the review and the pinned filing inventory together. The collection ID
joins them. The inventory carries original hashes, member names and ordinals,
byte offsets, field positions and values. The review distinguishes these facts.

* `by_effective_cycle` groups filings by the two-year cycle containing their
  effective date. A signed date or capture time cannot fill a missing date.
  The review counts positions, so repeated observations across filings remain
  visible. Self-references, candidate fields, blank slots and names without
  identifiers stay separate from reported partner committees.
* `amendments` compares adjacent revisions with the same explicit root and
  filer. An omitted ID means that the next statement did not repeat it.
  Missing intervening revisions or unsupported layouts leave a gap.
* `filing_links` reports dated campaign assertions for the filer and each
  reported committee separately. Only public principal or authorized
  committee records covering the filing's effective date through the review
  cutoff qualify. An empty role list supplies no such evidence. A current
  organization lookup requires one active, publishable owner of the committee
  ID at the catalog date.
* `current_designation_pairs` counts distinct current public candidate and
  committee pairs with designation J. This answers a different question
  from the committees named on Form 1.

The review is internal. It establishes neither a transfer nor a personal
relationship. It does not add a committee-to-committee edge to the existing
candidate designation relationship type. Set `SPICYENTITIES_FEC_STATEMENTS`
to the manifest path for the retained-input regression test.
