# SpicyEntities

SpicyEntities (`urn:spicyentities:catalog`) is an open-source civic entity catalog built on [Data Design Kit (DDK)](https://github.com/mikewolfd/data-design-kit) and [RefSpec](https://github.com/Formspec-Labs/RefSpec). It assigns opaque, append-only entity IDs (`person:<16-hex>`, `org:<16-hex>`) and cross-registry identifier mappings across U.S. federal legislators, federal judges, agencies, congressional committees, federal courts, SAM.gov contractors, SEC issuers, FEC committees, FDIC institutions, accredited schools, and public institutional relationships.

Every release runs SQL identity and privacy guards inside DocSpec before selection: no identifier is owned twice, EINs never merge separate organizations, retired or renamed agencies keep their IDs and succession history, and statutory privacy walls fail closed.

## Quickstart (5 Minutes, Zero External Data Required)

All Python dependencies are pinned to public GitHub commits and wheels—no sibling checkouts or Phase 2 data artifacts are required.

```sh
git clone https://github.com/mikewolfd/spicyentities.git
cd spicyentities
uv sync --frozen
```

Run the DDK structural check, retired-host check, and offline test suite:

```sh
uv run --frozen python -m ddk check datamap/project.ddk.json --permit-root datamap
uv run --frozen python -m spicyentities.sources refuse-retired src tests
uv run --frozen pytest -q
```

Tests that inspect the full ~991K-row Phase 2 acquisition bundles or sharded ID ledger automatically skip when those external artifacts are absent, and run automatically whenever they are present.

### Build a Compact Fixture Catalog & Viewer Config

With a `docspec` executable available (set `SPICYENTITIES_DOCSPEC_BIN` or `DDK_DOCSPEC_BINARY`), build a complete schema-valid, guard-checked synthetic catalog with zero external bundles:

```sh
export SPICYENTITIES_DOCSPEC_BIN=/path/to/docspec

uv run --frozen python -m spicyentities.build \
  --fixture-only \
  --output ./.local/spicyentities-fixture-cat
```

Generate the DDK Entity Profile viewer configuration for that catalog:

```sh
uv run --frozen python -m spicyentities.viewer \
  --catalog ./.local/spicyentities-fixture-cat \
  --output ./.local/spicyentities-viewer-owners.json
```

Pass the generated owners JSON and `viewer/theme.json` to the DDK viewer to browse entity profiles, crosswalk lookups, and standing relationships. You can also run the SQL guard refusal suite against the compact fixture catalog:

```sh
uv run --frozen pytest tests/test_failcases.py --ddk-integration -q
```

## Querying the Public Release Directly with DuckDB over HTTPS

Published `publishable`-only releases are hosted as entity-ID-sorted, ZSTD-compressed Parquet files with 32,768-row groups for fast HTTP Range point lookups, and are also browsable live in the public DDK Viewer at **https://ddk.spicygov.ai** (catalog ID `spicyentities`, pointer `https://data.spicygov.ai/ddk-catalogs/spicyentities/current.json`). Start from the release manifest:

`https://data.spicygov.ai/spicyentities/publication.v1.json`

### Discover the Current Release URLs

```sql
INSTALL httpfs; LOAD httpfs;

SELECT
  releaseId,
  publishedAt,
  baseUrl || '/' || prefix AS release_root
FROM read_json('https://data.spicygov.ai/spicyentities/publication.v1.json');
```

Substitute `<RELEASE_ROOT>` below with `release_root` from the manifest (for example, `https://data.spicygov.ai/spicyentities/releases/seed-v30-<lock12>`).

### Resolve a Federal Legislator by Bioguide ID

```sql
SELECT
  i.source_identifier AS bioguide_id,
  r.current_entity_id AS person_id,
  p.canonical_name,
  p.primary_role,
  cw.fec_candidate_id,
  cw.identifier_count
FROM read_parquet('<RELEASE_ROOT>/entity_identifiers.parquet') AS i
JOIN read_parquet('<RELEASE_ROOT>/entity_resolution.parquet') AS r
  ON r.entity_id = i.person_id
JOIN read_parquet('<RELEASE_ROOT>/people.parquet') AS p
  ON p.person_id = r.current_entity_id
JOIN read_parquet('<RELEASE_ROOT>/person_crosswalk.parquet') AS cw
  ON cw.person_id = r.current_entity_id
WHERE i.source_system = 'bioguide'
  AND i.source_identifier = 'P000197';
```

### Look Up a Federal Agency or SAM.gov Contractor

```sql
-- Federal agency by Regulations.gov code (with succession resolution)
SELECT
  cw.org_id,
  cw.canonical_name,
  cw.agency_id,
  cw.agency_code,
  r.resolution_status,
  r.current_successor_entity_ids
FROM read_parquet('<RELEASE_ROOT>/organization_crosswalk.parquet') AS cw
JOIN read_parquet('<RELEASE_ROOT>/entity_resolution.parquet') AS r
  ON r.entity_id = cw.org_id
WHERE cw.agency_code = 'CMS';

-- SAM.gov registrant by UEI
SELECT org_id, canonical_name, org_kind, uei, sec_cik, state
FROM read_parquet('<RELEASE_ROOT>/organization_crosswalk.parquet')
WHERE uei = 'YLQMY5SGNE55';
```

### Inspect Public Institutional Relationships

```sql
SELECT
  rel.relationship_type,
  rel.subject_entity_id,
  rel.object_entity_id,
  rel.valid_from,
  rel.valid_through,
  rel.is_current,
  rel.assumed_open,
  rel.asserted_by
FROM read_parquet('<RELEASE_ROOT>/projected_relationships.parquet') AS rel
WHERE rel.relationship_type IN (
    'committee_member',
    'principal_campaign_committee',
    'ultimate_parent',
    'appointed_to'
  )
  AND rel.is_current AND NOT rel.conflict
LIMIT 25;
```

> **Note on LDA lobbying edges (`lobbies_for`, `lobbyist_at`, `lobbied_for`, `affiliated_organization`, `foreign_entity_interest`):** Although LDA relationship types are allowlisted in `guards.RELATIONSHIP_AUDIENCE_RULES`, `projected_relationships.parquet` currently publishes **zero** LDA rows because LDA registrant and client claims remain held pending cross-filing registrant/client grouping evidence (every published edge requires both endpoints to resolve to `publishable` entities).

### Follow public relationships in DuckDB

Build a new graph beside a local public export. The command checks the public manifest, the pinned relationship and endpoint files, and the audience of each row.

```sh
uv run python -m spicyentities.entity_graph --public-dir /path/to/public --output /path/to/graph.duckdb
```

Open the database read-only. Use `links` or `adjacency` for current, undisputed relationships; `links` preserves E5 `assumed_open` SEC board/officer/owner roles with an explicit `certainty` column (`'verified_current'` vs `'assumed_open'`). Use `strict_links` (or `entity_graph.query_links(con, include_assumed_open=False)`) to exclude `assumed_open` inferences. Each link follows the source assertion from subject to object. For example, an `ultimate_parent` link runs from child to parent. Use `entity_facts` to include historical or disputed evidence.

```sql
SELECT src, dst, kind, evidence, asserted_by, as_of
FROM links WHERE kind = 'ultimate_parent' LIMIT 25;

SELECT src, dst, evidence, is_current, source_conflict, conflict,
       cycle_component, current_cycle, cycle_quarantined, valid_from, valid_through
FROM entity_facts WHERE cycle_component IS NOT NULL ORDER BY cycle_component, src;
```

The graph checks the parent hierarchy twice with iterative Tarjan analysis. A `cycle_component` identifies a loop across observations of any date. A loop at the release date also has `current_cycle`. The graph quarantines historical edges inside a loop and current edges in a current loop. A clean current direction survives a historical reversal. `source_conflict` preserves the source flag. `conflict` also includes the graph quarantine.

For compressed sparse row (CSR) access, read `csr_nodes` by `node_index` and `csr_edges` by `edge_index`. Each node owns the half-open range `[edge_start, edge_end)`. Every entry carries its destination index, evidence key and flags. Apply `is_current AND NOT conflict` for the same scope as `links`. Indexes are local to this file. For comparisons across builds, use the source identifiers on each edge and the release recorded in `graph_source`.

### Check whether two official roles overlap

Open the public Parquets from a single release that includes `relationship_episodes`. Use the [DuckDB interval query](sql/official_tenures.sql) to compare separate episodes. The earliest and latest dates on one relationship can span a gap between terms.

```sql
CREATE TEMP VIEW people AS FROM read_parquet('<RELEASE_ROOT>/people.parquet');
CREATE TEMP VIEW organizations AS FROM read_parquet('<RELEASE_ROOT>/organizations.parquet');
CREATE TEMP VIEW relationship_episodes AS FROM read_parquet('<RELEASE_ROOT>/relationship_episodes.parquet');
CREATE TEMP VIEW projected_relationships AS FROM read_parquet('<RELEASE_ROOT>/projected_relationships.parquet');
.read sql/official_tenures.sql

SELECT person_id, relationship_type, valid_from, valid_through, date_precision,
       validity_basis, asserted_by, evidence_locator
FROM official_tenures(DATE '2024-09-12', DATE '2024-09-12')
WHERE relationship_key LIKE 'fjc:13761857|%' AND NOT conflict;
```

Pass the same date twice for an as-of check or two different dates for inclusive overlap. The query requires a public official on the person spine and a publishable endpoint on both sides. Review `conflict` before treating an assertion as settled. Each locator names the original table, checksum and record key.

`release_date` is the reference date for resolving identities and capping open intervals. The files can include later dated events. The query answers when the recorded event occurred. It cannot establish when someone first knew about it. Count distinct person and committee pairs when both a membership roster and a congressional directory support the same assignment.

- A committee roster shows membership when observed. The Git revision dates bracket observations and split at gaps or a new Congress. A day inside that range can fall between two published rosters. A directory record with Congress-level precision cannot establish the exact date a member joined or left.
- `judge_of` uses an FJC commission and any termination date. A missing end can support an open interval through the release date. `appointed_by` is a point event tied to a dated presidential term. A Senate confirmation (`appointed_to`) alone cannot establish an employment interval. An appointment from a nomination ends on the day a later nomination or a service record shows the person had left; with no such record it stays open, which is not proof that they still serve. In `relationship_episodes`, an appointment's `end_kind` is `exact` or `open_as_of`. `projected_relationships` has one row per person and agency, so someone who left one job and holds another there is current, with no end date. Read the episodes for each job.
- A lobbying disclosure records a reported former position. The query returns that evidence only when the range includes the full first or last observed filing year. The filings establish neither the service dates nor continuous activity between observations. An SEC filing documents a reported role. The query does not infer a departure date from the last filing.
- A hearing link can come from a witness listing alone. Check the source witness record before claiming testimony. The [House XML parser replay](bundles/witness-review/house-oath-v1.json) identifies explicit negative answers that Congressional Tech previously stored as null. “No, but took Oath” excludes the organization link. The listing, person and disclosure evidence remain separate. Only an exact hearing day can establish `is_current` at the snapshot. When SpicyEntities lacks a meeting date, its importer can store January 1 using the first year of a two-year Congress, a year from a page URL or a fixed fallback. It caps later meeting dates at the snapshot cutoff. The stored bounds preserve these placeholders. Treat those dates as unknown. The interval query also excludes hearing episodes labeled `year` in older releases.

Rebuild the official service supplement offline with `python -m spicyentities.acquisitions run official-tenures --legislators-git <retained-repository> --fjc-csv <retained-original> --output <new-parquet>`. The compiler checks the retained FJC digest, reads first-parent snapshots at the pinned revision and verifies member terms against P1 receipts. The release uses the pinned output in `bundles/phase2.pin.json`.

## Audience & Statutory Privacy Boundaries

Every entity, judgement, and relationship carries an explicit `audience` (`publishable` or `internal_evidence_only`). Public exports (`spicyentities.publish_public`) filter to `publishable` rows and run a fail-closed privacy audit before writing `publication.v1.json`.

| Class | Default Audience | Governing Rule / Guard |
| --- | --- | --- |
| Public officials (legislators, federal judges), federal agencies, congressional committees, federal courts | `publishable` | `owner-public-federal-records@2026-12-07` |
| Public federal org registries (SAM.gov registrants, SEC EDGAR issuers, FEC committees, FDIC institutions, accredited IPEDS schools) | `publishable` | `owner-public-federal-records@2026-12-07` |
| Owner-ratified hearing witness links untouched by quarantine | `publishable` | `owner-witness-publication@2026-12-06`, `guard:witness-publication-ratified-only` |
| Allowlisted public institutional relationship types (see `guards.RELATIONSHIP_AUDIENCE_RULES` and `datamap/answers/answers.odcs.json`: `committee_member`, `judge_of`, `appointed_by`, `appointed_to`, `former_official_of`, `testified_representing`, FEC candidate/committee links, LDA links once registrant/client grouping lands, `ultimate_parent`, and institutional SEC `director_of`/`officer_of`/`ten_percent_owner_of`) when **both** endpoints are `publishable` | `publishable` | `guards.RELATIONSHIP_AUDIENCE_RULES`, `guard:relationship-audience`, `guard:relationship-audience-rule` |
| Private individuals (`sec_person` Section 16 reporting owners, clinicians, commenters, unratified or quarantined hearing witnesses) | `internal_evidence_only` | `guard:judgement-audience-within-participants`, `guard:relationship-audience`, `guard:witness-publication-ratified-only` |
| Provisional school sub-units, constructed test fixtures, free-text SEC insider roles (`insider_other_role_of`, `former_insider_role_of`) | `internal_evidence_only` | `apply_relationship_audience_policy()`, `guard:relationship-audience-rule` |
| Negative/unsure judgements, review queue, raw witness events, raw CT appearances, identifier claims, relationship mentions | `internal_evidence_only` | Excluded from public export allowlist (`publish_public.FORBIDDEN_INTERNAL_TABLES`) |
| Campaign contribution edges (`52 U.S.C. 30111(a)(4)`) and financial disclosure edges (`5 U.S.C. 13107`) | **Prohibited** | Refused at source allowlist, extraction filter, DocSpec guards (`guard:no-contributor-edges`, `guard:no-financial-disclosure-edges`), and export audit |

## Keep an accepted organization history during a local rebuild

For an unrelated correction, use `python -m spicyentities.build` with
`--output <fresh-directory> --previous-output <accepted-catalog> --retain-history-lock <accepted-lock-sha256>`.
Take the lock digest from the reviewed release. The builder copies the exact
private organization history already bound to that lock. It verifies the
receipt, source manifest, matching rules, table digest, schema, row count and
each row’s source digest. Keep the original source bundle separately for
drill-down and future rebuilds. Reuse cannot restore missing source files.

For new observations or changed matching rules, rebuild from the complete
bundle with `--history-manifest` and `--history-sha256`. A missing history
input still stops a build that would discard accepted history.

## Local refresh with comment history

Run `python -m spicyentities.refresh check` and then
`python -m spicyentities.refresh run --mode full --json-report receipt.json`.
The full run uses a configured local profile to carry the selected history
into the new catalog. It compares ownership against the catalog selected by
the comment reader, verifies the release, rechecks reviewed SAM registrations
including SEC issuers and asks SpicyGov to rebuild and check the private links.
The check command validates the configuration and the previous selection.
The full run verifies source files and performs the comparisons. A failed
verification blocks publication. The default dry run still advances the
**local** comment selection when verification succeeds.

Store the private settings in `.local/refresh.json` or point
`SPICYENTITIES_REFRESH_CONFIG` to a trusted JSON file. Use absolute paths.
An explicitly selected file must exist. Fixture runs stay self-contained.
Full builds without a local profile retain their standalone behavior.

| Setting | Input |
|---|---|
| `history`, `history_sha256` | Selected `history.json` and its SHA-256 digest |
| `inputs` | Original source inventory pinned by that history selection |
| `registrations`, `registrations_sha256` | Reviewed `sam_reconcile` inputs and digest. The refresh supplies the verified tables and current ledger head. |
| `recovery`, `recovery_sha256` | Optional private SpicyGov recovery settings file and its digest. Supply both to enable recovery. |
| `state` | Private SpicyGov comment state initialized by a verified baseline replay |
| `spicygov`, `python`, `matcher` | SpicyGov checkout, its Python interpreter and the directory holding the built comment matcher |
| `paths` | Optional map of local source and runtime paths from `comment_follow.LOCAL_PATHS`. Explicit environment variables take precedence. |

Recovery settings include a `prior_tax_review` object with the absolute
`path` and `sha256` of the reviewed nonprofit queue. The refresh checks
that file and generates the `references` map itself. The private
`references.json` receipt records each output next to the comment job.

* `school_names.parquet` keeps annual directory rows, including unresolved
  units. A school ID must cover the whole directory year.
* `divisions.parquet` records the unit on a display-permitted federal
  registration. A city name alone cannot identify its department.
* `nonprofit_names.parquet` keeps matching names from the IRS roster and the
  organization's own Form 990 returns, with dates and source locators.
  It covers unclaimed numbers and the separately reviewed nonprofit owners.
  A reported grant recipient cannot establish identity.
* `bank-pairs.parquet` compares existing bank and federal registration
  IDs during the full refresh. It requires the same legal name, city, state
  and ZIP across the bank record and two extracts of the same federal
  registry. `one_to_one` describes these pairs only. Check repeated
  certificates, other catalog owners, registration dates and identifier
  status separately. A matching street may come from headquarters or the
  legal address. The comparison uses physical addresses from the original
  federal records and preserves disagreements, incomplete extracts and
  absent addresses. `bank-pairs.json` records the digests and totals.
  The comparison leaves IDs, historical mentions and comment links unchanged.
* The full organization refresh writes `nonprofit-decisions.parquet` beside
  `references.json`. Each row gives the tax number, reviewed name, decision,
  organization ID when available, registration, filing count and hold reason.
  The receipt records the decision counts and file digest.
* `nonprofit-patterns.parquet` compares all eligible roster-backed filers
  with current and earlier names across registries. It also checks dated
  return spellings and the legal and mailing locations on federal
  registrations. Each possible match retains its source spelling, locators,
  locality and reason for review. A filing without a match keeps a row.
  `other_numbers` lists separate IRS entries for the registration name in
  that ZIP and state. Those entries can expose conflicts before either
  number has a catalog owner. They do not assign the number to the registration.
  `concurrent_filings` gives the separate return locators when both filers
  reported for the same period. The refresh reopens the specific pairs
  used to resolve a shared office and stops if the evidence changes.
  A shared address, a partial name or a former spelling alone cannot merge
  organizations. See `nonprofit-patterns.json` for the input and output digests.
  A filer can appear under several findings.

The full refresh also writes private `trade_issuers.parquet` evidence for
the comment reader. Each candidate has a unique Securities and Exchange
Commission issuer key for the spelling and year and a matching self-filed
lobbying report. The refresh checks two spellings on the same registration,
a documented account change or a dated SEC former name. It clips each
year to the supported dates. Site registrations keep their
own identifiers. An objection can identify a possible issuer without
assigning an ID to the applicant or establishing who submitted the comment.

The SEC name check uses operating issuer roots in the selected history.
For additional retained roots, set `issuer_submissions` in the private
recovery settings to the absolute `path` and SHA-256 digest (`sha256`) of a
SpicyRegs `spicy-sec-edgar-captures` manifest. Pin the updated settings
with `recovery_sha256`. The ordinary refresh verifies each issuer root
in the shared raw store, uses the history reader for its original spelling
and dates and checks the current name against a quarterly filing and
the existing issuer identifier. The SEC's reported end date bounds this
lookup. It does not establish the legal effective date of a rename.
The refresh runs offline for these records. It neither expands the issuer
list nor changes the selected entity catalog's underlying history.

The private school directory preserves state and postal code by year.
The reader checks the posting year, institution name, state and ZIP together
and keeps ambiguous locations available for review.

The `comment-nonprofits` and `comment-filer-leads` entries in
`bundles/phase2.pin.json` fix the scope of the approved decisions.
The full refresh writes the current comparisons to the private
`nonprofit-comparisons.parquet` file. It checks each approved decision
against the registered name and locality, reported spellings and other
filers. A concurrent return by a separately named filer can distinguish a
foundation from its parent even at a shared address. An already reviewed
primary filer can retain its ID when both foreign records lack a US state.
The roster key and uncontested owner must still agree.

On a rebuild, the seed reuses the primary identifier of
each matched federal registration. The roster spelling becomes an alias
when the registration keeps its name. A verified duplicate can keep the
incumbent ID, use the roster name and retain the prior spelling as an alias.
The superseded ID redirects to that owner and keeps its lifecycle event.
An approved new filer keeps its issued ID. The refresh checks the registration,
the owner of each tax number and the individual returns against the current
evidence. A disagreement stops selection and preserves the previous run.
Held cases stay unlinked. A new cohort requires a separate review and explicit
issuance. The routine refresh never expands that authority.

For the full private organization lookup, set `source_names` to true and
set `organization_inputs` to an object with the absolute `path` and
`sha256` of a `comment-organization-inputs@1` JSON file. Its `files` map
must provide the union of the `INPUTS` listed by the modules in
[`comment_archive.modules()`](src/spicyentities/comment_archive.py).
Each entry supplies an absolute Parquet `path`, `sha256` and `rows`. Keep
the release or extraction reference with each entry. Pin the new manifest
and recovery file together when advancing sources.

The full refresh verifies the files, rebuilds each family in parallel and
rechecks the hashes. It records counts and file references in the private
receipt. A changed file, invalid locator or unknown owner stops the refresh.
A valid empty input still needs its schema and digest. The refresh reuses
the local inputs and never downloads a different source generation.
For a volatile path, retain an exact copy under a directory named for the
manifest without its extension. Use `<sha256>.parquet` as the filename.
Only a missing source permits this fallback. The same digest and row
checks apply to the retained copy.

Use the SpicyGov reader's `history` command for dated names and `sources`
for comment evidence. Grant reports retain their reporting year and
recipient identity separately from the filer. Congressional Tech keeps
witness affiliations distinct from the organizations they represent.
Source identifiers never authorize new ledger entries or role decisions.

By default each configured full refresh creates a fresh directory beside
the state directory under `catalogs/`. Keep the selected releases
and their input files in place. See `stages.verify.checks.commentBridge`
in the receipt for the registration review, evidence directory and reader results.
Each entry in `reported-periods.parquet` identifies the reviewed spelling,
organization, reporting period, source digest and record locator. Read
`held-periods.parquet` for competing tax filers, conflicting locations and
incomplete periods. The period files support private searches only. A
committee’s connected organization stays separate from the committee, and
gaps between reported periods stay open. Refreshing never grants a new ID
or a participation decision. Source owners select new upstream snapshots
and reviewed corrections separately.

## Repository Layout & Upstream Acquisitions

- `datamap/`: Five-layer DDK project (`original/`, `source/`, `extracted/`, `linked/`, `answers/`), `project.ddk.json`, `policy.ddk.json`, and RefSpec identifier definitions. JSON declarations are generated by `uv run python -m spicyentities.build --write-declarations`; SQL recipes live under `datamap/*/sql/`.
- `src/spicyentities/build.py`: Catalog declaration generator and release builder (`--fixture-only` for self-contained builds; full Phase 2 builds when external bundles and ledger shards are present).
- `src/spicyentities/guards.py`: Closed vocabularies, `RELATIONSHIP_AUDIENCE_RULES`, and ODCS SQL quality guards compiled into DocSpec zero-counters.
- `src/spicyentities/fixtures.py`: Compact synthetic fixture generator and deterministic in-memory ledger powering zero-artifact builds and fast guard failcases.
- `src/spicyentities/acquisitions/`: Version-controlled Phase 2 upstream acquisition and bundle-builder pipelines. List all pipelines and run individual lanes via:
  ```sh
  uv run --frozen python -m spicyentities.acquisitions list
  ```
- `src/spicyentities/publish_public.py`: Publishable-only entity-sorted Parquet exporter, fail-closed privacy auditor, manifest verifier, and atomic Cloudflare R2 publisher (`export`, `audit`, `verify`, `publish`).
- `src/spicyentities/ddk_sidecar.py`: Zero-copy `ddk-remote-pointer-v1` + Iceberg v2 DDK sidecar publisher targeting `ddk-catalogs/spicyentities/` for live serving on `https://ddk.spicygov.ai`. `--key-indexes lookups.json` declares lookup files, which let DDK find a record without reading a whole table. They are built with SpicyRegs' `key_index.build_key_index` over the exact files of the release, uploaded first to `ddk-catalogs/spicyentities/key-indexes/v1/<sha256>.parquet`, and must be rebuilt when a table's files change. A publish without the option leaves them out.
- `src/spicyentities/refresh.py` and `.github/workflows/release-refresh.yml`: Fail-closed `seed-vNext` refresh orchestrator (`check`, `run`, `summary`) and scheduled/manual GitHub Actions release refresh workflow.
- `src/spicyentities/viewer.py` and `viewer/theme.json`: DDK viewer configuration generator and Entity Profile theme.
- `fixtures/`: Digest-pinned in-repo inputs (RefSpec Agency Registry View 1.9 and earlier issuance and judgement inputs, agency termination history, 3M SAM public fixture).
- `bundles/phase2.pin.json` and `ledger/`: Digest pins for external Phase 2 acquisition bundles (`SPICYENTITIES_BUNDLES_ROOT`) and the append-only sharded entity ID ledger (`SPICYENTITIES_LEDGER_STORE`).
- `tests/`: Offline unit tests, privacy/audience tests, public exporter tests, acquisition tests, and DocSpec SQL guard failcases (`tests/failcases/`, `tests/test_failcases.py`).

## Local Editable Overrides (Cross-Repo Maintainers)

Contributors hacking on `data-design-kit` or `refspec` alongside `spicyentities` do not need to edit `pyproject.toml`. Install local sibling checkouts on top of the locked environment with `uv pip install -e`:

```sh
uv sync --frozen
uv pip install --no-deps -e ../data-design-kit -e ../spicy-stack/RefSpec
```

Or point `UV_OVERRIDE` at a local requirements override file (e.g. `data-design-kit @ file:///path/to/data-design-kit`) during local development, keeping committed `pyproject.toml` and `uv.lock` pinned to public upstream commits.

## License

Licensed under the [Apache License, Version 2.0](LICENSE) (see [NOTICE](NOTICE)). Public federal records published under `https://data.spicygov.ai/spicyentities/` are subject to the statutory restrictions noted above (`52 U.S.C. 30111(a)(4)` and `5 U.S.C. 13107` exclusions).

## Resolve a name or source ID offline

Build a new pack from a public export in the source checkout. Get the
SHA-256 of `publication.v1.json` from the release owner. The builder checks
the publication pin and privacy result, verifies the files it uses, and
checks their audiences and ownership. It indexes the labels and identifiers
current on that release's effective date. It excludes birth dates, private
decisions, relationships, free-text evidence and contact details. Names
and public source IDs are intentional contents.

```sh
uv run --frozen python -m spicyentities.resolver_pack /path/to/public /path/to/new-pack \
  --publication-sha256 "$PUBLICATION_SHA256"
```

The build reports the database digest, `sealSha256` and results on
`evaluation/challenge.jsonl`. It refuses contradictory identities or a
match on an unknown-name control before installing the new directory.
Unavailable public endpoints and unlabeled pairs have separate counts.
The public exporter excludes negative judgements. The private catalog's
challenge gate remains responsible for required negatives. The resolver
uses only the catalog's admitted public owners and abstains on conflicting
name and identifier inputs.

The refresh command builds the pack from the audited export in both dry
runs and real releases. The dry run reports the intended keys and writes
nothing to the bucket. A real release uploads and checks `resolver.sqlite3`
and `resolver.json` before selecting `publication.v1.json`. Conflicting files
under an existing release key stop the upload. Use a fresh release or a
separate prefix if the search input changes. A subsequent DDK update can
fail independently. In that case the refresh reports `ok=false` and
`published=true` and preserves the public release receipt for recovery.
`published=true` means the store acknowledged the manifest write. Check
`selectionVerified` before relying on that selection. A failed readback
stops the DDK update and leaves the current selection unconfirmed.

Read `stages.publish.publicRelease.resolver` in the refresh receipt (or
`resolver` in the direct publisher receipt). Its `prefix` locates both files
under the release. Its `publicationSha256` must match the selected
publication file. The publication object's `resolver-seal-sha256` metadata
records the same `sealSha256` as the receipt. A release ID alone cannot
identify the exact bytes. The hosted MCP operator must approve and mount the
matching pack before enabling candidate lookups.

Keep the approved seal digest separately. Mount the pack read-only and
verify once per process. Use a different directory and reader for a new
release. The reader uses Python's SQLite with FTS5 and the zero-dependency
`spicy-docs-persons` package already pinned here.

```python
from pathlib import Path
from spicyentities.resolver import Resolver

with Resolver(Path("/path/to/new-pack"), seal_sha256=approved_seal) as reader:
    reader.resolve("Election Assistance Commission", role="federal_agency")
    reader.resolve("Hart InterCivic", entity_kind="organization", state="TX")
    reader.resolve(source_system="bioguide", source_identifier="S000148")
```

A `MATCH` identifies a single supported current owner with the matched
label or identifier. Confidence describes the evidence type.
An organization name can omit a common legal suffix, but two explicit legal
forms stay distinct. Person names require a first and family name. The
closed-roster matcher checks nicknames and conflicting qualifiers. A title
is evidence for matching only and cannot establish service on a given date.

`AMBIGUOUS` lists competing owners in stable ID order. The display limit
never decides uniqueness. `ABSTAIN` reports a missing, conflicting or
overbroad input. Unverified acronyms stay unresolved. The optional
`as_of_date` must equal the snapshot date. Failures to verify or read the
pack raise errors. Use `TEST_SPICYENTITIES_V42_PACK` and
`TEST_SPICYENTITIES_V42_SEAL` with `pytest -qs tests/test_resolver.py` for
the retained public benchmark, including separate startup and lookup timings.

## Resolve state, county and court records

Check the release manifest for `government_units`, `government_unit_codes`
and `government_unit_events` before joining these records. Older releases
can omit them. A `gov_unit` identifier belongs to a jurisdiction, court or
statistical area. A government agency can still have its own organization ID.

Keep leading zeros in `census_state_fips` and `census_county_fips`. Match the
source system and code on the date of the observation. Keep unmatched inputs
in the result. For example, after opening the listed Parquet files as DuckDB
views, this query traces both sides of a county code change.

```sql
WITH observations(code, day_observed) AS (
  VALUES ('46113', DATE '2015-04-30'), ('46102', DATE '2015-05-01')
)
SELECT o.*, c.gov_unit_id, c.evidence_locator, c.recorded_at
FROM observations o
LEFT JOIN government_unit_codes c
  ON c.source_system = 'census_county_fips'
 AND c.source_identifier = o.code
 AND (c.valid_from IS NULL OR o.day_observed >= c.valid_from)
 AND (c.valid_through IS NULL OR o.day_observed <= c.valid_through)
ORDER BY o.day_observed;
```

Both rows should return the same ID. Use `recorded_at` for when the source
was observed. Use `valid_from` and `valid_through` for when a code applies.
A split can have several successors. Preserve every branch in
`current_successor_entity_ids` and leave an ambiguous location unresolved.
Use `courtlistener_court` and the opinion date to check court coverage.
This set excludes tribal courts and attorneys general.

For the local government integration check, set
`SPICYENTITIES_GOV_UNIT_INPUTS` to the reviewed consumer input manifest,
`SPICYENTITIES_UNIT_PUBLIC_DIR` to the local export root, and
`SPICYENTITIES_UNIT_POINTER_SHA256` to the approved digest of
`publication.v1.json`. Run `pytest -q tests/test_government_consumers.py`.

## Public identity links

The public form is `https://id.spicygov.ai/<kind>/<16-hex>` (ss-hmgh).
Use the issued prefix `person`, `org` or `gov_unit` for the path segment.
For example, `person:494019d4083c3e30` becomes
`https://id.spicygov.ai/person/494019d4083c3e30`.
The ledger, Parquet files, and catalog retain the original opaque IDs.
Keep local `urn:rkaf` references private.

Use `spicyentities.public_ids.public_url` and `entity_id_from_url` for a
lossless conversion. Check existence and public visibility against the
selected release before displaying a link. A retired ID keeps its original
link and its own history, including every documented successor. A formatter
cannot establish visibility, choose among successors, or deploy a web route.
The namespace decision alone does not establish that the host serves links.
