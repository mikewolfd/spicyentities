"""Private, versioned reference evidence for the regulatory comment reader.

A directory year can locate an old campus. A registration's division can
narrow a question without establishing authorship. A bare taxpayer number
never establishes identity.
"""

from pathlib import Path

from ddk.catalog_delivery import load_catalog_artifacts

from spicyentities import bundles, comment_archive, comment_banks, comment_filer_patterns, comment_nonprofits
from spicyentities import comment_filer_rules, comment_issuers, comment_submissions
from spicyentities.history import runner
from spicyentities.nonprofit_review import _BRIDGE_MACROS


def settings(config: dict) -> dict:
    """Check both the opt-in and its prior decisions before starting a refresh."""
    if not config.get("recovery") or not config.get("recovery_sha256"):
        raise ValueError("Recovery requires a private settings file and its digest")
    job = runner.read_pinned(Path(config["recovery"]), config["recovery_sha256"])
    if not isinstance(job, dict) or "references" in job or "prior_tax_review" not in job:
        raise ValueError("Expected recovery settings with prior tax review and no generated references")
    if not isinstance(job.get("source_names", False), bool):
        raise ValueError("Expected a boolean source_names setting")
    prior = job["prior_tax_review"]
    if not isinstance(prior, dict) or not prior.get("path") or not prior.get("sha256"):
        raise ValueError("Expected a digest-pinned prior tax review")
    if runner.digest(prior["path"]) != prior["sha256"]:
        raise ValueError("Changed prior tax review")
    if "organization_inputs" in job:
        comment_archive.inputs(job)
    if "issuer_submissions" in job:
        comment_submissions.check(job)
    return job


def _catalog(con, release, history_sha256, *, archives=False):
    delivery = load_catalog_artifacts(release.catalog_dir, expected_lock_sha256=release.lock_sha256, audience="local")
    catalog = delivery.catalog
    if not delivery.externally_pinned or catalog["id"] != "urn:spicyentities:catalog":
        raise ValueError("Expected a pinned SpicyEntities catalog")
    current, = (item for item in catalog["releases"] if item["id"] == release.release_id)
    for key, dataset in {
        **({"tax_roster": "source/irs-exempt-organizations-ref",
            "entity_redirects": "linked/entity-redirects"} if archives else {}),
        "originals": "original/originals", "organizations": "linked/organizations",
        "identifiers": "linked/entity-identifiers", "labels": "linked/entity-labels",
        "review_queue": "linked/review-queue", "claims": "source/bundle-identifier-claims",
    }.items():
        ref, = (item["reference"]["value"] for item in catalog["versions"]
                if item["dataset"] == dataset and item["id"] in current["members"])
        path = (release.data_dir / "tables" / (dataset + ".parquet")).resolve(strict=True)
        if path.as_uri() != ref["location"] or runner.digest(path) != ref["sha256"]:
            raise ValueError(f"Changed catalog table {key}")
        con.read_parquet(str(path)).create_view(key)
    if not con.execute("SELECT 1 FROM originals WHERE sha256=? AND starts_with(storage_locator, "
                       "'sources/zz-organization-history-')", [history_sha256]).fetchone():
        raise ValueError("Catalog and comment history disagree")


def _sources(con, config, release, prior):
    history = Path(config["history"])
    selected = runner.read_pinned(history, config["history_sha256"])
    if "organization_inputs" in config:
        _catalog(con, release, config["history_sha256"], archives=True)
    else:
        _catalog(con, release, config["history_sha256"])
    families = _families(con, history, selected, ("education", "sam", "irs"))
    con.read_parquet(prior["path"]).create_view("prior_review")
    return families["sam"]


def _families(con, history, selected, families):
    verified = {}
    for family in families:
        item = selected["families"][family]
        root = history.parent / family / item["fingerprint"]
        parts = runner.read_pinned(root / "parts.json", item["sha256"])
        if (parts["inputs_sha256"] != selected["inputs_sha256"] or parts["family"] != family
                or item["fingerprint"] != parts["fingerprint"] or not parts["parts"]):
            raise ValueError(f"Wrong history generation for {family}")
        con.read_parquet([str(runner.verify_part(root, p)) for p in parts["parts"]]).create_view(family)
        verified[family] = parts["parts"]
    return verified


# Keep *every* annual directory row, including unowned units and homonyms.
# An ID that changed hands within the year cannot identify the whole year.
_SCHOOLS = """
WITH school AS (
    SELECT source_id AS unit, raw_time::INT AS yr, value AS name, source_sha256, locator, region, postal_code
    FROM education
    WHERE kind='name' AND role='institution' AND source_system='ipeds_unitid'
      AND date_basis='ipeds_directory_year'
)
SELECT s.unit, s.yr, s.name, i.org_id, s.source_sha256, s.locator, s.region, s.postal_code
FROM school s LEFT JOIN identifiers i ON s.unit=i.source_identifier
    AND i.source_system IN ('ipeds_unitid','ipeds_unitid_previous')
    AND (i.valid_from IS NULL OR i.valid_from<=make_date(s.yr,1,1))
    AND (i.valid_through IS NULL OR i.valid_through>=make_date(s.yr,12,31))
"""

# The history reader admits original SAM records only with publicDisplayFlag=Y.
# Keep observation dates, never extrapolate division membership to filing time.
_DIVISIONS = """
SELECT i.org_id, s.source_id AS uei, s.value AS division, s.source_sha256, s.locator,
       s.observed_on, s.observed_through
FROM sam s JOIN identifiers i ON i.source_system='sam' AND i.source_identifier=s.source_id
JOIN organizations o ON i.org_id=o.org_id
JOIN sam l ON l.source_sha256=s.source_sha256 AND l.locator=s.locator AND l.source_id=s.source_id
    AND l.source=s.source AND l.kind='name' AND l.role='legal'
WHERE s.source='sam:entityData' AND s.source_system='sam' AND s.kind='name' AND s.role='division'
  AND nullif(bridge_key(s.value),'') IS NOT NULL AND bridge_key(s.value)<>bridge_key(o.canonical_name)
  AND bridge_key(s.value)<>bridge_key(l.value)
  AND (i.valid_from IS NULL OR i.valid_from<=s.observed_on)
  AND (i.valid_through IS NULL OR i.valid_through>=s.observed_on)
"""

# Use one name key for the roster, returns and dispute checks. A grant
# report can veto agreement but never creates positive evidence. Match
# the *same* name and number on the actual return to keep gaps intact.
_NONPROFITS = """
WITH consensus AS (
    SELECT bridge_key(value) AS k, min(source_id) AS ein
    FROM irs
    WHERE source_system='ein' AND kind='name'
      AND role IN ('roster_organization','filer','reported_recipient')
    GROUP BY k
    HAVING min(source_id)=max(source_id)
       AND bool_or(role='roster_organization')
       AND bool_or(role='filer')
), blocked AS (
    SELECT own_ein AS ein FROM prior_review
    UNION ALL SELECT source_identifier FROM identifiers WHERE source_system='ein'
    UNION ALL SELECT source_identifier FROM claims WHERE source_system='ein'
    UNION ALL SELECT holder_identifier FROM claims WHERE holder_system='ein'
    UNION ALL SELECT left_source_identifier FROM review_queue WHERE left_source_system='ein'
    UNION ALL SELECT right_source_identifier FROM review_queue WHERE right_source_system='ein'
), permitted AS (
    SELECT c.* FROM consensus c ANTI JOIN blocked b USING (ein)
    ANTI JOIN prior_review r ON r.name_key=c.k
    ANTI JOIN labels l ON l.entity_kind='organization' AND bridge_key(l.label)=c.k
    UNION ALL
    -- A reviewed owner can retain the same dated, searchable references.
    -- The archive check verifies every approved filing and owner before use.
    SELECT c.* FROM consensus c JOIN (
        SELECT source_identifier AS ein FROM (
            SELECT * FROM claims UNION ALL BY NAME SELECT NULL::VARCHAR AS claim_source WHERE false
        ) WHERE source_system='ein' AND claim_source='comment-nonprofits@1'
    ) a USING(ein)
), eligible AS (
    SELECT * FROM permitted
    WHERE length(k)>=12 AND length(string_split(k,' '))>=3
      AND regexp_full_match(ein,'[0-9]{9}') AND NOT regexp_matches(ein,'^[0-9]00000000$|^999999999$|^123456789$')
), roster AS (
    SELECT e.*, o.source_sha256 AS roster_sha256, o.locator AS roster_locator
    FROM eligible e JOIN irs o ON e.ein=o.source_id AND e.k=bridge_key(o.value)
    WHERE o.kind='name' AND o.source_system='ein' AND o.role='roster_organization'
)
SELECT f.value AS name, r.ein, f.observed_on AS start_on, f.observed_through AS end_on,
       f.source_sha256, f.locator, r.roster_sha256, r.roster_locator
FROM roster r JOIN irs f ON r.ein=f.source_id AND r.k=bridge_key(f.value)
WHERE f.kind='name' AND f.source_system='ein' AND f.role='filer'
  -- Table rows have a generic scope. Direct XML preserves the specific form.
  AND f.scope IN ('own_return', 'own_return_990', 'own_return_990EZ', 'own_return_990PF', 'own_return_990T')
  AND f.date_basis='tax_period' AND f.observed_on<=f.observed_through
"""

# Keep the publisher and identifier together. The same decimal value can
# denote different lobbying clients, registrants and taxpayers. A grant,
# a parent recipient, or an ambiguous party is not the named party.
_SOURCE_NAMES = """
SELECT source_system, source_id, value AS name, source, role, observed_on,
       locator, source_sha256, record_id
FROM sam
WHERE source_system='sam' AND kind='name' AND nullif(trim(value),'') IS NOT NULL
  AND ((role='alternate' AND source='usaspending:recipient-profile' AND observed_on IS NOT NULL)
       -- These snapshots have no observation date. Keep every source key so
       -- a second registration can block a name match even without a catalog ID.
       OR (role='legal' AND source='sam:registration-snapshot'))
UNION ALL
SELECT source_system, source_id, value, source, role, observed_on,
       locator, source_sha256, record_id
FROM irs
WHERE source_system='ein' AND kind='name' AND role='roster_organization'
  AND scope='roster' AND nullif(trim(value),'') IS NOT NULL
UNION ALL
SELECT source_system, source_id, value, source, role, observed_on,
       locator, source_sha256, record_id
FROM civic
WHERE source='lobbying_filings' AND scope='representation_filing'
  AND kind='name' AND date_basis='filing_posted_utc'
  AND ((source_system='lda_client' AND role='client') OR
       (source_system='lda_registrant' AND role='registrant'))
  AND observed_on IS NOT NULL AND nullif(trim(value),'') IS NOT NULL
  AND nullif(trim(record_id),'') IS NOT NULL AND nullif(trim(source_id),'') IS NOT NULL
"""

_TABLES = {"school_names": _SCHOOLS, "divisions": _DIVISIONS, "nonprofit_names": _NONPROFITS}


def collect(config: dict, release, out: Path) -> dict:
    """Prepare digest-pinned evidence for one private refresh, without issuing IDs."""
    job = settings(config)
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    if out.stat().st_mode & 0o077:
        raise ValueError("Recovery evidence requires a private directory")
    prior = job.pop("prior_tax_review")
    references = {}
    counts = {}
    archives = "organization_inputs" in job
    reports = {}
    with runner.connect(out / "scratch", threads=8 if archives else 2,
                        memory="10500MB" if archives else "2600MB") as con:
        con.execute("SET preserve_insertion_order=false")
        sources = {**config, "organization_inputs": job["organization_inputs"]} if archives else config
        sam_parts = _sources(con, sources, release, prior)
        con.execute(_BRIDGE_MACROS)
        tables = _TABLES
        if job.get("source_names"):
            history = Path(config["history"])
            _families(con, history, runner.read_pinned(history, config["history_sha256"]), ("civic",))
            tables = {**tables, "source_names": _SOURCE_NAMES}
        for name, sql in tables.items():
            target = out / (name + ".parquet")
            if target.exists():
                raise FileExistsError(target)
            count, = con.execute(f"COPY ({sql} ORDER BY ALL) TO ? (FORMAT parquet, COMPRESSION zstd)",
                                 [str(target)]).fetchone()
            target.chmod(0o600)
            counts[name] = count
            references[name] = {"path": str(target.resolve()), "sha256": runner.digest(target)}
        if archives:
            reports["organizations"] = comment_archive.collect(con, job, out, references, counts)
            reports["organization_inputs"] = job["organization_inputs"]
            _families(con, history, runner.read_pinned(history, config["history_sha256"]), ("legal",))
            con.read_parquet(references["source_names"]["path"]).create_view("source_names")
            comment_submissions.prepare(con, job)
            if "issuer_submissions" in job:
                reports["issuer_submissions"] = job["issuer_submissions"]
            reports["trade_issuers"] = comment_issuers.collect(con, out, references, counts, former=True)
            pins = bundles.load_pins()
            reports["banks"] = comment_banks.collect(con, pins, out, references, counts, comparison={
                "sam_parts": sam_parts, "catalog_lock": release.lock_sha256, "history_sha256": config["history_sha256"],
            })
            reports["nonprofits"] = comment_nonprofits.collect(con, references, out, pins)
            reports["patterns"] = comment_filer_patterns.collect(
                con, out, catalog_lock=release.lock_sha256, history_sha256=config["history_sha256"],
                inputs_sha256=references["tax_evidence"]["sha256"],
                decisions=comment_nonprofits.review(pins)["decisions"],
            )
            reports["filer_comparisons"] = comment_filer_rules.collect(
                con, out, config, comment_nonprofits.lead_review(pins))
    if runner.digest(prior["path"]) != prior["sha256"]:
        raise ValueError("Prior tax review changed during refresh")
    runner.commit_json(out / "references.json", {
        "history_sha256": config["history_sha256"], "catalog_lock": release.lock_sha256,
        "recovery_sha256": config["recovery_sha256"], "prior_tax_review": prior,
        "counts": counts, "references": references, **reports,
    })
    return {**job, "references": references}
