"""Private names and roles from verified registers. Never move a number between parties."""

INPUTS = (
    "d_cms_medicare_provider", "d_cms_open_payments_summaries", "d_cms_part_b_manufacturer_associations",
    "d_fara_registrants", "d_fara_foreign_principals", "d_agency_projection",
    "d_agency_registry_organizations", "d_agency_registry_aliases", "d_court_people_schools", "cc",
    "g_oira_meetings", "spicyregs_oira_meetings", "spicyregs_fcc_filings", "d_fcc_filings",
    "spicyregs_state_comments", "b_irs527_form8871", "rel", "d_fec_committee_history",
    "d_scorecard_publishers", "d_usaspending_recipients", "spicyregs_usaspending_recipients",
    "b_sam_entities", "spicyregs_sam_entities", "sx",
)

# Keep a physical row number for every observation, including repeated records.
# Systems ending in _record locate an observation only, never a party ID.
def _rows(table, system, identifier, name, role, *, condition="true", start="NULL", end=None,
          tier="source", extra=""):
    key = identifier or f"'{table}:'||file_row_number"
    return f"""
        SELECT '{system}' AS system, ({key})::VARCHAR AS source_id,
               ({name})::VARCHAR AS name, '{role}' AS role,
               ({start})::DATE AS start_on, ({end or start})::DATE AS end_on,
               '{tier}' AS tier, to_json(struct_pack(source_sha256:=file_sha256,
                 record:='{table}#'||file_row_number{extra}))::VARCHAR AS locator
        FROM {table} WHERE {condition}"""


def _health():
    # The same provider field contains surnames for individuals. A hospital
    # profile, a reporting company and a provider have separate key spaces.
    return [
        _rows("d_cms_medicare_provider", "npi", "npi", "last_or_organization_name", "provider",
              condition="entity_type='O' AND coalesce(trim(first_name),'')='' AND "
                        "regexp_full_match(npi,'[0-9]{10}') AND (raw_row_json->>'Rndrng_NPI')=npi "
                        "AND (raw_row_json->>'Rndrng_Prvdr_Last_Org_Name')=last_or_organization_name",
              start="make_date(benefit_year::INT,1,1)", end="make_date(benefit_year::INT,12,31)"),
        *[_rows("d_cms_open_payments_summaries", system, "native_id", "name", role,
                condition=f"aggregation_level='{level}'",
                start="make_date(program_year::INT,1,1)", end="make_date(program_year::INT,12,31)")
          for level, system, role in (("entities", "cms_reporting", "reporting_company"),
                                      ("hospitals", "cms_hospital", "teaching_hospital"))],
        _rows("d_cms_part_b_manufacturer_associations", "cms_record", None,
              "manufacturer_name", "manufacturer", tier="review"),
    ]


def _foreign():
    # A registration number in a principal row belongs to the agent.
    # An unreported end date proves only the registration observation.
    return [
        _rows("d_fara_registrants", "fara_registrant", "registration_number", "registrant_name",
              "registrant", condition="trim(raw_fields_json->>'Name')=trim(registrant_name) "
              "AND registration_date IS NOT NULL",
              start="registration_date", end="greatest(termination_date,registration_date)",
              tier="review", extra=", source_record:=source_record_id, termination:=termination_date, "
              "date_warning:=termination_date<registration_date"),
        _rows("d_fara_foreign_principals", "fara_principal_record", "source_record_id",
              "principal_name", "principal", tier="review",
              condition="trim(raw_fields_json->>'Foreign_principal')=trim(principal_name)",
              extra=", registration:=registration_date, termination:=termination_date"),
    ]


def _public_bodies():
    return [
        _rows("d_agency_registry_organizations", "federal_register_agency", "fr_id", "name", "agency"),
        *[_rows("d_agency_projection", "federal_register_agency", "split_part(org,':',4)", label,
                "agency_alias", condition="regexp_full_match(org,'urn:ref:federal-register-agency:[0-9]+') "
                "AND ends_with(relation,'#sameEntityAs')")
          for label in ("pref_label", "unnest(aliases)")],
        _rows("d_agency_registry_aliases", "agency_record", "alias_id", "name_key", "alias_reading",
              tier="review", extra=", target:=target"),
        _rows("d_court_people_schools", "court_school", "school_id", "name", "school"),
        _rows("cc", "courtlistener_court", "court_id", "full_name", "court", start="start_date",
              end="coalesce(end_date,start_date)",
              condition="end_date IS NULL OR end_date>=start_date"),
    ]


def _reports():
    # Name-only roles never inherit the ID of a committee, filer, customer,
    # employer or grantor. Exclude contributor, individual and payment fields.
    return [
        _rows("spicyregs_state_comments", "state_record", None, "organization", "declared",
              tier="review", start="try_cast(posted_date AS DATE)", extra=", jurisdiction:=jurisdiction"),
        *[_rows(table, "meeting_record", None, "requestor_organization", "requestor",
                tier="review", start="try_cast(meeting_date AS DATE)")
          for table in ("g_oira_meetings", "spicyregs_oira_meetings")],
        *[_rows("spicyregs_fcc_filings", "fcc_record", None,
                f"unnest(cast({field}_json::json AS VARCHAR[]))", field, tier="review",
                start="try_cast(date_submission AS DATE)")
          for field in ("lawfirms", "filers")],
        *[_rows("d_fcc_filings", "fcc_record", None, f"(unnest({field})).name", field, tier="review",
                start="try_cast(date_submission AS DATE)") for field in ("lawfirms", "filers")],
        _rows("b_irs527_form8871", "political_record", None, "organization_name", "political_filer",
              tier="review"),
        _rows("rel", "political_record", None, "entity_name", "related_organization", tier="review",
              condition="""EXISTS (SELECT 1 FROM b_irs527_form8871 f
                  WHERE f.form_id_number=rel.form_id_number AND f.ein=rel.ein
                    AND f.organization_name=rel.org_name AND f.source_sha256=rel.source_sha256)"""),
        _rows("d_fec_committee_history", "election_record", None, "connected_organization_name",
              "connected_organization", tier="review", extra=", cycle:=cycle"),
        _rows("d_scorecard_publishers", "scorecard_publisher", "publisher_id", "name", "publisher"),
        _rows("sx", "registration_record", None, "name_raw", "firm_observation",
              condition="classification_raw='Firm' AND regexp_full_match(uei,'[A-Z0-9]{12}')",
              tier="review", start="try_cast(snapshot_date AS DATE)"),
    ]


def _federal():
    return [
        *[_rows(table, "sam", "uei", name, role, condition="regexp_full_match(uei,'[A-Z0-9]{12}')")
          for table in ("b_sam_entities", "spicyregs_sam_entities")
          for name, role in (("legal_business_name", "legal"), ("dba_name", "trade"))],
        *[_rows(table, "sam", "uei", "name", "recipient", condition="recipient_level='R' "
                 "AND regexp_full_match(uei,'[A-Z0-9]{12}')")
          for table in ("d_usaspending_recipients", "spicyregs_usaspending_recipients")],
    ]


_HISTORY = """
SELECT 'ror' AS system,n.source_id,n.value AS name,
       CASE WHEN n.kind='name' THEN 'research_name' ELSE 'research_alias' END AS role,
       NULL::DATE AS start_on,NULL::DATE AS end_on,
       CASE WHEN n.role='acronym' OR NOT EXISTS (
            SELECT 1 FROM education s WHERE s.source='ror' AND s.source_id=n.source_id
                AND s.role='registry_status' AND s.value='active') THEN 'review' ELSE 'source' END AS tier,
       to_json(struct_pack(source_sha256:=n.source_sha256,record:=n.locator,
                           observed:=n.observed_on,field:=n.role))::VARCHAR AS locator
FROM education n WHERE n.source='ror' AND n.kind IN ('name','alias')
UNION ALL
SELECT 'sam',source_id,value,role,NULL::DATE,NULL::DATE,'source',
       to_json(struct_pack(source_sha256:=source_sha256,record:=locator,observed:=observed_on))::VARCHAR
FROM sam WHERE source_system='sam' AND regexp_full_match(source_id,'[A-Z0-9]{12}')
 AND ((source='sam:entityData' AND kind IN ('name','trade_name') AND role IN ('legal','trade'))
   OR (source='usaspending:recipient-profile' AND role='alternate' AND kind='name'))
"""


def build(con):
    """A current source owner can back a matching label, never a new identifier."""
    statements = [_HISTORY, *_health(), *_foreign(), *_public_bodies(), *_reports(), *_federal()]
    con.execute("CREATE TEMP VIEW registry_input AS " + "\nUNION ALL\n".join(statements))
    con.execute("""
        CREATE TEMP TABLE registry_evidence AS
        WITH eligible AS (
          SELECT r.*,CASE WHEN r.tier='source' AND r.role IN ('research_name','legal','agency','court')
                             AND bridge_key(o.canonical_name)=bridge_key(r.name)
                          THEN o.org_id END AS owner
          FROM registry_input r
          LEFT JOIN identifiers i ON i.entity_kind='organization'
                AND i.source_system=r.system AND i.source_identifier=r.source_id
                AND i.valid_from IS NULL AND i.valid_through IS NULL
          LEFT JOIN organizations o ON o.org_id=i.org_id AND o.status='active' AND o.audience='publishable'
          WHERE nullif(trim(r.source_id),'') IS NOT NULL AND nullif(trim(r.name),'') IS NOT NULL
        )
        SELECT system,source_id,name,role,start_on,end_on,owner AS org_id,
               CASE WHEN owner IS NOT NULL THEN 'catalog' ELSE tier END AS tier,locator FROM eligible
    """)
    return dict(con.execute("SELECT system,count(*) FROM registry_evidence GROUP BY 1").fetchall())
