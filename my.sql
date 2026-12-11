-- Converted from Redshift bicom.sp_dim_customer_attribute
-- Source: caporg/aws-infra .../sales-order-datamart/redshift/redshift-stored-procedures/sp_dim_customer_attribute.sql (339 lines)
-- Target: cap_enterprise_data_tst.common_silver.dim_customer_attribute (customer_attribute_key = identity)
-- Conversion rules: SODM_Proc_Conversion_Guide.md. Search "REVIEW" for points to confirm with Isaac.
--
-- Steps (same order as Redshift):
--  (1) Unknown row (-1)
--  (2) Insert new customers from custtable (keys -1; filled by step 3)
--  (3) Main upsert: name, alias, record type, org/person/member keys, since date, physical location, country, group, flags
--  (4) Freight-forward customers: country + domestic_intl_flag override from dim_code
--  (5) Invoice statement delivery method
--  (6) Upper-case customer_group and domestic_intl_flag
--  (7) integration_id = 'linedisc:' || linedisc || agreement name
--  (8) Carrier delivery / provider / invoice

CREATE OR REPLACE PROCEDURE cap_enterprise_data_tst.common_silver.sp_dim_customer_attribute(
  IN p_process_key INT,
  INOUT p_return_code INT
)
LANGUAGE SQL
SQL SECURITY INVOKER
AS BEGIN
  DECLARE v_now TIMESTAMP DEFAULT from_utc_timestamp(current_timestamp(), 'America/Chicago');
  DECLARE v_ds_key INT;

  DECLARE EXIT HANDLER FOR SQLEXCEPTION
  BEGIN
    SET p_return_code = -1;
    RESIGNAL;
  END;

  SET p_return_code = -1;

  SET v_ds_key = (SELECT data_source_key
                  FROM cap_enterprise_data_tst.common_silver.dim_data_source
                  WHERE upper(data_source_code) = 'D365');

  ---------------------------------------------------------------------------
  -- (1) Unknown record: explicit -1, only if missing. Redshift uses edw_process_key = 0, data source 2.
  ---------------------------------------------------------------------------
  INSERT INTO cap_enterprise_data_tst.common_silver.dim_customer_attribute
    (customer_attribute_key, customer_number, customer_name, customer_record_type,
     organization_key, person_key, member_key, physical_location_key, bill_to_location_key,
     pt_billing_contact_key, lap_billing_contact_key, primary_dunning_contact_key, country_key,
     edw_process_key, insert_data_source_key, update_data_source_key, rec_insert_date, rec_update_date)
  SELECT -1, 'Unknown', 'Unknown', 'Unknown',
         -1, -1, -1, -1, -1,
         -1, -1, -1, -1,
         0, 2, 2, v_now, v_now
  WHERE NOT EXISTS (SELECT 1 FROM cap_enterprise_data_tst.common_silver.dim_customer_attribute
                    WHERE customer_attribute_key = -1);

  ---------------------------------------------------------------------------
  -- (2) Insert new customers (identity generates the key - not listed).
  --     Redshift: LEFT JOIN dirpartytable (unused) + left join dim where key is null.
  ---------------------------------------------------------------------------
  INSERT INTO cap_enterprise_data_tst.common_silver.dim_customer_attribute
    (customer_number, organization_key, person_key, member_key, physical_location_key,
     bill_to_location_key, pt_billing_contact_key, lap_billing_contact_key,
     primary_dunning_contact_key, country_key, integration_id, edw_process_key,
     insert_data_source_key, update_data_source_key, rec_insert_date, rec_update_date)
  SELECT DISTINCT
         a.accountnum,
         -1, -1, -1, -1,
         -1, -1, -1,
         -1, -1,
         a.accountnum,
         p_process_key, v_ds_key, v_ds_key, v_now, v_now
  FROM d365_tst.default.custtable a
  LEFT ANTI JOIN cap_enterprise_data_tst.common_silver.dim_customer_attribute ca
    ON a.accountnum = ca.customer_number
  WHERE a.accountnum IS NOT NULL;

  ---------------------------------------------------------------------------
  -- (3) Main upsert ("UPSERT SECTION OF MERGE" in Redshift)
  ---------------------------------------------------------------------------
  CREATE OR REPLACE TEMPORARY VIEW src_cust_attr AS
  SELECT
      a.accountnum                                              AS customer_number,
      coalesce(b.name, ca.customer_name)                        AS customer_name,
      coalesce(b.namealias, ca.alias_name)                      AS alias_name,
      CASE WHEN b.instancerelationtype = 12124 THEN 'Organization'
           WHEN b.instancerelationtype = 14140 THEN 'Person'
           ELSE 'Unknown' END                                   AS customer_record_type,
      coalesce(e.organization_key, -1)                          AS organization_key,
      coalesce(c.person_key, -1)                                AS person_key,
      coalesce(d.member_key, -1)                                AS member_key,
      a.credmancustomersince                                    AS customer_since_date,
      coalesce(CAST(b.primaryaddresslocation AS STRING), ca.physical_location_id) AS physical_location_id,
      coalesce(l1.location_key, -1)                             AS physical_location_key,
      coalesce(l2.location_id, '-1')                            AS bill_to_location_id,   -- REVIEW: computed but never written (see note A)
      coalesce(l2.location_key, -1)                             AS bill_to_location_key,  -- REVIEW: computed but never written (see note A)
      l1.location_country_code                                  AS country_code,
      coalesce(l1.location_country_key, -1)                     AS country_key,
      a.custgroup                                               AS customer_group,
      CASE upper(a.custgroup)
           WHEN 'INTCST'   THEN 'INTERNATIONAL'
           WHEN 'DOMESTIC' THEN 'DOMESTIC'
           WHEN 'CANADA'   THEN 'CANADA'
           ELSE 'UNKNOWN' END                                   AS domestic_intl_flag,
      a.credmanaccountstatusid                                  AS active_status,
      b.xxcapmdmpartyid                                         AS legacy_mdm_id
  FROM d365_tst.default.custtable a
  LEFT JOIN d365_tst.default.dirpartytable b
         ON a.party = b.recid
  LEFT JOIN cap_enterprise_data_tst.common_silver.dim_person c
         ON a.accountnum = c.party_number
  LEFT JOIN cap_enterprise_data_tst.common_silver.dim_member d
         ON a.accountnum = d.party_number
  LEFT JOIN cap_enterprise_data_tst.common_silver.dim_organization e
         ON a.accountnum = e.customer_number
  -- Redshift also LEFT JOINs bicom.dim_party f, but never uses it -> dropped.
  LEFT JOIN cap_enterprise_data_tst.common_silver.dim_location l1
         ON a.accountnum = l1.customer_number
        AND upper(l1.location_role) = 'PHYSICAL'
  LEFT JOIN cap_enterprise_data_tst.common_silver.dim_location l2
         ON a.accountnum = l2.customer_number
        AND upper(l2.customer_site_id) = 'UNSPECIFIED'
        AND upper(l2.location_role) = 'BILL TO'
  JOIN cap_enterprise_data_tst.common_silver.dim_customer_attribute ca
         ON a.accountnum = ca.customer_number
  WHERE a.accountnum IS NOT NULL
  -- REVIEW: MERGE needs one source row per customer. Redshift UPDATE...FROM silently picked one
  -- when a customer had several custtable / location rows. Keep latest custtable recid, then highest location keys.
  QUALIFY row_number() OVER (PARTITION BY a.accountnum
                             ORDER BY a.recid DESC, l1.location_key DESC, l2.location_key DESC) = 1;

  MERGE INTO cap_enterprise_data_tst.common_silver.dim_customer_attribute t
  USING src_cust_attr s
    ON t.customer_number = s.customer_number
  WHEN MATCHED AND (
         NOT (t.customer_name         <=> s.customer_name)
      OR NOT (t.alias_name            <=> s.alias_name)
      OR NOT (t.legacy_mdm_id         <=> s.legacy_mdm_id)
      OR NOT (t.customer_record_type  <=> s.customer_record_type)
      OR NOT (t.organization_key      <=> s.organization_key)
      OR NOT (t.person_key            <=> s.person_key)
      OR NOT (t.member_key            <=> s.member_key)
      OR NOT (t.customer_since_date   <=> s.customer_since_date)
      OR NOT (t.physical_location_id  <=> s.physical_location_id)
      OR NOT (t.physical_location_key <=> s.physical_location_key)
      OR NOT (t.country_code          <=> s.country_code)
      OR NOT (t.country_key           <=> s.country_key)
      OR NOT (t.domestic_intl_flag    <=> s.domestic_intl_flag)
      OR NOT (t.active_status         <=> s.active_status)
      OR NOT (t.customer_group        <=> s.customer_group)
  ) THEN UPDATE SET
      t.customer_name          = s.customer_name,
      t.alias_name             = s.alias_name,
      t.customer_record_type   = s.customer_record_type,
      t.organization_key       = s.organization_key,
      t.person_key             = s.person_key,
      t.member_key             = s.member_key,
      t.customer_since_date    = s.customer_since_date,
      t.physical_location_id   = s.physical_location_id,
      t.physical_location_key  = s.physical_location_key,
      t.country_code           = s.country_code,
      t.country_key            = s.country_key,
      t.customer_group         = s.customer_group,
      t.domestic_intl_flag     = s.domestic_intl_flag,
      t.active_status          = s.active_status,
      t.legacy_mdm_id          = s.legacy_mdm_id,
      t.edw_process_key        = p_process_key,
      t.update_data_source_key = v_ds_key,
      t.rec_update_date        = v_now;

  ---------------------------------------------------------------------------
  -- (4) Freight-forward customers: override country + domestic_intl_flag from dim_code
  --     REVIEW (note B): step 3 resets these every run, step 4 sets them back -> rec_update_date changes daily. Same as Redshift.
  ---------------------------------------------------------------------------
  MERGE INTO cap_enterprise_data_tst.common_silver.dim_customer_attribute t
  USING (
    SELECT a.code_id             AS customer_number,
           a.code_addl_name      AS country_code,
           coalesce(b.country_key, -1) AS country_key,
           a.code_name           AS domestic_intl_flag
    FROM cap_enterprise_data_tst.common_silver.dim_code a
    JOIN cap_enterprise_data_tst.common_silver.dim_country b
      ON a.code_addl_name = b.country_code
    WHERE upper(a.code_category) = 'FREIGHT FORWARD'
    QUALIFY row_number() OVER (PARTITION BY a.code_id ORDER BY a.code_key DESC) = 1
  ) s
    ON t.customer_number = s.customer_number
  WHEN MATCHED AND (
         NOT (t.country_code       <=> s.country_code)
      OR NOT (t.country_key        <=> s.country_key)
      OR NOT (t.domestic_intl_flag <=> s.domestic_intl_flag)
  ) THEN UPDATE SET
      t.country_code           = s.country_code,
      t.country_key            = s.country_key,
      t.domestic_intl_flag     = s.domestic_intl_flag,
      t.edw_process_key        = p_process_key,
      t.update_data_source_key = v_ds_key,
      t.rec_update_date        = v_now;

  ---------------------------------------------------------------------------
  -- (5) Invoice statement delivery method (orgs and people). Redshift does not touch edw_process_key here.
  ---------------------------------------------------------------------------
  MERGE INTO cap_enterprise_data_tst.common_silver.dim_customer_attribute t
  USING (
    SELECT a.accountnum  AS customer_number,
           c2.code_name  AS inv_stmt_delivery_method
    FROM d365_tst.default.custtable a
    LEFT JOIN cap_enterprise_data_tst.common_silver.dim_code c2
      ON CAST(a.xxcapinvstmtdlvmethod AS STRING) = c2.code_id
     AND upper(c2.code_category) = 'CUSTTABLE - XXCAPINVSTMTDLVMETHOD'
    WHERE a.accountnum IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY a.accountnum ORDER BY a.recid DESC) = 1
  ) s
    ON t.customer_number = s.customer_number
  WHEN MATCHED AND NOT (t.inv_stmt_delivery_method <=> s.inv_stmt_delivery_method) THEN UPDATE SET
      t.inv_stmt_delivery_method = s.inv_stmt_delivery_method,
      t.rec_update_date          = v_now;

  ---------------------------------------------------------------------------
  -- (6) Upper-case customer_group and domestic_intl_flag (Redshift does not set rec_update_date here)
  --     REVIEW (note C): step 3 compares raw custgroup to the upper-cased value -> lower/mixed-case groups update every run.
  ---------------------------------------------------------------------------
  UPDATE cap_enterprise_data_tst.common_silver.dim_customer_attribute
     SET customer_group = upper(customer_group)
   WHERE customer_group <> upper(customer_group);

  UPDATE cap_enterprise_data_tst.common_silver.dim_customer_attribute
     SET domestic_intl_flag = upper(domestic_intl_flag)
   WHERE domestic_intl_flag <> upper(domestic_intl_flag);

  ---------------------------------------------------------------------------
  -- (7) integration_id = 'linedisc:' || linedisc || agreement name (no separator - same as Redshift)
  --     dim_code has known duplicate AGREEMENT NAME rows -> dedupe or MERGE fails.
  ---------------------------------------------------------------------------
  MERGE INTO cap_enterprise_data_tst.common_silver.dim_customer_attribute t
  USING (
    SELECT a.customer_number,
           concat('linedisc:', b.linedisc, c.code_name) AS combined_integration_id
    FROM cap_enterprise_data_tst.common_silver.dim_customer_attribute a
    JOIN d365_tst.default.custtable b
      ON a.customer_number = b.accountnum
    JOIN cap_enterprise_data_tst.common_silver.dim_code c
      ON b.linedisc = c.code_addl_name
     AND upper(c.code_category) = 'AGREEMENT NAME'
    WHERE b.linedisc IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY a.customer_number ORDER BY b.recid DESC, c.code_key DESC) = 1
  ) s
    ON t.customer_number = s.customer_number
  WHEN MATCHED AND NOT (t.integration_id <=> s.combined_integration_id) THEN UPDATE SET
      t.integration_id  = s.combined_integration_id,
      t.rec_update_date = v_now;

  ---------------------------------------------------------------------------
  -- (8) Carrier delivery / provider / invoice
  --     Redshift filtered on the select aliases; Databricks needs the source columns.
  ---------------------------------------------------------------------------
  MERGE INTO cap_enterprise_data_tst.common_silver.dim_customer_attribute t
  USING (
    SELECT accountnum            AS customer_number,
           xxcapcarrierdelivery  AS carrier_delivery,
           xxcapcarrierprovider  AS carrier_provider,
           xxcapcarrierinvoice   AS carrier_invoice
    FROM d365_tst.default.custtable
    WHERE xxcapcarrierdelivery IS NOT NULL
       OR xxcapcarrierprovider IS NOT NULL
       OR xxcapcarrierinvoice  IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY accountnum ORDER BY recid DESC) = 1
  ) s
    ON t.customer_number = s.customer_number
  WHEN MATCHED AND (
         NOT (t.carrier_delivery <=> s.carrier_delivery)
      OR NOT (t.carrier_provider <=> s.carrier_provider)
      OR NOT (t.carrier_invoice  <=> s.carrier_invoice)
  ) THEN UPDATE SET
      t.carrier_delivery = s.carrier_delivery,
      t.carrier_provider = s.carrier_provider,
      t.carrier_invoice  = s.carrier_invoice,
      t.rec_update_date  = v_now;

  SET p_return_code = 0;
END;

-- ===========================================================================
-- REVIEW notes for Isaac
-- A. bill_to_location_id / bill_to_location_key are calculated in step 3 but not in the UPDATE SET list,
--    and new rows insert -1. So in Redshift bill_to_location_key probably stays -1 (check prod below).
--    Kept as-is for parity. Same for pt_billing / lap_billing / primary_dunning contact keys (maybe set by another proc?).
-- B. Freight-forward customers flip country back and forth between step 3 and step 4 every run (daily rec_update_date churn).
-- C. customer_group is upper-cased after the compare in step 3 -> mixed-case groups re-update daily.
-- D. Dedupe added in steps 3, 4, 5, 7, 8 (MERGE fails on multiple matches; Redshift picked one silently).
-- E. dim_party join dropped (unused).
-- Photos didn't show lines 76-80 (assumed -1 for member/physical/bill-to/pt/lap keys) and 180-184 (comments) - confirm.
-- ===========================================================================


-- ===========================================================================
-- TESTS (run one block at a time in TST)
-- ===========================================================================

-- 0. Pre-checks: tables exist + columns match
DESCRIBE TABLE cap_enterprise_data_tst.common_silver.dim_customer_attribute;
DESCRIBE TABLE d365_tst.default.custtable;          -- accountnum, party, recid, credmancustomersince, custgroup, credmanaccountstatusid, xxcapinvstmtdlvmethod, linedisc, xxcapcarrier*
DESCRIBE TABLE d365_tst.default.dirpartytable;      -- recid, name, namealias, instancerelationtype, primaryaddresslocation, xxcapmdmpartyid
SHOW TABLES IN cap_enterprise_data_tst.common_silver LIKE 'dim_person|dim_member|dim_organization|dim_location|dim_code|dim_country';

SELECT 'dim_person' t, count(*) FROM cap_enterprise_data_tst.common_silver.dim_person
UNION ALL SELECT 'dim_member', count(*) FROM cap_enterprise_data_tst.common_silver.dim_member
UNION ALL SELECT 'dim_organization', count(*) FROM cap_enterprise_data_tst.common_silver.dim_organization
UNION ALL SELECT 'dim_location', count(*) FROM cap_enterprise_data_tst.common_silver.dim_location
UNION ALL SELECT 'dim_customer_attribute', count(*) FROM cap_enterprise_data_tst.common_silver.dim_customer_attribute;

-- 1. Run
DECLARE OR REPLACE VARIABLE rc INT DEFAULT 0;
CALL cap_enterprise_data_tst.common_silver.sp_dim_customer_attribute(0, rc);
SELECT rc;   -- expect 0

-- 2. Sanity
SELECT count(*) total, count(DISTINCT customer_number) distinct_customers,
       sum(CASE WHEN customer_attribute_key = -1 THEN 1 ELSE 0 END) unknown_rows   -- expect total = distinct, unknown_rows = 1
FROM cap_enterprise_data_tst.common_silver.dim_customer_attribute;

-- 3. Profile (run the same query in Redshift prod on bicom.dim_customer_attribute and compare)
SELECT customer_record_type, domestic_intl_flag,
       count(*) rows_,
       sum(CASE WHEN organization_key      <> -1 THEN 1 ELSE 0 END) has_org,
       sum(CASE WHEN person_key            <> -1 THEN 1 ELSE 0 END) has_person,
       sum(CASE WHEN member_key            <> -1 THEN 1 ELSE 0 END) has_member,
       sum(CASE WHEN physical_location_key <> -1 THEN 1 ELSE 0 END) has_phys_loc,
       sum(CASE WHEN bill_to_location_key  <> -1 THEN 1 ELSE 0 END) has_bill_to,
       sum(CASE WHEN country_key           <> -1 THEN 1 ELSE 0 END) has_country,
       sum(CASE WHEN inv_stmt_delivery_method IS NOT NULL THEN 1 ELSE 0 END) has_inv_stmt,
       sum(CASE WHEN carrier_delivery IS NOT NULL THEN 1 ELSE 0 END) has_carrier,
       sum(CASE WHEN integration_id LIKE 'linedisc:%' THEN 1 ELSE 0 END) has_linedisc
FROM cap_enterprise_data_tst.common_silver.dim_customer_attribute
GROUP BY 1, 2
ORDER BY 1, 2;
