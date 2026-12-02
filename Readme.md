-- 1. Bronze tables exist and columns match
DESCRIBE d365_tst.default.globaloptionsetmetadata;   -- need: entityname, optionsetname, option, localizedlabel, externalvalue
DESCRIBE d365_tst.default.pricediscgroup;            -- need: groupid, name
DESCRIBE cap_enterprise_data_tst.common_silver.dim_code;

-- 2. D365 data source row exists (exactly 1)
SELECT * FROM cap_enterprise_data_tst.common_silver.dim_data_source WHERE upper(data_source_code) = 'D365';

-- 3. Baseline
SELECT code_category, count(*) FROM cap_enterprise_data_tst.common_silver.dim_code GROUP BY 1 ORDER BY 1;


DECLARE OR REPLACE VARIABLE rc INT DEFAULT 0;
CALL cap_enterprise_data_tst.common_silver.sp_dim_code_enum_list(0, rc);
SELECT rc;   -- 0 = success

SELECT code_key, count(*) FROM cap_enterprise_data_tst.common_silver.dim_code GROUP BY 1 HAVING count(*) > 1;


-- =====================================================================================
-- sp_dim_code_enum_list  (Databricks version of bicom.sp_dim_code_enum_list)
-- Loads/updates cap_enterprise_data_tst.common_silver.dim_code from 3 sources:
--   1. D365 enumerator lists   d365_tst.default.globaloptionsetmetadata  (was bid365stg.adl_global_option_set_metadata)
--   2. Freight forward          d365_tst.external_staging.stg_freight_forward (was bisol.stg_freight_forward)
--   3. Agreement (line disc)    d365_tst.default.pricediscgroup         (was bid365stg.adl_price_disc_group)
-- Logic kept the same as Redshift: insert new codes, then update changed names.
-- Changes vs Redshift:
--   * schema names -> Unity Catalog three-part names
--   * code_key generated as max(code_key) + row_number()  (Redshift used IDENTITY)  -- TODO: switch if Isaac approves identity columns
--   * sources de-duplicated on the match key (MERGE fails on duplicate matches; Redshift UPDATE...FROM silently picked one)
--   * matches on separate columns instead of concat(category, code_id) (avoids false matches)
--   * name-change check uses null-safe NOT (a <=> b) instead of nvl(a,'X') <> nvl(b,'X')
--   * timestamps: Redshift ran in America/Chicago; v_now converts UTC to Chicago  -- TODO: confirm with Isaac (Chicago vs UTC)
--   * RAISE INFO / set search_path / set timezone / COMMIT removed (not needed in Databricks)
-- =====================================================================================

CREATE OR REPLACE PROCEDURE cap_enterprise_data_tst.common_silver.sp_dim_code_enum_list
  (IN p_process_key INT, INOUT p_return_code INT)
LANGUAGE SQL
SQL SECURITY INVOKER
AS BEGIN
  DECLARE v_now    TIMESTAMP;
  DECLARE v_ds_key INT;
  DECLARE EXIT HANDLER FOR SQLEXCEPTION
  BEGIN
    SET p_return_code = -1;      -- failure
    RESIGNAL;                    -- re-raise the original error message
  END;

  SET p_return_code = -1;        -- default is failure
  SET v_now    = from_utc_timestamp(current_timestamp(), 'America/Chicago');
  SET v_ds_key = (SELECT data_source_key
                    FROM cap_enterprise_data_tst.common_silver.dim_data_source
                   WHERE upper(data_source_code) = 'D365');

  ---------------------------------------------------------------------------------
  -- 1. D365 ENUMERATOR LISTS (global option set metadata)
  ---------------------------------------------------------------------------------
  CREATE OR REPLACE TEMPORARY VIEW src_enum AS
  SELECT code_category, code_id, code_name, code_addl_name
  FROM (
    SELECT concat(upper(a.entityname), ' - ', a.optionsetname)  AS code_category,
           cast(a.option AS STRING)                              AS code_id,
           nvl(a.localizedlabel, a.externalvalue)                AS code_name,
           nvl(a.externalvalue, a.localizedlabel)                AS code_addl_name,
           row_number() OVER (PARTITION BY upper(a.entityname), a.optionsetname, a.option
                              ORDER BY a.localizedlabel)         AS rn
    FROM d365_tst.default.globaloptionsetmetadata a
  ) WHERE rn = 1;

  -- insert new codes
  INSERT INTO cap_enterprise_data_tst.common_silver.dim_code
    (code_key, code_category, code_id, code_name, code_addl_name, integration_id,
     edw_process_key, insert_data_source_key, update_data_source_key, rec_insert_date, rec_update_date)
  SELECT (SELECT coalesce(max(code_key), 0) FROM cap_enterprise_data_tst.common_silver.dim_code)
           + row_number() OVER (ORDER BY s.code_category, s.code_id),
         s.code_category, s.code_id, s.code_name, s.code_addl_name,
         concat(s.code_category, s.code_id),
         p_process_key, v_ds_key, v_ds_key, v_now, v_now
  FROM src_enum s
  LEFT ANTI JOIN cap_enterprise_data_tst.common_silver.dim_code d
    ON d.code_category = s.code_category AND cast(d.code_id AS STRING) = s.code_id;

  -- update changed names
  MERGE INTO cap_enterprise_data_tst.common_silver.dim_code d
  USING src_enum s
    ON d.code_category = s.code_category AND cast(d.code_id AS STRING) = s.code_id
  WHEN MATCHED AND (NOT (d.code_name <=> s.code_name) OR NOT (d.code_addl_name <=> s.code_addl_name)) THEN UPDATE SET
    d.code_name              = s.code_name,
    d.code_addl_name         = s.code_addl_name,
    d.edw_process_key        = p_process_key,
    d.update_data_source_key = v_ds_key,
    d.rec_update_date        = v_now;

  ---------------------------------------------------------------------------------
  -- 2. FREIGHT FORWARD (Katie's Excel staging)
  ---------------------------------------------------------------------------------
  CREATE OR REPLACE TEMPORARY VIEW src_ff AS
  SELECT code_id, code_name, code_addl_name
  FROM (
    SELECT cast(a.customer_number AS STRING) AS code_id,
           a.customer_group                  AS code_name,
           a.country_code                    AS code_addl_name,
           row_number() OVER (PARTITION BY a.customer_number ORDER BY a.customer_group) AS rn
    FROM d365_tst.external_staging.stg_freight_forward a
  ) WHERE rn = 1;

  INSERT INTO cap_enterprise_data_tst.common_silver.dim_code
    (code_key, code_category, code_id, code_name, code_addl_name, integration_id,
     edw_process_key, insert_data_source_key, update_data_source_key, rec_insert_date, rec_update_date)
  SELECT (SELECT coalesce(max(code_key), 0) FROM cap_enterprise_data_tst.common_silver.dim_code)
           + row_number() OVER (ORDER BY s.code_id),
         'FREIGHT FORWARD', s.code_id, s.code_name, s.code_addl_name,
         concat('FREIGHT FORWARD', s.code_id),
         p_process_key, v_ds_key, v_ds_key, v_now, v_now
  FROM src_ff s
  LEFT ANTI JOIN cap_enterprise_data_tst.common_silver.dim_code d
    ON upper(d.code_category) = 'FREIGHT FORWARD' AND cast(d.code_id AS STRING) = s.code_id;

  MERGE INTO cap_enterprise_data_tst.common_silver.dim_code d
  USING src_ff s
    ON upper(d.code_category) = 'FREIGHT FORWARD' AND cast(d.code_id AS STRING) = s.code_id
  WHEN MATCHED AND (NOT (d.code_name <=> s.code_name) OR NOT (d.code_addl_name <=> s.code_addl_name)) THEN UPDATE SET
    d.code_name              = s.code_name,
    d.code_addl_name         = s.code_addl_name,
    d.edw_process_key        = p_process_key,
    d.update_data_source_key = v_ds_key,
    d.rec_update_date        = v_now;

  ---------------------------------------------------------------------------------
  -- 3. AGREEMENT NAME (line discount / price disc group)
  ---------------------------------------------------------------------------------
  CREATE OR REPLACE TEMPORARY VIEW src_agr AS
  SELECT code_id, code_name, code_addl_name
  FROM (
    SELECT cast(a.groupid AS STRING) AS code_id,
           a.name                    AS code_name,
           cast(a.groupid AS STRING) AS code_addl_name,
           row_number() OVER (PARTITION BY a.groupid ORDER BY a.name) AS rn
    FROM d365_tst.default.pricediscgroup a
    WHERE a.name IS NOT NULL
  ) WHERE rn = 1;

  INSERT INTO cap_enterprise_data_tst.common_silver.dim_code
    (code_key, code_category, code_id, code_name, code_addl_name, integration_id,
     edw_process_key, insert_data_source_key, update_data_source_key, rec_insert_date, rec_update_date)
  SELECT (SELECT coalesce(max(code_key), 0) FROM cap_enterprise_data_tst.common_silver.dim_code)
           + row_number() OVER (ORDER BY s.code_id),
         'AGREEMENT NAME', s.code_id, s.code_name, s.code_addl_name,
         concat('AGREEMENT NAME', '~', s.code_id),
         p_process_key, v_ds_key, v_ds_key, v_now, v_now
  FROM src_agr s
  LEFT ANTI JOIN cap_enterprise_data_tst.common_silver.dim_code d
    ON upper(d.code_category) = 'AGREEMENT NAME' AND d.code_addl_name = s.code_addl_name;

  MERGE INTO cap_enterprise_data_tst.common_silver.dim_code d
  USING src_agr s
    ON upper(d.code_category) = 'AGREEMENT NAME' AND cast(d.code_id AS STRING) = s.code_id
  WHEN MATCHED AND (NOT (d.code_name <=> s.code_name) OR NOT (d.code_addl_name <=> s.code_addl_name)) THEN UPDATE SET
    d.code_name              = s.code_name,
    d.code_addl_name         = s.code_addl_name,
    d.edw_process_key        = p_process_key,
    d.update_data_source_key = v_ds_key,
    d.rec_update_date        = v_now;

  SET p_return_code = 0;         -- success
END;

-- ===================================== TESTING ======================================
-- DECLARE OR REPLACE VARIABLE rc INT DEFAULT 0;
-- CALL cap_enterprise_data_tst.common_silver.sp_dim_code_enum_list(0, rc);
-- SELECT rc;   -- expect 0
--
-- SELECT code_category, count(*) FROM cap_enterprise_data_tst.common_silver.dim_code GROUP BY 1 ORDER BY 1;
-- SELECT code_key, count(*) FROM cap_enterprise_data_tst.common_silver.dim_code GROUP BY 1 HAVING count(*) > 1;  -- expect 0 rows
-- DROP PROCEDURE cap_enterprise_data_tst.common_silver.sp_dim_code_enum_list;
