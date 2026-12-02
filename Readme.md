SELECT count(*) FROM cap_enterprise_data_tst.common_silver.dim_code;            -- 14,286
SHOW TABLES IN cap_enterprise_data_tst.common_silver LIKE '*_bak';              -- empty
DESCRIBE TABLE EXTENDED cap_enterprise_data_tst.common_silver.dim_code;         -- code_key: identity

INSERT INTO cap_enterprise_data_tst.common_silver.dim_code
  (code_category, code_id, code_name, edw_process_key, insert_data_source_key, update_data_source_key, rec_insert_date, rec_update_date)
VALUES ('TEST', 'X', 'identity test', 0, 0, 0, current_timestamp(), current_timestamp());

SELECT code_key FROM cap_enterprise_data_tst.common_silver.dim_code WHERE code_category = 'TEST';  -- should be > current max
DELETE FROM cap_enterprise_data_tst.common_silver.dim_code WHERE code_category = 'TEST';