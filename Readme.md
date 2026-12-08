-- Freight special row (from Redshift sp_initload_dim_product_attribute; one-time row in prod, key 683687)
INSERT INTO cap_enterprise_data_tst.common_silver.dim_product_attribute
  (item_number, product_description, product_name, cap_product_number,
   edw_process_key, insert_data_source_key, update_data_source_key, rec_insert_date, rec_update_date)
SELECT 'Freight', 'Freight Item', 'Freight Item', 'Freight',
       p_process_key, 0, 0, v_now, v_now
WHERE NOT EXISTS (SELECT 1 FROM cap_enterprise_data_tst.common_silver.dim_product_attribute
                  WHERE item_number = 'Freight');