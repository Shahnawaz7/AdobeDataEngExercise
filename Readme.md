select item_number, product_name, item_type_code, item_type_description,
       product_subtype_classification, item_category_rsevl, item_category_product_line,
       insert_data_source_key, update_data_source_key
from bicom.dim_product_attribute
where cap_product_number_rolled = 'LN39'
order by case when nullif(trim(item_category_rsevl), '') is null then 0 else 1 end, item_number;

select cap_product_number_rolled, item_number, product_name, item_type_code,
       item_category_rsevl, item_category_product_line
from cap_enterprise_data_tst.common_silver.dim_product_attribute
where cap_product_number_rolled in ('SW-NL', 'MTC')
order by 1, 2;