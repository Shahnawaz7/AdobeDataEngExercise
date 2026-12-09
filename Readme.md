select item_type_code,
       count(*) as total,
       sum(case when nullif(trim(item_category_rsevl), '') is null then 1 else 0 end) as blank_rsevl,
       sum(case when nullif(trim(item_category_product_line), '') is null then 1 else 0 end) as blank_line
from bicom.dim_product_attribute
where (insert_data_source_key = 7 or update_data_source_key = 7)
  and trim(item_number) not in ('', '0', '1')
group by 1
order by 3 desc;

select item_number, item_type_code, item_category_rsevl, item_category_product_line,
       insert_data_source_key, update_data_source_key
from bicom.dim_product_attribute
where cap_product_number_rolled in ('SW-NL', 'MTC')
order by 1;