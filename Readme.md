select column_name
from information_schema.columns
where table_schema = 'bicom' and table_name = 'dim_product_attribute'
  and (column_name like '%rsevl%' or column_name like '%line%' or column_name like '%key%');

select case when item_number is null or trim(item_number) = '' then 'BLANK' else item_number end as item,
       count(*) as row_cnt,
       min(rec_insert_date) as first_insert,
       max(rec_insert_date) as last_insert,
       count(distinct trunc(rec_insert_date)) as days_inserted
from bicom.dim_product_attribute
where item_number is null or trim(item_number) in ('', '0', '1')
group by 1
order by 2 desc;

select count(*) as blank_itemid
from bid365stg.adl_invent_table
where itemid is null or trim(itemid) = '';

select count(*) as fact_rows_on_junk
from bisol.fct_sol_sales_order f
join bicom.dim_product_attribute p
  on f.product_attribute_key = p.product_attribute_key
where p.item_number is null or trim(p.item_number) in ('', '0', '1');

select count(*)
from cap_enterprise_data_tst.common_silver.dim_product_attribute
where item_number is null or trim(item_number) in ('', '0', '1');


select cap_product_number_rolled,
       count(*) as items,
       sum(case when nullif(trim(rsevl), '') is null then 1 else 0 end) as blank_rsevl,
       count(distinct nullif(trim(rsevl), '')) as distinct_rsevl,
       sum(case when nullif(trim(product_line), '') is null then 1 else 0 end) as blank_line,
       count(distinct nullif(trim(product_line), '')) as distinct_line
from bicom.dim_product_attribute
where insert_data_source_key = 7 or update_data_source_key = 7
group by 1
having (sum(case when nullif(trim(rsevl), '') is null then 1 else 0 end) > 0 and count(distinct nullif(trim(rsevl), '')) >= 1)
    or (sum(case when nullif(trim(product_line), '') is null then 1 else 0 end) > 0 and count(distinct nullif(trim(product_line), '')) >= 1)
order by blank_rsevl desc
limit 50;

select product_attribute_key, item_number, gl_coa_key, legacy_gl_code_id,
       insert_data_source_key, rec_insert_date
from bicom.dim_product_attribute
where item_number = 'Freight';

select *
from bicom.dim_gl_coa
where gl_coa_key = 14913;

select count(*) from cap_enterprise_data_tst.common_silver.dim_gl_coa;