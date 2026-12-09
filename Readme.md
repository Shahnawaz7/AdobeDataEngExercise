select cap_product_number_rolled,
       count(*) as items,
       sum(case when nullif(trim(item_category_rsevl), '') is null then 1 else 0 end) as blank_rsevl,
       count(distinct nullif(trim(item_category_rsevl), '')) as distinct_rsevl,
       sum(case when nullif(trim(item_category_product_line), '') is null then 1 else 0 end) as blank_line,
       count(distinct nullif(trim(item_category_product_line), '')) as distinct_line
from bicom.dim_product_attribute
where (insert_data_source_key = 7 or update_data_source_key = 7)
  and trim(item_number) not in ('', '0', '1')
group by 1
having (sum(case when nullif(trim(item_category_rsevl), '') is null then 1 else 0 end) > 0
        and count(distinct nullif(trim(item_category_rsevl), '')) >= 1)
    or (sum(case when nullif(trim(item_category_product_line), '') is null then 1 else 0 end) > 0
        and count(distinct nullif(trim(item_category_product_line), '')) >= 1)
order by blank_rsevl desc
limit 50;