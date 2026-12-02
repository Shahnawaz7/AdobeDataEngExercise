select n.nspname as schema_name,
       c.relname as table_name,
       a.attname as column_name,
       d.adsrc   as default_expr
from pg_attrdef d
join pg_attribute a on a.attrelid = d.adrelid and a.attnum = d.adnum
join pg_class c     on c.oid = d.adrelid
join pg_namespace n on n.oid = c.relnamespace
where n.nspname in ('bicom', 'bisol')
  and d.adsrc ilike '%identity%'
order by 1, 2;

select max(code_key) from bicom.dim_code;