select n.nspname as schema_name, p.proname as proc_name
from pg_proc p
join pg_namespace n on n.oid = p.pronamespace
where n.nspname in ('bicom','bisol')
  and p.prosrc ilike '%SOL Ship To%';