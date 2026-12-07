select prosrc from pg_proc p
join pg_namespace n on n.oid = p.pronamespace
where n.nspname = 'bisol' and p.proname = 'sp_stg_sol_sales_order';