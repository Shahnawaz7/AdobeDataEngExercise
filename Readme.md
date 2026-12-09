-- 1. Confirm the timing: versions, operation (overwrite), dates
describe history d365_uat.default.salesline limit 10;

-- 2. Did the version before Dec 3 have duplicates? (use a version number from step 1)
select count(*) from (
  select Id from d365_uat.default.salesline version as of <old_version>
  group by Id having count(*) > 1);

-- 3. Is TST clean?
select count(*) from (
  select Id from d365_tst.default.salesline group by Id having count(*) > 1);

-- 4. Is it only salesline? Check the other key tables too
select 'salestable' t, count(*) from (select Id from d365_uat.default.salestable group by Id having count(*) > 1)
union all
select 'xxcapspintable', count(*) from (select Id from d365_uat.default.xxcapspintable group by Id having count(*) > 1)
union all
select 'inventtable', count(*) from (select Id from d365_uat.default.inventtable group by Id having count(*) > 1)
union all
select 'custtable', count(*) from (select Id from d365_uat.default.custtable group by Id having count(*) > 1);