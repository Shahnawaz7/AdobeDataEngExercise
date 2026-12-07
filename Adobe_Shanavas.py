# Databricks notebook source
# DBTITLE 1,Initialise the spark libraries
from pyspark.sql.functions import *
from pyspark.sql.types import DoubleType, IntegerType

# COMMAND ----------

# DBTITLE 1,Read Source File
src_df=spark.read.format("csv").option("delimiter","\t").option("header", True).load("dbfs:/FileStore/tables/data.tsv")
src_df=src_df.select(src_df.hit_time_gmt.cast(IntegerType()), "ip", "user_agent", "product_list", "referrer")

# COMMAND ----------

# DBTITLE 1,Preprocessing the input data with revenue
revenue_record_df=src_df.filter("pagename=='Order Complete'")
product_details_without_explode_df=revenue_record_df.withColumn("product_detail", split(col("product_list"),","))
product_details_derived_df=product_details_without_explode_df.select("hit_time_gmt","user_agent", "ip",explode("product_detail").alias("product_sale"))
product_details_revenue_df=product_details_derived_df.withColumn("revenue", split(col("product_sale"),";")[2].cast('int') * split(col("product_sale"),";")[3].cast('double'))
product_details_revenue_df.createOrReplaceTempView("revenue_record")
product_details_revenue_df.display()

# COMMAND ----------

# DBTITLE 1,Preprocessing the input data for lead
lead_df=src_df.filter("referrer not like '%esshopzilla%'")

lead_with_name_df=lead_df.withColumn("pre_url",split(col("referrer"),".com")[0]).withColumn("lead_base_name",element_at(split(col("pre_url"),"\."),-1))
lead_with_name_keyword_df=lead_with_name_df.withColumn("param_string", element_at(split(col("referrer"),"\?"),-1)).withColumn("keyword", expr("lower(CASE WHEN lead_base_name == 'yahoo' THEN  split(split(param_string,'p=')[1],'&')[0] ELSE split(split(param_string,'q=')[1],'&')[0] END)"))

lead_with_name_keyword_df=lead_with_name_keyword_df.select("hit_time_gmt", "user_agent","ip", "lead_base_name", "keyword")
lead_with_name_keyword_df.display()
lead_with_name_keyword_df.createOrReplaceTempView("lead_record")

# COMMAND ----------

# DBTITLE 1,Combine revenue and lead

lead_to_revenue_df=spark.sql("""select l.lead_base_name,l.keyword,SUM(r.revenue) as total_revenue from revenue_record r join  lead_record l 
            on r.user_agent=l.user_agent and r.ip=l.ip and r.hit_time_gmt - 3600 * 24 < l.hit_time_gmt 
            group by lead_base_name, keyword""")
lead_to_revenue_df.display()

# COMMAND ----------

# DBTITLE 1,Presentation to target
final_df=lead_to_revenue_df.select(concat("lead_base_name",lit(".com")).alias("Search Engine Domain"), col("keyword").alias("Search Keyword"), col("total_revenue").alias("Revenue"))
final_df.display()
final_df.repartition(1).sort(desc("Revenue")).write.format("csv").option("delimiter","\t").option("header", True).mode("overwrite").save("dbfs:/FileStore/adobe/result.tsv")


%pip install openpyxl

dbutils.widgets.text("tbl", "", "Target table name")
dbutils.widgets.text("target_schema", "d365_tst.external_staging", "Target catalog.schema")
dbutils.widgets.text("folder", "", "Volume folder (blank = sodm_files/<tbl>)")
dbutils.widgets.text("sheet", "", "Sheet name (blank = first sheet)")
dbutils.widgets.dropdown("write", "no", ["no", "yes"], "Write to table?")

tbl = dbutils.widgets.get("tbl").strip()
target_schema = dbutils.widgets.get("target_schema").strip()
folder = dbutils.widgets.get("folder").strip() or f"/Volumes/d365_tst/external_staging/sodm_files/{tbl}"
sheet = dbutils.widgets.get("sheet").strip() or 0
do_write = dbutils.widgets.get("write") == "yes"

assert tbl, "Set the 'tbl' widget"
target = f"{target_schema}.{tbl}"
print("Folder:", folder)
print("Target:", target)
print("Write: ", do_write)

import pandas as pd
from pyspark.sql import functions as F

files = [f.path for f in dbutils.fs.ls(folder) if f.path.lower().endswith(".xlsx")]
assert len(files) == 1, f"Expected 1 xlsx in {folder}, found {len(files)}"
path = files[0].replace("dbfs:", "")
print("File:", path)

# keep_default_na=False: literal values like 'NA' (Namibia) stay text; only empty cells become null
pdf = pd.read_excel(path, sheet_name=sheet, dtype=str, keep_default_na=False, na_values=[""])
pdf.columns = [c.strip().lower() for c in pdf.columns]
pdf = pdf.apply(lambda s: s.str.strip() if s.dtype == "object" else s)
pdf = pdf.where(pd.notnull(pdf), None)

tgt_cols = {f.name: f.dataType for f in spark.table(target).schema}
missing = [c for c in tgt_cols if c not in pdf.columns]
extra = [c for c in pdf.columns if c not in tgt_cols]
print("Missing in Excel:", missing)
print("Extra in Excel:  ", extra)
print("Rows in file:    ", len(pdf))


raw = spark.createDataFrame(pdf.astype(object).where(pd.notnull(pdf), None))
df = raw.select([
    (F.col(c).cast(t) if c in pdf.columns else F.lit(None).cast(t)).alias(c)
    for c, t in tgt_cols.items()
])

problems = []
for c in tgt_cols:
    if c in pdf.columns:
        before = raw.filter(F.col(c).isNotNull()).count()
        after = df.filter(F.col(c).isNotNull()).count()
        if before != after:
            problems.append(f"{c}: {before} non-null before cast, {after} after")
print("Cast problems:", problems or "none")
print("Current rows in target:", spark.table(target).count())
display(df.limit(10))

assert not missing and not extra, "Fix column mismatches first"
assert not problems, "Fix cast problems first"
if not do_write:
    print("Dry run only. Set 'write' = yes to overwrite", target)
else:
    df.write.mode("overwrite").insertInto(target)
    print("Loaded", spark.table(target).count(), "rows into", target)


print(pdf[pdf["country_name"] == "Namibia"][["country_code__c", "country_name"]])
display(df.filter("country_name = 'Namibia'").select("country_code__c", "country_name"))

CALL cap_enterprise_data_tst.common_silver.sp_dim_location(0, rc);
SELECT rc;
DESCRIBE cap_enterprise_data_tst.common_silver.dim_location;   -- find the country column name
SELECT count(*) AS total, count_if(<country_col> IS NULL OR <country_col> IN ('-1','Unknown')) AS no_country
FROM cap_enterprise_data_tst.common_silver.dim_location;
