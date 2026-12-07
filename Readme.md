dbutils.widgets.text("tbl", "")
dbutils.widgets.text("target_schema", "d365_tst.external_staging")
tbl = dbutils.widgets.get("tbl")
target = f"{dbutils.widgets.get('target_schema')}.{tbl}"
folder = f"/Volumes/d365_tst/external_staging/sodm_files/{tbl}"