df.write.mode("overwrite").insertInto(target)
print("Loaded", spark.table(target).count(), "rows into", target)