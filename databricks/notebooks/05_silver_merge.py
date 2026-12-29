# Databricks notebook source
# MAGIC %run ./00_lib

# COMMAND ----------

cfg = config_from_widgets()
result = merge_into_silver(spark, cfg)
print("MERGE result:", result)
print("silver_earthquakes rows:", spark.table(cfg.table(T_SILVER)).count())
