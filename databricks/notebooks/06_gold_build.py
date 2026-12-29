# Databricks notebook source
# MAGIC %run ./00_lib

# COMMAND ----------

cfg = config_from_widgets()
build_gold(spark, cfg)

display(spark.table(cfg.table("gold_daily_summary")).orderBy(F.col("event_date").desc()).limit(14))
