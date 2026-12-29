# Databricks notebook source
# MAGIC %run ./00_lib

# COMMAND ----------

# Run this notebook once, before the job. It creates the tables and checks the connection.
cfg = config_from_widgets()
ensure_tables(spark, cfg)
print(f"Tables ready in {cfg.catalog}.{cfg.schema}")

# COMMAND ----------

# Free Edition only allows outbound internet to a limited set of trusted domains.
# If this says FAILED, read the "If the USGS connection is blocked" section of the README.
print("USGS connection test:", test_usgs_connection(cfg))
print("Source mode:", cfg.source)
