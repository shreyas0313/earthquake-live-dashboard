# Databricks notebook source
# MAGIC %run ./00_lib

# COMMAND ----------

cfg = config_from_widgets()
ensure_tables(spark, cfg)

run_id = utc_run_id()
end_day = utc_today()
rows = fetch_window(cfg, end_day, run_id)          # raises FetchError if a day cannot be fetched
write_bronze(spark, cfg, rows)
publish_run_context(run_id, end_day)

features = sum(r[4] for r in rows)
print(f"run {run_id}: archived {len(rows)} daily responses with {features} earthquake features")
