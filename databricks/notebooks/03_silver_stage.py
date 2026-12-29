# Databricks notebook source
# MAGIC %run ./00_lib

# COMMAND ----------

cfg = config_from_widgets()
run_id, end_day = read_run_context()

bronze = latest_bronze_in_window(spark, cfg, end_day)
staged, rejects = clean_and_split(parse_features(bronze), run_id)
write_stage(spark, cfg, staged, rejects, run_id)

print(f"run {run_id}: staged {spark.table(cfg.table(T_STAGING)).count()} events, "
      f"rejected {rejects.count()} features")
