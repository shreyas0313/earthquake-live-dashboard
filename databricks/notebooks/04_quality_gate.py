# Databricks notebook source
# MAGIC %run ./00_lib

# COMMAND ----------

cfg = config_from_widgets()
run_id, end_day = read_run_context()

checks = run_quality_checks(spark, cfg, run_id, end_day)
write_checks(spark, cfg, run_id, checks)
display(spark.createDataFrame(
    [(c.name, c.passed, c.blocking, c.detail) for c in checks],
    "check_name STRING, passed BOOLEAN, blocking BOOLEAN, detail STRING"))

# A blocking failure stops the job here, so the merge and the gold tables never change.
failures = blocking_failures(checks)
if failures:
    raise RuntimeError("Quality gate failed, nothing was published: "
                       + "; ".join(f"{c.name} ({c.detail})" for c in failures))
print("Quality gate passed")
