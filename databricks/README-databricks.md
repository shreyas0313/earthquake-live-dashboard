# Earthquake pipeline on Databricks

A fully automated pipeline built on Databricks. Every morning a scheduled job:

1. **Fetches** the last 3 days of earthquakes from the USGS Earthquake API (worldwide, magnitude 2.5 and up).
2. **Archives** each raw response in a bronze Delta table, so any later step can be replayed.
3. **Cleans** the data in Spark: parses the JSON, fixes types, rejects unusable rows (with a reason), flags odd values, and keeps the newest version of each revised event.
4. **Checks** quality. If a blocking check fails, the job stops before anything is published.
5. **Merges** clean events into a silver Delta table (idempotent: re-running never duplicates or rolls back an event).
6. **Builds** gold summary tables that feed an AI/BI dashboard.

```
bronze_fetch -> silver_stage -> quality_gate -> silver_merge -> gold_build
  (fetch,        (parse,         (blocking        (MERGE into     (summary tables
   archive raw)   clean, split)   checks)          silver)         for the dashboard)
```

## Before you start: the Free Edition network limit

Databricks Free Edition restricts outbound internet access for serverless compute to a limited set of trusted domains. Databricks staff have said there is no public list of allowed domains, so **the USGS API may be blocked**. Run notebook `01` first. It prints the result of the connection test:

- `USGS connection test: HTTP 200, ...` means automatic fetching works. Continue with the steps below.
- `USGS connection test: FAILED ...` means the API is blocked. Options:
  1. **Volume fallback (not fully automatic).** Open the USGS query in your browser (browser downloads are not restricted), save the response as `usgs_YYYY-MM-DD.geojson`, and upload it to the Volume folder `/Volumes/workspace/earthquake/landing/`. Then set the job parameter `source` to `volume`. Everything after the fetch still runs automatically, but you upload one file per day.
  2. **Use a 14-day trial workspace** on AWS, Azure or GCP. Databricks staff say trial workspaces have no egress restriction. The job then runs exactly as described here.
  3. **Pick a dataset from an allowed host** if the USGS API is blocked and you prefer a fully automatic pipeline on Free Edition.

Free Edition also limits you to 5 concurrent job tasks, one SQL warehouse (2X-Small), and one active Lakeflow pipeline. When you exceed the daily compute quota, compute stops until the limit resets. This pipeline is light, so it should not reach that quota.

## Set-up (about 30 minutes, all in the browser)

1. **Create a folder.** In the workspace sidebar, click **Workspace → Create → Folder** and name it `earthquake_pipeline`.
2. **Import the notebooks.** Open the folder, click **Create → Notebook**, and use the import option to upload the files from the `notebooks/` folder of the zip: `00_lib.py`, `01_setup_and_connection_test.py`, `02_bronze_fetch.py`, `03_silver_stage.py`, `04_quality_gate.py`, `05_silver_merge.py`, `06_gold_build.py` and `07_dashboard_queries.sql`. Databricks recognises the first line of each `.py` file as a notebook.
3. **Check the catalog name.** Open the Catalog Explorer. The notebooks assume the catalog is named `workspace`. If yours is different, change the `catalog` parameter in each job task (and the table names in `07_dashboard_queries.sql`).
4. **Run notebook 01** with serverless compute. It creates the tables and runs the connection test (see above).
5. **Create the job.** Click **Jobs & Pipelines → Create → Job** and add five tasks. The task names must match exactly, because the downstream tasks read the run id from `bronze_fetch`:

   | Task name | Notebook | Depends on |
   |---|---|---|
   | `bronze_fetch` | `02_bronze_fetch` | none |
   | `silver_stage` | `03_silver_stage` | `bronze_fetch` |
   | `quality_gate` | `04_quality_gate` | `silver_stage` |
   | `silver_merge` | `05_silver_merge` | `quality_gate` |
   | `gold_build` | `06_gold_build` | `silver_merge` |

   Set the job parameters: `catalog` = `workspace`, `schema` = `earthquake`, `source` = `usgs_api`, `lookback_days` = `3`, `min_magnitude` = `2.5`. Use serverless compute for every task.
6. **Load the history once.** Click **Run now with different parameters** and set `lookback_days` to `60`. This loads 60 days. Afterwards, leave it at `3`.
7. **Schedule it.** Under **Schedules & triggers**, add a daily schedule at **09:00** in the **Asia/Kolkata** time zone. Free Edition may not offer every trigger option. If scheduling is missing, click **Run now** each day, or tell me and we will look at another option.
8. **Build the dashboard.** Open `07_dashboard_queries.sql` and run each query in the SQL editor to check it works. Then create an AI/BI dashboard, add each query as a dataset, and lay out the charts: KPI tiles, daily trend, magnitude bands, top regions, a map of the last 30 days, and depth against magnitude. Publish it. Databricks also documents [scheduled dashboard updates and subscriptions](https://docs.databricks.com/aws/en/dashboards/share/schedule-subscribe) if you want the dashboard refreshed on its own.

## What is stored

| Table | Layer | What it holds | Written by |
|---|---|---|---|
| `bronze_usgs_responses` | Bronze | Each daily API response as text, with fetch time and run id. Append only. | `02` |
| `staging_events` | Staging | This run's cleaned events, replaced each run. | `03` |
| `silver_rejected_events` | Quarantine | Rejected features with the reason and the original JSON. | `03` |
| `dq_results` | Audit | Every quality check, every run. | `04` |
| `silver_earthquakes` | Silver | One row per earthquake, merged. | `05` |
| `gold_daily_summary`, `gold_region_summary`, `gold_magnitude_summary` | Gold | Summary tables for the dashboard. | `06` |
| `gold_events_last_30_days` | Gold | Points for the map and the depth chart. | `06` |
| `gold_pipeline_health` | Gold | When data was last fetched and refreshed. | `06` |

## Quality rules

| Rule | Blocking? | What it checks |
|---|---|---|
| `window_complete` | yes | Every day in the window has a successful response |
| `staged_rows_present` | yes | At least one event survived cleaning |
| `reject_rate` | yes | At most 5% of features were rejected |
| `missing_coordinates` | yes | At most 1% of events have no latitude |
| `event_ids_unique` | yes | One row per event id in staging |
| `missing_magnitude` | no (warning) | Warns above 5% |
| `feed_fresh` | no (warning) | Warns if the newest event is over 3 days old |

Rejected rows (no id, no time, impossible coordinates) go to `silver_rejected_events` with the reason. Odd magnitudes and depths are not rejected. The value is blanked and the row gets a `quality_flag`.

## Design choices

- **Bronze is append-only.** Every response is kept, so the silver layer can be rebuilt without calling the API again.
- **The gate comes before the merge.** Cleaned rows go to staging first. Only a passing gate lets them reach the silver table, so a bad feed never reaches the dashboard.
- **Idempotent merge.** Re-running a day produces the same silver rows. An older version of an event never overwrites a newer one.
- **Parameters, not hard-coded values.** Catalog, schema, source, lookback and magnitude threshold are job parameters, so the same code runs the backfill and the daily job.
- **Run id shared between tasks.** `bronze_fetch` publishes one run id and end date with `taskValues`, so each task works on the same batch.

## Limitations

- A revision to an event published more than 3 days ago is not picked up. Raise `lookback_days` for a one-off catch-up run.
- A day with zero events fails the `window_complete` or `staged_rows_present` check. That is deliberate, because an empty response is more often a broken feed than a quiet day.
- Region names come from USGS place text (`Lata, Indonesia` becomes `Indonesia`). US events give a state code such as `CA`.

## Run the tests on your own computer (optional)

The tests use a local Spark session. They need Java 17 or 21.

```bash
pip install -r requirements-local.txt
python -m pytest -q                      # Delta-free run: 8 tests
EQ_USE_DELTA=1 python -m pytest -q       # full run, including MERGE, needs internet access to download Delta jars
```

The MERGE and gold tests need Delta, so they are skipped in the Delta-free run. Those are the parts to check first in Databricks.

## Project layout

```
notebooks/00_lib.py                     shared settings, tables, fetch, cleaning, quality checks, merge, gold
notebooks/01_setup_and_connection_test.py  one-off setup and connection test
notebooks/02_bronze_fetch.py            task 1: fetch and archive
notebooks/03_silver_stage.py            task 2: parse, clean, split rejects
notebooks/04_quality_gate.py            task 3: blocking checks
notebooks/05_silver_merge.py            task 4: MERGE into silver
notebooks/06_gold_build.py              task 5: gold tables
notebooks/07_dashboard_queries.sql      dashboard datasets
tests/test_pipeline_lib.py              local tests
```
