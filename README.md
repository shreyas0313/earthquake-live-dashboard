# Earthquake dashboard: Databricks in, GitHub Pages out

One repository holding everything:

- `databricks/`: the notebooks that fetch, clean and build the gold tables on Databricks (see `databricks/README-databricks.md`).
- `scripts/export_gold.py`: reads the gold tables from Databricks and writes them as JSON.
- `site/index.html`: the live page. It reads the JSON and draws the charts in the browser.
- `.github/workflows/publish.yml`: runs every day, exports the data, and publishes the page to GitHub Pages.

```
Databricks job (09:00 IST)  ->  gold tables
GitHub Actions (10:00 IST)  ->  SQL API export  ->  site/data/*.json  ->  GitHub Pages (live page)
```

## Why GitHub pulls the data, not Databricks pushing it

Databricks Free Edition only allows outbound internet to a limited set of trusted domains, and github.com is probably not on that list. GitHub Actions has full internet access, so it calls Databricks instead. Calls into your Databricks SQL warehouse work from outside.

## Set-up

Work through these in order. Everything is done in the browser.

**1. Databricks: get three values**

- **Host:** the address in your browser when you open Databricks, for example `https://dbc-xxxx.cloud.databricks.com`. Copy only the part up to `.com`.
- **Warehouse id:** click **SQL → SQL Warehouses**, open your warehouse, then **Connection details**. The HTTP path ends with the id: `/sql/1.0/warehouses/<id>`. Copy the id.
- **Token:** click your username (top right) → **Settings → Developer → Access tokens → Manage → Generate new token**. Copy it straight away, because you cannot see it again. If the option is missing on Free Edition, tell me. The fallback is in "If you cannot create a token" below.

**2. Run the Databricks job at least once**, so the gold tables exist. See the earlier instructions.

**3. GitHub: create the repository**

1. On github.com, click **New**, name it `earthquake-live-dashboard`, choose **Public** (GitHub Pages is free for public repositories), and create it.
2. Unzip the project on your computer and upload everything inside it, including the hidden `.github` folder. If that folder does not upload by drag and drop, click **Add file → Create new file**, type `.github/workflows/publish.yml` and paste the contents from the zip.

**4. GitHub: add the three secrets**

Go to **Settings → Secrets and variables → Actions → New repository secret** and add:

| Name | Value |
|---|---|
| `DATABRICKS_HOST` | the host from step 1 |
| `DATABRICKS_TOKEN` | the token from step 1 |
| `DATABRICKS_WAREHOUSE_ID` | the warehouse id from step 1 |

**5. GitHub: turn on Pages**

Go to **Settings → Pages**, and under **Build and deployment** set **Source** to **GitHub Actions**.

**6. Publish the first version**

Open the **Actions** tab, choose **publish-dashboard**, and click **Run workflow**. The `export` job runs the tests and the export. The `deploy` job publishes the page. Both should turn green.

Your live page is at `https://<your-username>.github.io/earthquake-live-dashboard/`. The `deploy` job shows the link.

After this, the page refreshes every day at 10:00 India time, an hour after the Databricks job.

## If the export fails

- **"Missing environment variable"**: one of the three secrets is missing or misnamed.
- **HTTP 401 or 403**: the token is wrong or has expired. Generate a new one and update the secret.
- **"table not found"**: the gold tables are missing. Run the Databricks job first, or check `GOLD_SCHEMA` in `.github/workflows/publish.yml`.
- **A failed run keeps the last good page online.** Nothing is written until every table exports successfully.

## How "live" works

The page shows the time of the last refresh, read from `gold_pipeline_health`, in India time. It refreshes when the export runs, not on every page view. To refresh immediately, run the workflow again from the Actions tab.

## If you cannot create a token on Free Edition

Tell me. The fallback is to commit the gold tables as CSV files that you download from the SQL editor, with no Databricks connection from GitHub. It is less automatic, but the page stays live the same way.

## Run the tests on your own computer (optional)

```bash
pip install -r requirements.txt
python -m pytest -q        # 7 tests, no network needed
```

The tests in `databricks/tests/` need Spark. Run them as described in `databricks/README-databricks.md`.

## Limitations

- GitHub Pages serves a static page, so the charts are drawn in the browser. This is fine for a dashboard, but the page has no login. Anyone with the link can see it.
- The data is only as fresh as the last successful Databricks job followed by the export. If the Databricks job fails, the page shows yesterday's data and the refresh time shows when that was.
- The Databricks Free Edition quota applies. If the warehouse is shut down for the day, the export fails and the page keeps its last good data.
