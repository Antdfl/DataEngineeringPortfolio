# 🇬🇧 UK Carbon Intensity Lakehouse

> **In which hour is the electricity of my region cleanest?** For example, when should I start the washing machine?

This project answers that question for the 14 regions of Great Britain. It ingests carbon intensity and generation mix data every day from the public Carbon Intensity API (NESO), processes it through a **medallion architecture** (bronze, silver, gold) on **Databricks Free Edition**, and exposes every formula once, in **Unity Catalog metric views**, for the dashboard, a **Databricks App** and any other tool.

**Status:** 🚧 in progress, target December 2026. Ingestion, bronze, silver, gold, metric views, automated checks, the dashboard, the Databricks App and a Genie agent are complete; the setup below was rehearsed on an empty workspace in December 2026.

![UK Carbon Intensity dashboard: latest half hour, regions by intensity class, average intensity by day and hour, generation mix in the best and worst hour](docs/dashboard.png)

The detailed design (measured API behaviour, decisions layer by layer, data quality rules, orchestration) is in **[docs/design.md](docs/design.md)**.

---

## 🏗️ Architecture and Data Flow

```mermaid
flowchart LR
    API["Carbon Intensity API (NESO)"] --> ING["Ingestion notebook (Python)"]
    ING --> LOG[("Ingestion log")]
    ING --> VOL["Landing volume: one JSON file per call"]
    subgraph PIPE ["Lakeflow Spark Declarative Pipeline"]
        BR["Bronze: Auto Loader"] --> SI["Silver: expectations and AUTO CDC"]
        SI --> GO["Gold: materialized views"]
    end
    VOL --> BR
    GO --> MV["Metric views (Unity Catalog)"]
    MV --> DB["AI/BI Dashboard"]
    MV --> APP["Databricks App (Streamlit)"]
    MV --> GEN["Genie agent"]
    DB -. Genie box .-> GEN
    API -. forecast .-> APP
    CHK["Daily checks: 26 relations"] -.-> PIPE
    CHK -.-> MV
    CHK -.-> LOG
```

### 1. Ingestion
* A Python notebook calls the regional endpoint for all regions at once and lands the response **unchanged** as one JSON file per call in a Unity Catalog volume.
* Every call is written to an **ingestion log**, with the half hours received, the half hours expected and a **completeness flag**.
* A **guard** counts the windows still to download and stops an oversized backfill before the first call.

### 2. Bronze
* **Auto Loader** reads only the new files; one row per file, all fields as strings, so the bronze layer never fails on a data type.
* Duplicates are kept on purpose: bronze is a faithful copy of what the API returned.

### 3. Silver
* The JSON is parsed with an explicit schema (the contract with the API) and split into **one table per grain**: intensity (region and half hour), generation mix (region, half hour and fuel), regions.
* **12 expectations**: rules that only warn count the row, rules on the keys stop the update.
* **AUTO CDC** (a declarative `MERGE`, SCD type 1) removes the overlaps between files: the most recently written file wins.

### 4. Gold
* Two **materialized views** at the finest grain, one for intensity and one for the generation mix, with region names, London clock time and calendar columns. They store no averages.
* Timestamps are **stored in UTC and shown in London time**, so days are cut at London midnight.

### 5. Metric views
* Two metric views hold the measures: `metrics_carbon_intensity` and `metrics_generation_mix`. Whoever queries them chooses the grouping.
* Created once by a setup notebook, **not by the pipeline**: a metric view stores no data, and a pipeline rejects the `WITH METRICS` clause (tested).

### 6. Orchestration and checks
* A **Lakeflow Job** runs every day at 18:10 (Europe/Rome): `ingest_update` (the last 48 hours), then `refresh_pipeline`, then `daily_checks`.
* A checks notebook runs **26 checks** after every refresh, one row per check, `OK` or `KO`, plus a summary row. It is the third task of the job: a `KO` fails the run and sends the failure email.

### 7. Dashboard
* One page, one region filter, three bands: **now** (the latest half hour and the regions by intensity class), **when** (heatmap of the average intensity by day and hour, London time) and **why** (generation mix in the best and in the worst hour of the selected region).
* Every dataset reads **only the metric views**; presentation (labels, order, time format) stays in the dataset query. The Genie box of the dashboard is linked to an agent that reads the metric views too (see 9).
* The dashboard is edited in the workspace, and its export is versioned in `dashboards/`.

### 8. Databricks App
* **When is the greenest time to use electricity?** The user picks a region, a duration (1, 2 or 3 hours) and a day; the app shows the greenest and the least green window of that day and, side by side, the greenest window for each day of the week.
* Below, the greenest window of the **next 48 hours**, from the API forecast, with a line chart.
* Built with **Streamlit**: menus, table and chart in plain Python, no frontend code. The history comes from **one query on the metric view**, cached, so every click is computed in memory.
* Queries run as the app's **service principal**, with `SELECT` on the metric view only, granted through app resources.

![UK Carbon Intensity app: greenest and least green 2-hour window for London on Sunday, greenest window for each day of the week, and the 48-hour forecast with the greenest window highlighted](docs/app.png)

### 9. Genie
* A **Genie agent** answers questions in plain English on the **two metric views only**. It is linked to the dashboard, in place of the agent that the dashboard generates by itself.
* Why: asked *How many half hours are there in total?*, the auto-generated agent summed a dashboard dataset that holds a total row and the 14 regions, so it counted everything twice (1,021,720). The agent on the metric views used `MEASURE(half_hours)` and gave the right number (510,860, on 2026-12-01).
* The agent and the link are created by hand (How to Reproduce, step 9): the dashboard export in `dashboards/` does not contain the link.

---

## 🚀 Key Engineering Highlights

* **The log knows what it should have received.** Each call stores the expected half hours next to the received ones: an HTTP 200 with missing data is flagged, not trusted.
* **Overlaps by design, duplicates never.** The daily job asks for 48 hours every 24, so a failed day is recovered by the next run; AUTO CDC removes the overlap in one place.
* **Master and detail stay separate.** Intensity has one row per region and half hour, the mix has nine. Joining them would repeat each value nine times, so there are two views and two metric views, each formula at its own level.
* **No average of averages.** Every average is a sum divided by a count at query time; the share of a fuel group is the sum of the percentages divided by the number of region and half hour pairs.
* **A metric view that answers is not necessarily right.** Every dimension and measure was reconciled against a hand-written query with independent formulas (eight tests, `FULL OUTER JOIN` so that a missing group shows up).
* **Checks test relations, not numbers.** For example: gold rows equal silver rows, the mix has nine rows per intensity row, the last half hour matches the log. The checks were also run against deliberately broken data, to prove that they can fail.
* **Clock changes as a test.** In London time the last Sunday of March has 46 half hours and the last Sunday of October 50: seeing them in the gold layer proves that days are cut in London time.
* **A window can cross midnight.** The app treats the week as a ring. Before choosing, both rules were measured: the ring changes 13% of the daily answers, by 1.4 gCO2/kWh on average, at no extra cost in code.
* **A missing value must show.** The dashboard reads the five intensity classes from a fixed list, so a class with no regions shows as 0 instead of disappearing; the best and worst hours are computed for the selected region, because they differ from region to region.

---

## 🛠️ Tech Stack

* **Platform:** Databricks Free Edition (serverless), Unity Catalog
* **Languages:** Python (ingestion, bronze, silver), SQL (gold, metric views, checks)
* **Frameworks:** Lakeflow Spark Declarative Pipelines, Auto Loader, AUTO CDC, Delta Lake
* **Orchestration:** Lakeflow Jobs
* **Semantic layer:** Unity Catalog metric views (YAML, version 1.1)
* **Visualization:** AI/BI Dashboard, one page with a region filter, exported to the repository as JSON
* **App:** Databricks Apps, Streamlit, Databricks SQL Connector and SDK, Altair
* **Natural language queries:** AI/BI Genie, one agent on the two metric views
* **Version control:** Git folder in Databricks, GitHub, one pull request per layer

---

## 📊 Data

| Item | Value |
|---|---|
| Regions | 14 distribution network areas of Great Britain (the API aggregates England, Scotland, Wales and GB are not used) |
| Granularity | 30 minutes, UTC |
| History | From November 2024, refreshed every day |
| Volume | Over 500,000 rows of carbon intensity and over 4.5 million rows of generation mix |
| Known gaps in the source | 25 half hours per region (January and August 2025), documented and not recoverable |

---

## 📁 Repository Layout

```
uk-carbon-intensity-lakehouse/
├── setup/                     # catalog, schemas, volume, metric views (run once, idempotent)
├── ingestion/                 # notebook that calls the API and writes files and log
├── pipeline/transformations/  # 01_bronze.py, 02_silver.py, 03_gold.sql
├── checks/                    # daily checks after the refresh job
├── dashboards/                # export of the AI/BI dashboard (.lvdash.json)
├── app/                       # Databricks App: the three files changed from the Streamlit template
├── docs/design.md             # detailed design
└── exploration/               # first inspection of the API (not part of the pipeline)
```

---

## ▶️ How to Reproduce

On a Databricks Free Edition workspace, with this repository cloned as a Git folder (**Workspace → Create → Git folder**, with the URL of this repository: a public repository needs no Git credentials). The API needs no key.

1. Run `setup/00_create_catalog_schema_volume` and `setup/02_create_layer_schemas`. (`setup/01` is only for ingestion logs created before 2026-11-11.)
2. Run `ingestion/01_ingest_regional_api` for the backfill. Set the widgets before running the whole notebook: run the cells up to the one that creates the widgets, open them (in the new notebook view: **View → Side panel → Parameters**), set **On widget change** to **Do nothing** (the default runs the notebook again at every change), then set `mode` = `backfill`, a start and an end date, `block_days` = `7`, and `max_windows` raised to the number of windows you want (the guard stops at 30 by default), and only then run all. The end date is excluded: with today's date the data stop at the last midnight (UTC). Re-download the days around each year end with `block_days` = `1`: `start_date` = `2024-12-27` and `end_date` = `2025-01-03`, then `start_date` = `2025-12-26` and `end_date` = `2026-01-02` ([design.md, 1.5](docs/design.md#15-design-consequences)). Finally run it once with `mode` = `update` and `lookback_hours` = `48`, as the job does, to bring the data up to the latest half hour.
3. Create the pipeline `uk_carbon_pipeline` (**Jobs & Pipelines → Create → ETL pipeline**) with the settings in [design.md, section 6](docs/design.md#6-pipeline-uk_carbon_pipeline). The pipeline editor creates the pipeline with a folder of its own and an empty file: in the pipeline settings change the name, the **Root folder** and the **Source code** to the folders in the Git folder, and check the files in the **Pipeline** tab of the left panel. Run a **Dry run** first (0 errors, 9 datasets), then run the pipeline.
4. Run `setup/03_create_metric_views`.
5. Create the job `uk_carbon_refresh` with the settings in [design.md, section 7](docs/design.md#7-orchestration-job-uk_carbon_refresh). In the retry policy of the two notebook tasks clear **Enable serverless auto-optimization** (otherwise the retries become "Immediately, at most 3x"); set the time of the schedule with **Schedule type: Advanced** and check the time zone before saving; at the end check that **Performance optimized** is still off, because adding tasks can turn it on. **⋮ → View as code** shows the job as YAML, to compare with design.md.
6. The job also runs `checks/01_daily_job_checks` as its last task: the summary row must be `0`, otherwise the run fails. The same notebook can be run by hand after step 4, before the first run of the job.
7. Download `dashboards/uk_carbon_dashboard.lvdash.json` (on GitHub: **Download raw file**) and import it into the workspace, outside the Git folder (**Import** from the menu of your user folder; an import creates a new dashboard), then publish it ([design.md, section 10](docs/design.md#10-dashboard)).
8. Create the app: **Databricks Apps → Create app → Hello world → Streamlit**. In the app's source folder in the workspace, overwrite `app.py`, `app.yaml` and `requirements.txt` with the files in `app/`. In the app settings add two resources: the SQL warehouse with the key `sql-warehouse` (`Can use`) and the UC table `portfolio.uk_carbon_gold.metrics_carbon_intensity` with the key `metrics-carbon-intensity` (`Can select`). Then deploy ([design.md, section 11](docs/design.md#11-databricks-app)). The app was built and tested with the template at commit [`ab1643d`](https://github.com/databricks/app-templates/tree/ab1643d9535445c776cd927bd7c86d93c0f78e3f/streamlit-hello-world-app) of `databricks/app-templates` (2026-11-25): if the template has changed since, take the other five files from that commit.
9. Create the Genie agent: **Genie Agents → New → Select tables manually**, filter **Metric views**, select `metrics_carbon_intensity` and `metrics_generation_mix`, then **Create manually**. Name the agent `UK Carbon Intensity`: the title at the top of the page cannot be edited there, use **Configure → About**, section **About this agent** at the bottom, pencil icon. In the draft of the dashboard open **Settings → Genie → Link existing Genie Agent**, paste the URL of the agent, then publish the dashboard again. Check: *How many half hours are there in total?* must give the same number as `MEASURE(half_hours)` on `metrics_carbon_intensity` ([design.md, section 12](docs/design.md#12-genie)).

*These steps were rehearsed from 2 to 4 December 2026 on a new Free Edition account: after the scheduled run of 4 December both workspaces had the same 512,876 rows of carbon intensity and 4,615,884 rows of generation mix, and all the checks passed.*

---

## ⚠️ Known Limits

* **Averages across regions are not weighted by consumption:** the regional API does not provide demand.
* **The heatmap colours are relative to the selected region**, and the best and worst hours are averages over all the data: on a single day the order can differ.
* **The carbon intensity is a NESO estimate** (`forecast`), not a measured value. Regional data are flagged as beta by NESO.
* **Free Edition:** serverless only, daily quotas, no commercial use. The job runs the branch checked out in the Git folder.
* **The forecast in the app is read live from the API**, outside the lakehouse: it is not validated by the daily checks.
* **Genie was checked on two questions with a known answer**, not on every possible question: like any other number, an answer from Genie should be checked against a query. The same question can produce different queries: in the dashboard Genie once counted the rows of the metric view with `COUNT(*)` instead of using the measure `half_hours`, and the number was right only because `half_hours` is defined as `COUNT(1)` ([design.md, 12.6](docs/design.md#126-known-limits)).
* **Pipeline and job settings live in the workspace**, documented in `design.md`; Databricks Asset Bundles are a possible next step.

---

## 📄 Data Source and Attribution

*Data: Carbon Intensity API, National Energy System Operator (NESO), CC BY 4.0.* API usage is also subject to the [Terms of Use](https://github.com/carbon-intensity/terms). This project is not endorsed by NESO.

Code released under the **GNU General Public License v3.0** (see the `LICENSE` file at the root of the repository), except the parts of `app/` that come from the Databricks Apps template: they remain under the Databricks licence in `app/LICENSE_DATABRICKS_TEMPLATE`.
