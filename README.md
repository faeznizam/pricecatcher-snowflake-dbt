# Malaysia Grocery Prices: Warehouse Pipeline

**Azure Blob → Snowflake → dbt, scheduled daily on GitHub Actions** · sister project: [lakehouse version](https://github.com/faeznizam/malaysia-pricecatcher-lakehouse) (Spark + Delta)

A daily batch pipeline on Malaysia's open **PriceCatcher** data: daily grocery prices of about 800 items in about 3,900 shops, published by the government on [data.gov.my](https://data.gov.my) as monthly Parquet files. Python downloads the files and lands them in Azure Blob Storage, Snowflake loads them through an external stage, dbt models them into a tested star schema, and GitHub Actions runs it every day in the cloud (Airflow DAG kept for local runs).

**Scale:** 13.0 million price rows (May to mid-December 2026), growing daily. The fact table is incremental: each daily run MERGEs only the last 2 months instead of rebuilding all 12.8M rows.

## Architecture

```
data.gov.my (monthly Parquet + 2 lookups)
   │  ingest/download.py        last 2 months re-fetched, temp file + PAR1 check,
   │                            then upload to Azure Blob (azure-identity + azure-storage-blob)
   ▼
Azure Blob Storage              stpricecatcherfaez / container landing
   │                            prices/*.parquet, lookups/*.parquet (Southeast Asia, ADLS Gen2)
   ▼
Snowflake external stage        @AZURE_LANDING via storage integration (no keys in Snowflake)
   │  ingest/load.py            COPY INTO last 2 months + any file missing from RAW,
   │                            + SOURCE_FILE / LOADED_AT lineage
   ▼
Snowflake RAW
   │  dbt (staging = views)     rename, cast, tests
   ▼
dbt marts                       dim_items, dim_premises (tables)
                                fact_prices (incremental MERGE, last 2 months)
   ▲
GitHub Actions daily_pipeline.yml: download >> load >> dbt build (daily, 8 AM MYT)
(local alternative: Airflow DAG pricecatcher_daily)
```

dbt lineage: 3 sources, 3 staging views, 2 dimensions, 1 fact

![dbt lineage graph](docs/dbt_lineage.png)

## Stack

Python 3.14 · DuckDB · Azure Blob Storage (ADLS Gen2) · Snowflake · dbt-core 1.12.7 + dbt-snowflake 1.12.5 · GitHub Actions (OIDC to Azure) · Apache Airflow 3.4.0 · Git

## What I found in the data (profiled with DuckDB before building, data to 1 Dec 2026)

| Check | Finding | Decision |
| --- | --- | --- |
| Grain (date + shop + item) | 0 duplicates | Used as the fact table's key, tested on every build |
| Nulls, prices ≤ 0 | 0 | Still tested, so a future bad file is caught |
| Missing days | 17, mostly public holidays, plus a 1–9 Oct gap at the source | Kept as published |
| Outliers (> 10x or < 0.1x the item's median) | 572 rows (~0.005%), many ~100x (decimal slips) | Flagged with `is_outlier`, never deleted (the model now uses a monthly median, see below) |
| Item codes missing from the lookup | 14 codes, 192,891 rows (1.6%); 199,454 by 13 Dec, still growing | Kept as "Unknown item" (-1), original code kept, test warns |
| Shop codes missing from the lookup | 0 | Strict test |

## Design decisions

- **Idempotent loads.** Each file is reloaded in one transaction: delete its rows by `SOURCE_FILE`, `COPY INTO ... FORCE = TRUE`, commit (rollback on error). Re-runs, retries and backfills never duplicate rows. Found the hard way: the first re-run doubled November, because `PUT OVERWRITE` makes Snowflake's load history treat the file as new.
- **Cloud landing on Azure.** The downloader uploads each file to a private Blob container; Snowflake reads it through a storage integration and an external stage. Access is role-based, not key-based: Snowflake's Azure app gets *Storage Blob Data Reader* on the `landing` container only, and the pipeline writes with *Storage Blob Data Contributor* using `DefaultAzureCredential` (Azure CLI login locally, a service principal later). Files missing from Blob are backfilled automatically. Snowpipe was not used: the source rewrites the current month's file every day, and Snowpipe only appends.
- **Load only what can change.** The loader compares two lists: the files that exist in Azure (`LIST @AZURE_LANDING/prices/`) and the files already in RAW (`SELECT DISTINCT SOURCE_FILE`). It reloads a file only if it is one of the last 2 months (the source still rewrites them) or missing from RAW; closed months are skipped. A daily run moves about 2.7M rows instead of 13M, and a lost month heals itself: after deleting September's rows on purpose, the next run reloaded it (1,742,320 rows) and skipped the other closed months.
- **Lineage on every RAW row.** `SOURCE_FILE` and `LOADED_AT` show where each row came from and when.
- **Reconciliation.** RAW row counts match the DuckDB profile exactly (12,283,885 on 1 Dec), and RAW matches `fact_prices` exactly (12,830,663 on 13 Dec; 13,023,869 on 15 Dec after the switch to Azure), so no row is lost between layers. Switching from the internal stage to Azure reloaded May to Nov with identical per-file counts.
- **Least privilege.** A `LOADER` role writes RAW only; a `TRANSFORMER` role (dbt) reads RAW and builds its own schemas. A service user logs in with a key pair, so there are no passwords. A resource monitor caps spend at 10 credits a month.
- **Unknown member, not dropped rows.** Orphan prices point to item `-1` and keep `source_item_code`, so totals stay right and rows can be fixed when the lookup catches up.
- **Test severity is a design choice.** The orphan relationship *warns* in staging (known source issue) but *errors* in the marts, where every row must join.
- **Incremental fact table.** `fact_prices` is a dbt incremental model. Each run reads only from the 1st of the month before the latest loaded date (the same 2-month window the downloader re-fetches, because the source rewrites the current month daily) and MERGEs on `price_date` + `premise_code` + `source_item_code`. The key uses the source item code, not the -1 unknown member, which would collide when one shop sells two unknown items on the same day. Verified: a full refresh and an incremental run give identical results (12,830,663 rows, 599 outliers). MERGE never deletes, so a periodic `--full-refresh` covers rows the source might remove.
- **Outlier rule that works incrementally.** A price is flagged when it is over 10x or under 0.1x the item's median **for the same month**, and only when **at least 5 different shops** priced the item that month. A monthly baseline doesn't depend on when the history starts and handles real price moves; a closed month's median never changes, so incremental and full refresh always agree. Counting shops, not rows, matters: 20 rows from one shop are still one opinion.
- **No laptop in the loop.** The pipeline runs daily on GitHub Actions. It logs in to Azure with **OIDC**: Entra ID trusts this repo's `main` branch (federated credential pinned to the repo and owner IDs), so no Azure password or key is stored anywhere. The Snowflake private key is a GitHub secret, written to a temp file for the run and deleted after. dbt uses a committed `ci/profiles.yml` that holds only `env_var()` placeholders. Because every runner starts empty, the downloader decides what to skip by asking Azure, not the local disk.
- **Why GitHub Actions, not Airflow, for the schedule.** Airflow ran it first, but it depended on a laptop being on and a fresh `az login`. This is a short linear daily job, so a serverless scheduler is enough. Airflow (or a managed Airflow) is the better fit once there are many interdependent pipelines, backfills by date, or sensors.
- **Safe orchestration.** Airflow retries each task twice (5 min apart), times out hung tasks after 30 minutes, and writes a failure alert. A failed step stops the steps after it.

## Results

Results as of 14 Dec 2026 (data from May to 13 Dec).

| What | Result |
| --- | --- |
| RAW.PRICES | 12,830,663 rows (8 monthly files) · 797 items · 3,933 shops |
| `dbt build` | 28 passed, 1 warning, 0 errors (6 models, 23 tests) in 5.9 s; the warning = 199,454 rows with unknown item codes |
| fact_prices | 12,830,663 rows, equal to RAW; 599 outliers (monthly median, ≥ 5 shops); 337 rows across 36 items had too few shops to judge |
| Full refresh vs incremental | `dbt build --select fact_prices`: 9.9 s full refresh vs 7.3 s incremental (model + 5 tests), identical rows and outliers |
| Selective load | daily run: 6 closed months skipped, Nov + Dec reloaded (2.7M rows); backfill test restored a deleted month automatically |
| Azure landing | 8 price files + 2 lookups in Blob; RAW reloaded from `@AZURE_LANDING`: 13,023,869 rows = fact_prices |
| GitHub Actions run | first run green in 1 min 31 s: Azure OIDC login 6 s · download 13 s · load 17 s · dbt build 19 s (PASS=28, WARN=1) |
| Airflow daily run | download 6 s · load 50 s · dbt build 12 s · about 1 min 10 s in total |
| Failure test | forced failure: 3 tries, downstream tasks skipped, alert written |

Airflow DAG: download, then load, then dbt_build

![Airflow DAG](docs/airflow_graph.png)

Airflow daily runs, all green, about 1 minute each

![Airflow daily runs](docs/airflow_runs.png)

dbt build: fact_prices 12.8M rows in 2.5 s, every test passes, 1 expected warning (unknown items)

![dbt build result](docs/dbt_build.png)

RAW row counts per source file: the total, 12,830,663, equals fact_prices

![Snowflake RAW row counts](docs/snowflake_raw_counts.png)


## Repo layout

```
ingest/       download.py, profile.py, load.py
snowflake/    setup.sql (warehouse, roles, user, file format), raw_tables.sql,
              azure_setup.sql (storage integration + external stage), checks.sql
pricecatcher_dbt/
  models/staging/   sources.yml, stg_prices, stg_items, stg_premises, schema.yml
  models/marts/     dim_items, dim_premises, fact_prices, schema.yml
  tests/            assert_price_positive, assert_prices_unique_grain
dags/         pricecatcher_dag.py (local alternative)
ci/           profiles.yml (dbt profile from env vars, for GitHub Actions)
.github/workflows/  daily_pipeline.yml
```

## How to run

1. Azure: a storage account with hierarchical namespace and a private container `landing`; give yourself *Storage Blob Data Contributor* on it and run `az login`.
2. Run `snowflake/setup.sql`, `snowflake/raw_tables.sql`, then `snowflake/azure_setup.sql` in Snowsight (Run All). After the integration is created, open its consent URL and give the Snowflake app *Storage Blob Data Reader* on the container.
3. Create `.env` (Snowflake account, user, key file, role, warehouse, database, schema, `AZURE_STORAGE_ACCOUNT_URL`, `AZURE_CONTAINER`) and `pricecatcher_dbt/profiles.yml`. Both are git-ignored, as is the private key.
4. Install and run:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m ingest.download      # get the files and upload them to Azure Blob
python -m ingest.profile       # optional: profile the data
python -m ingest.load          # COPY from @AZURE_LANDING into RAW (last 2 months + missing files)
cd pricecatcher_dbt && dbt build
```

5. Schedule on GitHub Actions: register an Entra ID app with a federated credential for this repo's `main` branch and give it *Storage Blob Data Contributor* on the container. Add repo secrets `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_PRIVATE_KEY` and variables for the user, roles, warehouse, database, schemas and Azure URL/container. `daily_pipeline.yml` then runs daily, or on demand with **Run workflow**.
6. Or orchestrate locally: Airflow in its own venv, `AIRFLOW__CORE__DAGS_FOLDER` pointing at `dags/`, then `airflow standalone`.

## What's next

- Snowflake stream + task for a load audit table, and a dynamic table for a monthly summary
- A Data Vault 2.0 layer (hubs, links, satellites, business vault)
- CI: `dbt build` on every pull request
- A scheduled weekly `--full-refresh` of `fact_prices` (MERGE never deletes)
- A Snowflake ALERT as a dead-man's switch (email if no new rows arrive in 26 hours) and dbt source freshness

Data: PriceCatcher by KPDN via data.gov.my, CC BY 4.0.
