# PriceCatcher on Snowflake + dbt + Airflow

A daily batch pipeline on Malaysia's open **PriceCatcher** data: daily grocery prices of about 800 items in about 3,900 shops, published by the government on [data.gov.my](https://data.gov.my) as monthly Parquet files. Python downloads and loads the files into Snowflake, dbt models them into a tested star schema, and Airflow runs it every day.

**Scale:** 12.8 million price rows (May to 13 Dec 2026), growing daily. The fact table is incremental: each daily run MERGEs only the last 2 months instead of rebuilding all 12.8M rows.

## Architecture

```
data.gov.my (monthly Parquet + 2 lookups)
   │  ingest/download.py        last 2 months re-fetched, temp file + PAR1 check
   ▼
data/landing/ (laptop)
   │  ingest/load.py  PUT       upload to internal stage @LANDING
   ▼
Snowflake RAW                   COPY INTO, + SOURCE_FILE / LOADED_AT lineage
   │  dbt (staging = views)     rename, cast, tests
   ▼
dbt marts                       dim_items, dim_premises (tables)
                                fact_prices (incremental MERGE, last 2 months)
   ▲
Airflow DAG pricecatcher_daily: download >> load >> dbt_build (daily, 8 AM MYT)
```

dbt lineage: 3 sources, 3 staging views, 2 dimensions, 1 fact

![dbt lineage graph](docs/dbt_lineage.png)

## Stack

Python 3.14 · DuckDB · Snowflake · dbt-core 1.12.7 + dbt-snowflake 1.12.5 · Apache Airflow 3.4.0 · Git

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
- **Lineage on every RAW row.** `SOURCE_FILE` and `LOADED_AT` show where each row came from and when.
- **Reconciliation.** RAW row counts match the DuckDB profile exactly (12,283,885 on 1 Dec), and RAW matches `fact_prices` exactly (12,830,663 on 13 Dec), so no row is lost between layers.
- **Least privilege.** A `LOADER` role writes RAW only; a `TRANSFORMER` role (dbt) reads RAW and builds its own schemas. A service user logs in with a key pair, so there are no passwords. A resource monitor caps spend at 10 credits a month.
- **Unknown member, not dropped rows.** Orphan prices point to item `-1` and keep `source_item_code`, so totals stay right and rows can be fixed when the lookup catches up.
- **Test severity is a design choice.** The orphan relationship *warns* in staging (known source issue) but *errors* in the marts, where every row must join.
- **Incremental fact table.** `fact_prices` is a dbt incremental model. Each run reads only from the 1st of the month before the latest loaded date (the same 2-month window the downloader re-fetches, because the source rewrites the current month daily) and MERGEs on `price_date` + `premise_code` + `source_item_code`. The key uses the source item code, not the -1 unknown member, which would collide when one shop sells two unknown items on the same day. Verified: a full refresh and an incremental run give identical results (12,830,663 rows, 599 outliers). MERGE never deletes, so a periodic `--full-refresh` covers rows the source might remove.
- **Outlier rule that works incrementally.** A price is flagged when it is over 10x or under 0.1x the item's median **for the same month**, and only when **at least 5 different shops** priced the item that month. A monthly baseline doesn't depend on when the history starts and handles real price moves; a closed month's median never changes, so incremental and full refresh always agree. Counting shops, not rows, matters: 20 rows from one shop are still one opinion.
- **Safe orchestration.** Airflow retries each task twice (5 min apart), times out hung tasks after 30 minutes, and writes a failure alert. A failed step stops the steps after it.

## Results

Results as of 14 Dec 2026 (data from May to 13 Dec).

| What | Result |
| --- | --- |
| RAW.PRICES | 12,830,663 rows (8 monthly files) · 797 items · 3,933 shops |
| `dbt build` | 28 passed, 1 warning, 0 errors (6 models, 23 tests) in 5.9 s; the warning = 199,454 rows with unknown item codes |
| fact_prices | 12,830,663 rows, equal to RAW; 599 outliers (monthly median, ≥ 5 shops); 337 rows across 36 items had too few shops to judge |
| Full refresh vs incremental | `dbt build --select fact_prices`: 9.9 s full refresh vs 7.3 s incremental (model + 5 tests), identical rows and outliers |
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
snowflake/    setup.sql (warehouse, roles, user, stage), raw_tables.sql, checks.sql
pricecatcher_dbt/
  models/staging/   sources.yml, stg_prices, stg_items, stg_premises, schema.yml
  models/marts/     dim_items, dim_premises, fact_prices, schema.yml
  tests/            assert_price_positive, assert_prices_unique_grain
dags/         pricecatcher_dag.py
```

## How to run

1. Run `snowflake/setup.sql`, then `snowflake/raw_tables.sql`, in Snowsight (Run All).
2. Create `.env` (Snowflake account, user, key file, role, warehouse, database, schema) and `pricecatcher_dbt/profiles.yml`. Both are git-ignored, as is the private key.
3. Install and run:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m ingest.download      # get the files
python -m ingest.profile       # optional: profile the data
python -m ingest.load          # PUT + COPY into RAW
cd pricecatcher_dbt && dbt build
```

4. Orchestrate: Airflow in its own venv, `AIRFLOW__CORE__DAGS_FOLDER` pointing at `dags/`, then `airflow standalone`.

## What's next

- Snowflake stream + task for a load audit table, and a dynamic table for a monthly summary
- A Data Vault 2.0 layer (hubs, links, satellites, business vault)
- CI: `dbt build` on every pull request
- A scheduled weekly `--full-refresh` of `fact_prices` (MERGE never deletes)
- Cloud landing (Azure Blob / S3 external stage)

Data: PriceCatcher by KPDN via data.gov.my, CC BY 4.0.
