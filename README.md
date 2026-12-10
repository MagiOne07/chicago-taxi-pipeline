# Chicago Taxi Pipeline

Batch pipeline that ingests Chicago taxi trips from the city open-data API into a local
**medallion data lake** (bronze → silver → gold), orchestrated by **Airflow** and transformed by
**PySpark** with **Delta Lake**. The bronze → silver step is driven by a **YAML data contract**.

The assignment text is in [`project_requirements.md`](project_requirements.md).

## Tools

| Tool | Role |
|---|---|
| Docker Compose | Runs the whole stack locally |
| Apache Airflow 2.10 | Orchestration (2 DAGs), UI on http://localhost:8090 (admin / admin) |
| Apache Spark 3.5 (master + worker) | Transformation engine, UI on http://localhost:8082 |
| Delta Lake 3.2 | Table format for silver and gold (ACID writes, partition overwrite) |
| PostgreSQL 16 | Airflow metadata database |
| `requests` | Plain HTTP call to the API |
| PyYAML | Reads the data contract |

Airflow submits Spark jobs through `SparkSubmitOperator` (connection `spark_default`, defined in
`docker-compose.yml`). Spark runs in client mode: the driver runs in the Airflow scheduler
container, executors run on `spark-worker`. `./data` is mounted at the same path in both so that
they read and write the same lake.

## Run

```bash
cd chicago-taxi-pipeline
docker compose up -d --build
```

1. In Airflow, trigger `taxi_ingestion` (param `period`, default `2023-01`).
2. It triggers `taxi_transformation` automatically. It can also be run alone with `{"period": "2023-01"}`.

## Project layout

```
contracts/taxi_trips.yaml        data contract (schema, rules, dedup, quality gate)
dags/                            taxi_ingestion_dag.py, taxi_transformation_dag.py
spark_jobs/                      spark-submit entrypoints (bronze_to_silver.py, silver_to_gold.py)
src/taxi_pipeline/
  config.py                      lake paths and Spark submit conf
  ingestion/taxi_api.py          API call
  ingestion/bronze.py            landing file and bronze loader
  data_contract/model.py         contract parsing and validation
  transform/engine.py            generic contract-driven bronze -> silver
  transform/gold.py              gold aggregates
docker/                          Spark and Airflow images, spark-defaults.conf
data/lake/{bronze,silver,gold}   the lake (Delta tables for silver and gold)
```

## Process flow

```
Chicago API ──► landing (.jsonl.gz) ──► BRONZE ──► SILVER (+ quarantine) ──► GOLD
 taxi_ingestion DAG                       taxi_transformation DAG
```

### DAG 1: `taxi_ingestion`

`fetch_from_api` → `load_to_bronze` → `trigger_transformation` (retries: 2, every 2 minutes;
param `period`, format `YYYY-MM`).

| Task | Type | What it does | Output |
|---|---|---|---|
| `fetch_from_api` | Python (`@task`) | One plain `GET` on the endpoint with only the `$where` filter (`trip_start_timestamp between '<first day>' and '<last day>'`) for the requested month. Raises on HTTP errors. Writes the rows as gzip JSON lines. | `data/landing/taxi_trips/period=YYYY-MM/part-00000.jsonl.gz`; returns the period, file path and row count (XCom) |
| `load_to_bronze` | Python (`@task`) | Refuses to continue if 0 rows were fetched (so bronze is never overwritten by an empty result). Deletes the existing bronze partition, moves the landing file in, and writes a manifest. The payload is kept as received (all values are strings). Re-runs are idempotent. | `data/lake/bronze/taxi_trips/period=YYYY-MM/part-00000.jsonl.gz` and `_manifest.json` (row count, source URL, `$where`, ingestion time) |
| `trigger_transformation` | `TriggerDagRunOperator` | Starts `taxi_transformation` with the same `period` and does not wait for it. | A `taxi_transformation` run |

> The API returns at most 1,000 rows when no `$limit` is given, so each run ingests at most 1,000 trips.

### DAG 2: `taxi_transformation`

`check_bronze` → `bronze_to_silver` → `silver_to_gold` (retries: 1, after 2 minutes; param `period`).
It is triggered by `taxi_ingestion` or manually with `{"period": "YYYY-MM"}`.

| Task | Type | What it does | Output |
|---|---|---|---|
| `check_bronze` | Python (`@task`) | Checks that the bronze partition of the period contains a `.jsonl.gz` file. If not, it fails right away (no retry) with a message to run `taxi_ingestion` first, instead of starting a Spark job for nothing. | Nothing (pass/fail) |
| `bronze_to_silver` | `SparkSubmitOperator` running `spark_jobs/bronze_to_silver.py --contract contracts/taxi_trips.yaml --period <period>` | Loads and validates the contract, then runs the contract engine: read, clean, cast, derive, validate, quarantine, deduplicate, quality gate, write (see below). Fails if the quarantine ratio exceeds the contract limit or bronze is empty. | `data/lake/silver/taxi_trips` (Delta, partitioned by `trip_month`), `data/lake/silver/taxi_trips_quarantine` (Delta), and a metrics line in the task log |
| `silver_to_gold` | `SparkSubmitOperator` running `spark_jobs/silver_to_gold.py --period <period>` | Reads the silver rows of the month and builds the three gold aggregates. Fails if silver has no rows for the period. | `data/lake/gold/{daily_kpis,top_pickup_zones,revenue_by_payment_type}` (Delta, partitioned by `trip_month`) |

The two `spark_jobs/` files are thin entrypoints: they create the Spark session
(`transform/session.py`), call `engine.run` or `gold.run`, and stop the session.

## Data contract framework

The contract [`contracts/taxi_trips.yaml`](contracts/taxi_trips.yaml) is the single description of
the silver table. The Spark job contains **no hard-coded column**: `engine.py` reads the contract
and builds the transformation from it. Supporting a new dataset means writing a new YAML file.

### Contract structure

| Section | Meaning |
|---|---|
| `contract` | Name, version, description |
| `source` / `target` / `quarantine` | Layer, dataset name, format, and `partition_by` for the target |
| `columns` | For each column: `name`, `type`, `nullable`, and optionally `source` (API field name, defaults to `name`), `format` (date/timestamp pattern), `trim`, `description` |
| `derived_columns` | New columns computed with a Spark SQL `expr`, evaluated in order after the casts |
| `rules` | Named Spark SQL boolean expressions that every row must satisfy |
| `deduplication` | `keys` and `order_by` (for example `trip_end_timestamp desc`) |
| `quality` | `max_quarantine_ratio`: share of bad rows above which the job fails |

Supported types: `string`, `int`, `long`, `double`, `boolean`, `date`, `timestamp`, `decimal(p,s)`.

The contract is validated when loaded (`data_contract/model.py`). It rejects unknown types, invalid
or duplicate names, a `format` on a non-date column, malformed `order_by` entries, deduplication or
partition columns that are not defined, and a ratio outside [0, 1]. A bad contract fails the job
immediately, before Spark reads any data.

### How the engine applies it (`transform/engine.py`)

1. **Read**: bronze JSON is read with an explicit all-string schema generated from the contract
   (no schema inference, so a missing field becomes null instead of breaking the job).
2. **Clean**: strings are trimmed and empty values become `null`.
3. **Rename and cast**: each source field is renamed to the contract column (for example
   `pickup_centroid_latitude` → `pickup_latitude`) and cast to its type. Timestamps use the contract
   `format`. The raw value is kept next to the typed value for the checks.
4. **Derived columns**: contract expressions are evaluated.
5. **Validate**: every row collects a list of errors:
   - `cast_error:<col>`: a raw value was present but could not be cast to the type
   - `null_violation:<col>`: a `nullable: false` column is null
   - `rule_failed:<rule>`: a contract rule is false (a rule evaluating to null is not a failure,
     because nullability is handled by the column definitions)
6. **Quarantine**: rows with at least one error do not go to silver. They go to
   `silver/taxi_trips_quarantine` with their original raw values, the `_errors` list,
   `_source_period` and `_quarantined_at`, so they can be inspected and replayed.
7. **Deduplicate**: among valid rows, one row is kept per `keys` using `order_by`
   (window `row_number`).
8. **Quality gate**: if `quarantined / input rows` exceeds `max_quarantine_ratio`, the job fails
   and writes nothing to silver.
9. **Write**: silver and quarantine are written as Delta, with dynamic partition overwrite.
   Silver is partitioned by `trip_month`, quarantine by `_source_period`. Re-running a period
   only replaces its own partitions. Silver rows also get `_source_period` and `_ingested_at`.

Only built-in Spark functions are used (no Python UDF), so executors do not need project code.

The job logs a metrics line, for example:
`{'input_rows': 1000, 'silver_rows': 1000, 'quarantined_rows': 0, 'duplicates_removed': 0, 'quarantine_ratio': 0.0}`

### Transformations in the current contract

**Type casts** (all bronze values are strings): timestamps (`yyyy-MM-dd'T'HH:mm:ss.SSS`), `int`
for seconds and community areas, `double` for miles and coordinates, `decimal(10,2)` for money
columns (`fare`, `tips`, `tolls`, `extras`, `trip_total`), strings for the rest.

**Renames**: `pickup/dropoff_centroid_latitude/longitude` → `pickup/dropoff_latitude/longitude`.

**Nullability**: required columns are the ids, timestamps, duration, distance, payment type and
all amounts. Community areas, company, coordinates and census tracts are optional.

**Derived columns**

| Column | Expression |
|---|---|
| `trip_month` | `date_format(trip_start_timestamp, 'yyyy-MM')` (partition key) |
| `trip_start_date` | `to_date(trip_start_timestamp)` |
| `trip_duration_minutes` | `round(trip_seconds / 60.0, 2)` |

**Quality rules**

| Rule | Condition |
|---|---|
| `non_negative_duration` | `trip_seconds >= 0` |
| `non_negative_distance` | `trip_miles >= 0` |
| `non_negative_amounts` | `fare`, `tips`, `tolls`, `extras`, `trip_total` all `>= 0` |
| `end_after_start` | `trip_end_timestamp >= trip_start_timestamp` |
| `pickup_in_chicago_area` | latitude between 41 and 43, longitude between -89 and -87 |
| `dropoff_in_chicago_area` | same bounding box for the dropoff |

**Deduplication**: key `trip_id`, latest `trip_end_timestamp` wins. **Quality gate**: 10%.

## Gold layer (`transform/gold.py`)

Built from the silver rows of the requested month, written as Delta partitioned by `trip_month`
(overwriting only that month).

| Table | Content |
|---|---|
| `daily_kpis` | Per day: trips, total revenue, total fare, total tips, average trip total, duration and distance |
| `top_pickup_zones` | Top 10 pickup community areas of the month by trip count, with revenue and rank |
| `revenue_by_payment_type` | Per payment type: trips, revenue, average tip |

## Design choices

- **Idempotency**: every layer is replaced per period (folder replacement in bronze, dynamic
  partition overwrite in Delta), so re-running a month never duplicates data.
- **Bad data is kept, not dropped**: quarantine keeps the raw values and the reasons.
- **Bronze is raw**: no parsing at ingestion, so the transformation can be replayed when the
  contract changes.
- **Local storage**: the lake is a local folder, with no object store, to keep the setup simple.

## Known limits and next steps

- No `$limit` is sent, so the API caps each run at 1,000 rows.
- Gold aggregations are not contract-driven.
- No automated tests yet (the contract parser and the `transform` function are good candidates).
- A re-run with no bad rows does not clear the old quarantine files for that period.
