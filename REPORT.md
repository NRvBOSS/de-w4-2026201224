# Week 4 — Pipeline Execution Report

**Student ID:** 2026201224

## 1. Overview

The project implements a data pipeline that extracts sensor readings from a simulated unreliable API, processes them into Parquet datasets, generates daily aggregations, and loads the results into SQLite.

## 2. Extraction

The mock API provides paginated sensor readings and simulates HTTP 429 and 503 failures.

The extraction implementation includes:
- HTTP request timeout.
- Retry handling.
- Exponential backoff with jitter.
- Support for the `Retry-After` response header.
- Pagination until no more records are returned.
- Raw JSON storage in the Bronze layer.

## 3. Transformation

The extraction produced four non-empty pages for the selected date.

| Metric | Result |
|---|---:|
| Date | 2026-11-03 |
| Sensors | 3 |
| Records | 72 |
| Non-empty pages | 4 |

The records were converted into structured Parquet format and stored in the Silver layer.

## 4. Gold Aggregation

Daily metrics were calculated for each sensor.

| Sensor | Average temperature | Maximum PM2.5 | PM2.5 exceedances |
|---|---:|---:|---:|
| S40-1 | 13.5333 | 47.5 | 6 |
| S40-2 | 11.0458 | 41.7 | 3 |
| S40-3 | 11.9750 | 48.2 | 10 |

The highest number of PM2.5 exceedances was recorded by sensor S40-3, with 10 readings above the threshold of 35.

## 5. Idempotency Test

The Gold data was loaded into SQLite using a composite primary key `(sensor, day)`.

The load operation was executed twice for the same date.

**Observed result:**
- Database rows after the first execution: 3
- Database rows after the second execution: 3

This confirms that repeated loading did not create duplicate daily records.

## 6. Logging

Pipeline execution logs are stored in `logs/pipeline.log`.

The log records API requests, HTTP statuses, retries, saved pages, and processing events.

Exact request and retry statistics should be calculated from the final log file rather than estimated.

## 7. Airflow Orchestration

An Airflow DAG named `week4_2026201224` was created to define the extraction, transformation, aggregation, and loading tasks.

Docker-based Airflow execution was attempted. However, the web interface encountered an internal error, so successful DAG execution and the seven-day backfill were not verified.

## 8. Conclusion

The core data processing pipeline was implemented and tested locally. It successfully extracted 72 records, transformed them into Parquet format, generated daily sensor metrics, and demonstrated idempotent SQLite loading.

The Airflow orchestration implementation remains unverified in the local environment.
