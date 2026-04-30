# Month 5 Pipeline Documentation
**Author:** Diluksha | **Date:** 2026-04-29 | **Stack:** PySpark 3.5.0 + Delta Lake 3.2.0 + MinIO

---

## Architecture Overview

This pipeline replaces pandas-based scripts that crashed on large datasets with a
distributed PySpark pipeline processing 10M+ daily transactions against a MinIO
object store, writing ACID-compliant Delta Lake tables to the curated zone.

```
MinIO (source)          PySpark Engine              Delta Lake (sink)
month1-minio-1:9000     month3-spark-1              MinIO curated/

raw/transactions/   --> readers.py
raw/customer_updates    transformations.py  -->     curated/fact_sales
raw/web_events/         optimizations.py    -->     curated/fact_web_events
                        config.py           -->     curated/dim_customer
                        pipeline.py
```

---

## Module Descriptions

### pipeline/config.py
Creates the SparkSession with Delta Lake extensions and S3A Hadoop connector.
Uses container name `month1-minio-1:9000` (not localhost) for inter-container networking.
AQE and partition coalescing enabled for adaptive performance.

### pipeline/readers.py
Three reader functions with explicit schemas. No inferSchema.
- `read_transactions()` — Parquet with TRANSACTION_SCHEMA (9 fields, typed)
- `read_customer_updates()` — CSV with CUSTOMER_SCHEMA, header=true
- `read_web_events()` — JSON with multiLine=true for nested structures

### pipeline/transformations.py
Six pure transformation functions. Each takes DataFrame, returns DataFrame.
- `clean_transactions()` — removes nulls, negatives, duplicates, fills defaults
- `enrich_transactions()` — adds line_total, tax_amount, total_with_tax, date_key, load_timestamp
- `calculate_daily_aggregates()` — groups by store/product/date, 7 aggregation metrics
- `add_running_totals()` — window functions: running revenue, dense_rank, lag, day-over-day change
- `flatten_web_events()` — dot notation to extract nested user/page/product/metadata fields
- `process_scd_type2()` — MD5 hash change detection, expires old records, inserts new current

### pipeline/optimizations.py
- `optimize_join_with_broadcast()` — broadcasts small dimension tables to avoid shuffle
- `write_partitioned_delta()` — writes Delta format with partition columns and schema overwrite
- `optimize_delta_table()` — runs OPTIMIZE compaction and VACUUM with 168h retention

### pipeline.py
Main orchestrator. Three sub-pipelines: transactions, web events, customer dimension.
Uses Python logging (not print). Try/except/finally ensures Spark session always stops.

---

## Data Flow

### Transactions Pipeline
```
read_transactions()
  --> clean_transactions()       # remove nulls, negatives, dupes
  --> enrich_transactions()      # add financial derived columns
  --> write fact_sales           # partitioned by transaction_date
  --> calculate_daily_aggregates()
  --> add_running_totals()       # window functions
  --> write fact_sales_aggregated
```

### Web Events Pipeline
```
read_web_events()
  --> flatten_web_events()       # extract nested JSON fields
  --> write fact_web_events      # partitioned by event_date
```

### Customer Dimension Pipeline
```
read_customer_updates()
  --> write dim_customer         # partitioned by country, mode=overwrite
```

---

## SCD Type 2 Logic

Change detection uses MD5 hash of all tracked columns concatenated with pipe delimiter.
This replaces per-column comparison with a single hash equality check.

Three DataFrames produced per run:
1. `unchanged` — records with no hash change, kept as-is
2. `expired` — records with hash change, is_current=False, expiry_date=yesterday
3. `new_current` — incoming changed records, is_current=True, expiry_date=9999-12-31

Final output is union of all three using `unionByName(allowMissingColumns=True)`
to handle schema differences between the three DataFrames.

---

## Runbook — Restart from Scratch

### Prerequisites
```
docker start month3-spark-1
docker start month1-minio-1
```

### Verify packages inside container
```
docker exec month3-spark-1 python3 -c "import pyspark; import delta; import pytest; print(pyspark.__version__)"
```

### Run tests
```
docker exec month3-spark-1 python3 -m pytest /home/jovyan/month5/tests/ -v
```

### Run pipeline
```
docker exec month3-spark-1 python3 /home/jovyan/month5/pipeline.py
```

### Monitor Spark UI
```
Browser: http://localhost:4040
```

### Package versions
```
PySpark:     3.5.0
delta-spark: 3.2.0
pytest:      9.0.3
Python:      3.11.6
Spark:       3.5.0 (native at /usr/local/spark)
```
