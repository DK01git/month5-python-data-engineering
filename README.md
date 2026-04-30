# Month 5 — PySpark Data Engineering Pipeline
**Stack:** PySpark 3.5.0 + Delta Lake 3.2.0 + MinIO

---

## What This Project Does

Replaces pandas-based retail data scripts that crashed on large datasets with a
distributed PySpark pipeline. Reads raw data from MinIO object storage, applies
transformations (cleaning, enrichment, SCD Type 2, window functions, JSON flattening),
and writes ACID-compliant Delta Lake tables to a curated zone.

---

## Project Structure

```
month5/
├── pipeline/
│   ├── __init__.py          # Makes pipeline/ a Python package
│   ├── config.py            # SparkSession creation with Delta + S3A config
│   ├── readers.py           # MinIO readers for Parquet, CSV, JSON
│   ├── transformations.py   # All transformation logic (pure functions)
│   └── optimizations.py     # Broadcast join, Delta write, OPTIMIZE/VACUUM
├── tests/
│   ├── __init__.py
│   └── test_transformations.py  # 27 pytest unit tests, no external deps
├── pipeline.py              # Main pipeline orchestrator
├── ingest_source_data.py    # Generates and uploads synthetic source data to MinIO
├── diluksha-month5-pipeline.py
├── diluksha-month5-transformations.py
├── diluksha-month5-tests.py
├── diluksha-month5-pipeline-docs.md
├── diluksha-month5-optimization-report.md
└── README.md
```

---

## Prerequisites

### Required Docker Containers
All containers must be running on the `month1_default` Docker network.

```
docker start month3-spark-1
docker start month1-minio-1
```

Verify both are running:
```
docker ps --filter "name=month3-spark-1" --filter "name=month1-minio-1"
```

### Required Python Packages (inside month3-spark-1)
```
docker exec month3-spark-1 pip3 install pyspark==3.5.0 delta-spark==3.2.0 pytest
```

Verify:
```
docker exec month3-spark-1 python3 -c "import pyspark; import delta; import pytest; print(pyspark.__version__)"
```

### Required MinIO Bucket
Create the `retailco` bucket via MinIO console at http://localhost:9001
Login: minioadmin / minioadmin
Go to Buckets → Create Bucket → name: retailco

---

## Step 1 — Ingest Source Data

Before running the pipeline, source data must exist in MinIO.
Use `ingest_source_data.py` to generate and upload synthetic retail data.

### Run for today's date (automatic)
```bash
docker exec month3-spark-1 python3 /home/jovyan/month5/ingest_source_data.py
```

### Run for a specific date
```bash
docker exec month3-spark-1 python3 /home/jovyan/month5/ingest_source_data.py 2026-02-09
```

### Run from inside Jupyter (http://localhost:8888)
Open a notebook cell and run:
```python
import subprocess
result = subprocess.run(
    ["python3", "/home/jovyan/month5/ingest_source_data.py"],
    capture_output=True, text=True,
    cwd="/home/jovyan/month5"
)
print(result.stdout)
print(result.stderr[-2000:] if result.stderr else "")
```

To run for a specific date, add the date as an argument:
```python
result = subprocess.run(
    ["python3", "/home/jovyan/month5/ingest_source_data.py", "2026-02-09"],
    capture_output=True, text=True,
    cwd="/home/jovyan/month5"
)
print(result.stdout)
print(result.stderr[-2000:] if result.stderr else "")
```

Expected output:
```
INFO Starting ingestion for date: 2026-04-30
INFO Transactions   : 1000 rows
INFO Customer updates: 200 rows
INFO Web events      : 500 rows
INFO Ingestion complete for 2026-04-30
```

---

## Step 2 — Run the Pipeline

### From PowerShell
```bash
docker exec month3-spark-1 python3 /home/jovyan/month5/pipeline.py
```

### From Jupyter (http://localhost:8888)
```python
import subprocess
result = subprocess.run(
    ["python3", "/home/jovyan/month5/pipeline.py"],
    capture_output=True, text=True,
    cwd="/home/jovyan/month5"
)
print(result.stdout)
print(result.stderr[-2000:] if result.stderr else "")
```

### Monitor Spark UI
While pipeline is running: http://localhost:4040

---

## Step 3 — Run Unit Tests

```bash
docker exec month3-spark-1 python3 -m pytest /home/jovyan/month5/tests/ -v
```

Expected: 27 tests passing, 0 failures.

---

## Data Flow

```
MinIO (source)                    PySpark Engine                Delta Lake (sink)
month1-minio-1:9000               month3-spark-1                MinIO curated/

retailco/raw/transactions/    --> readers.py
retailco/raw/customer_updates/    transformations.py   -->      curated/fact_sales
retailco/raw/web_events/          optimizations.py     -->      curated/fact_web_events
                                  pipeline.py          -->      curated/dim_customer
```

---

## Package Versions

| Package | Version |
|---|---|
| PySpark | 3.5.0 |
| delta-spark | 3.2.0 |
| pytest | 9.0.3 |
| Python | 3.11.6 |
| Spark (native) | 3.5.0 |

---

## Networking Note

All containers run on the `month1_default` Docker bridge network.
From inside `month3-spark-1`, MinIO is reached at `month1-minio-1:9000`.
From Windows tools (browser, PowerShell), MinIO is reached at `localhost:9000`.
Never use localhost inside container code — it resolves to the container itself.
